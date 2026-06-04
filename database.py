"""
database.py – Async MongoDB helpers (motor) for the TeraBox bot.
All DB logic lives here; bot logic never touches collections directly.
"""
from __future__ import annotations

import csv
import io
import secrets
import string
from datetime import datetime, date, timezone
from typing import Any, Optional

import motor.motor_asyncio
from pymongo import ASCENDING, DESCENDING

import config

# ── Module-level references ───────────────────────────────────────────────── #

_client: Optional[motor.motor_asyncio.AsyncIOMotorClient] = None
_db:     Optional[motor.motor_asyncio.AsyncIOMotorDatabase] = None


# ── Private helpers ───────────────────────────────────────────────────────── #

def _now() -> datetime:
    return datetime.now(tz=timezone.utc)


def _today() -> str:
    """Return UTC today as ISO date string, e.g. '2025-06-05'."""
    return date.today().isoformat()


def _gen_code(length: int = 8) -> str:
    """Generate a random referral code using uppercase letters and digits."""
    alphabet = string.ascii_uppercase + string.digits
    return "".join(secrets.choice(alphabet) for _ in range(length))


def _db_get() -> motor.motor_asyncio.AsyncIOMotorDatabase:
    if _db is None:
        raise RuntimeError("Database not initialized – call init_db() first.")
    return _db


# ── Init / close ──────────────────────────────────────────────────────────── #

async def init_db() -> None:
    """Connect to MongoDB Atlas and ensure indexes exist."""
    global _client, _db
    _client = motor.motor_asyncio.AsyncIOMotorClient(
        config.MONGO_URI,
        serverSelectionTimeoutMS=15_000,
    )
    _db = _client.get_default_database(default="terabox_bot")

    # Users
    await _db.users.create_index("user_id", unique=True)
    await _db.users.create_index("username")
    await _db.users.create_index("referral_code", unique=True, sparse=True)
    await _db.users.create_index([("referral_count", DESCENDING)])
    await _db.users.create_index([("first_seen_at", ASCENDING)])

    # Downloads
    await _db.downloads.create_index(
        [("user_id", ASCENDING), ("timestamp", DESCENDING)]
    )
    await _db.downloads.create_index([("timestamp", DESCENDING)])


async def close_db() -> None:
    """Close the MongoDB connection."""
    if _client:
        _client.close()


# ── User CRUD ─────────────────────────────────────────────────────────────── #

async def upsert_user(
    user_id:    int,
    username:   Optional[str],
    first_name: str,
    last_name:  Optional[str] = None,
) -> dict:
    """
    Insert a new user or refresh their name / username.
    Returns the final user document (may be the freshly inserted one).
    """
    db = _db_get()
    now = _now()

    existing = await db.users.find_one({"user_id": user_id})
    if existing is None:
        doc: dict[str, Any] = {
            "user_id":            user_id,
            "username":           username,
            "first_name":         first_name,
            "last_name":          last_name,
            "first_seen_at":      now,
            "last_seen_at":       now,
            "is_premium":         False,
            "is_blocked":         False,
            "referral_code":      _gen_code(),
            "referred_by":        None,
            "referral_count":     0,
            "downloads_today":    0,
            "last_download_date": _today(),
        }
        await db.users.insert_one(doc)
        return doc

    await db.users.update_one(
        {"user_id": user_id},
        {"$set": {
            "username":    username,
            "first_name":  first_name,
            "last_name":   last_name,
            "last_seen_at": now,
        }},
    )
    return {**existing, "username": username, "last_seen_at": now}


async def get_user(user_id: int) -> Optional[dict]:
    """Fetch a user document by Telegram user ID."""
    return await _db_get().users.find_one({"user_id": user_id})


async def get_user_by_username(username: str) -> Optional[dict]:
    """Fetch a user document by Telegram username (without @)."""
    return await _db_get().users.find_one(
        {"username": username.lstrip("@")}
    )


async def get_user_by_referral_code(code: str) -> Optional[dict]:
    """Fetch a user document by their referral code."""
    return await _db_get().users.find_one({"referral_code": code.upper()})


async def resolve_user(id_or_username: str) -> Optional[dict]:
    """
    Accept a bare integer string ('123456') or a username
    ('@handle' or 'handle') and return the user document or None.
    """
    val = id_or_username.strip()
    if val.lstrip("-").isdigit():
        return await get_user(int(val))
    return await get_user_by_username(val)


# ── Block / premium ───────────────────────────────────────────────────────── #

async def set_blocked(user_id: int, blocked: bool) -> bool:
    """Block or unblock a user. Returns True if the user was found."""
    result = await _db_get().users.update_one(
        {"user_id": user_id},
        {"$set": {"is_blocked": blocked}},
    )
    return result.matched_count > 0


async def set_premium(user_id: int, premium: bool) -> bool:
    """Grant or revoke premium status. Returns True if the user was found."""
    result = await _db_get().users.update_one(
        {"user_id": user_id},
        {"$set": {"is_premium": premium}},
    )
    return result.matched_count > 0


# ── Referral system ───────────────────────────────────────────────────────── #

async def record_referral(new_user_id: int, referrer_id: int) -> bool:
    """
    Record that *new_user_id* joined via *referrer_id*'s invite link.
    Increments the referrer's count and auto-promotes them if the threshold
    is reached.  Returns True if this was the first time the referral was set.
    """
    db = _db_get()

    # Guard: only record once per new user
    existing = await db.users.find_one(
        {"user_id": new_user_id},
        {"referred_by": 1},
    )
    if not existing or existing.get("referred_by") is not None:
        return False
    # Don't let users refer themselves
    if new_user_id == referrer_id:
        return False

    await db.users.update_one(
        {"user_id": new_user_id},
        {"$set": {"referred_by": referrer_id}},
    )

    updated = await db.users.find_one_and_update(
        {"user_id": referrer_id},
        {"$inc": {"referral_count": 1}},
        return_document=True,
    )
    if updated and not updated.get("is_premium"):
        if updated.get("referral_count", 0) >= config.REFERRALS_FOR_PREMIUM:
            await set_premium(referrer_id, True)

    return True


# ── Daily download quota ──────────────────────────────────────────────────── #

async def check_daily_limit(user_id: int) -> tuple[bool, int]:
    """
    Returns *(can_download, remaining)*.
    *remaining* is -1 for premium (unlimited).
    Resets the daily counter if UTC date has rolled over.
    """
    db = _db_get()
    user = await db.users.find_one({"user_id": user_id})
    if not user:
        return False, 0
    if user.get("is_blocked"):
        return False, 0
    if user.get("is_premium"):
        return True, -1

    today = _today()
    if user.get("last_download_date") != today:
        await db.users.update_one(
            {"user_id": user_id},
            {"$set": {"downloads_today": 0, "last_download_date": today}},
        )
        downloads_today = 0
    else:
        downloads_today = int(user.get("downloads_today", 0))

    remaining = config.FREE_DAILY_LIMIT - downloads_today
    return remaining > 0, max(remaining, 0)


async def increment_downloads(user_id: int, count: int = 1) -> None:
    """Add *count* to this user's today-downloads counter."""
    await _db_get().users.update_one(
        {"user_id": user_id},
        {
            "$inc": {"downloads_today": count},
            "$set": {"last_download_date": _today()},
        },
    )


# ── Download history ──────────────────────────────────────────────────────── #

async def log_download(
    user_id:      int,
    original_link: str,
    filenames:    list[str],
    file_sizes:   list[int],
    success:      bool,
    error_reason: Optional[str] = None,
) -> None:
    """Append a download event to the history collection."""
    await _db_get().downloads.insert_one({
        "user_id":           user_id,
        "original_link":     original_link,
        "resolved_filenames": filenames,
        "file_sizes":        file_sizes,
        "timestamp":         _now(),
        "success":           success,
        "error_reason":      error_reason,
    })


# ── Statistics ────────────────────────────────────────────────────────────── #

async def get_stats() -> dict[str, int]:
    db = _db_get()
    total_users    = await db.users.count_documents({})
    blocked_users  = await db.users.count_documents({"is_blocked": True})
    premium_users  = await db.users.count_documents({"is_premium": True})
    total_dl       = await db.downloads.count_documents({})
    success_dl     = await db.downloads.count_documents({"success": True})
    today_dl       = await db.downloads.count_documents(
        {"timestamp": {"$gte": datetime.combine(date.today(), datetime.min.time()).replace(tzinfo=timezone.utc)}}
    )
    return {
        "total_users":           total_users,
        "blocked_users":         blocked_users,
        "premium_users":         premium_users,
        "free_users":            total_users - premium_users - blocked_users,
        "total_downloads":       total_dl,
        "successful_downloads":  success_dl,
        "failed_downloads":      total_dl - success_dl,
        "downloads_today":       today_dl,
    }


async def get_top_referrers(limit: int = 10) -> list[dict]:
    cursor = (
        _db_get()
        .users.find(
            {"referral_count": {"$gt": 0}},
            {"user_id": 1, "username": 1, "first_name": 1,
             "referral_count": 1, "is_premium": 1},
        )
        .sort("referral_count", DESCENDING)
        .limit(limit)
    )
    return await cursor.to_list(length=limit)


async def get_referral_info(user_id: int) -> dict:
    user = await get_user(user_id)
    if not user:
        return {}
    code  = user.get("referral_code", "")
    count = user.get("referral_count", 0)
    link  = (
        f"https://t.me/{config.BOT_USERNAME}?start=ref_{code}"
        if config.BOT_USERNAME else f"ref code: {code}"
    )
    return {"code": code, "count": count, "link": link}


# ── Broadcast helpers ─────────────────────────────────────────────────────── #

async def get_all_active_user_ids() -> list[int]:
    """Return IDs of all non-blocked users (for broadcast)."""
    cursor = _db_get().users.find(
        {"is_blocked": {"$ne": True}},
        {"user_id": 1},
    )
    docs = await cursor.to_list(length=None)
    return [d["user_id"] for d in docs]


# ── CSV export helpers ────────────────────────────────────────────────────── #

async def export_users_csv() -> str:
    """Return a UTF-8 CSV string of all user records."""
    cursor = _db_get().users.find({}).sort("first_seen_at", ASCENDING)
    docs   = await cursor.to_list(length=None)

    buf = io.StringIO()
    fields = [
        "user_id", "username", "first_name", "last_name",
        "first_seen_at", "last_seen_at", "is_premium", "is_blocked",
        "referral_code", "referred_by", "referral_count",
        "downloads_today", "last_download_date",
    ]
    w = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore")
    w.writeheader()
    for doc in docs:
        doc.pop("_id", None)
        w.writerow(doc)
    return buf.getvalue()


async def export_downloads_csv() -> str:
    """Return a UTF-8 CSV string of all download records."""
    cursor = _db_get().downloads.find({}).sort("timestamp", DESCENDING)
    docs   = await cursor.to_list(length=None)

    buf = io.StringIO()
    fields = [
        "user_id", "original_link", "resolved_filenames",
        "file_sizes", "timestamp", "success", "error_reason",
    ]
    w = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore")
    w.writeheader()
    for doc in docs:
        doc.pop("_id", None)
        # Flatten lists to pipe-separated strings for CSV readability
        doc["resolved_filenames"] = "|".join(doc.get("resolved_filenames") or [])
        doc["file_sizes"] = "|".join(str(s) for s in (doc.get("file_sizes") or []))
        w.writerow(doc)
    return buf.getvalue()


async def export_blocked_csv() -> str:
    """Return a UTF-8 CSV string of blocked users."""
    cursor = _db_get().users.find({"is_blocked": True})
    docs   = await cursor.to_list(length=None)

    buf = io.StringIO()
    fields = [
        "user_id", "username", "first_name", "last_name",
        "first_seen_at", "last_seen_at",
    ]
    w = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore")
    w.writeheader()
    for doc in docs:
        doc.pop("_id", None)
        w.writerow(doc)
    return buf.getvalue()
