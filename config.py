"""
config.py – Reads and validates all environment variables for the TeraBox bot.
Exits at startup if a required variable is missing.
"""
from __future__ import annotations

import os
import sys


# ── Helpers ───────────────────────────────────────────────────────────────── #

def _require(key: str) -> str:
    """Return env-var value or print a fatal error and exit."""
    val = os.environ.get(key, "").strip()
    if not val:
        print(f"[FATAL] Required environment variable is not set: {key}", file=sys.stderr)
        sys.exit(1)
    return val


def _opt(key: str, default: str = "") -> str:
    return os.environ.get(key, default).strip()


def _opt_int(key: str, default: int) -> int:
    try:
        return int(os.environ.get(key, ""))
    except (ValueError, TypeError):
        return default


def _opt_list_int(key: str) -> list[int]:
    raw = os.environ.get(key, "")
    result = []
    for part in raw.split(","):
        part = part.strip()
        if part.lstrip("-").isdigit():
            result.append(int(part))
    return result


# ── Required ──────────────────────────────────────────────────────────────── #

BOT_TOKEN:       str       = _require("BOT_TOKEN")
API_ID:          int       = int(_require("API_ID"))
API_HASH:        str       = _require("API_HASH")
MONGO_URI:       str       = _require("MONGO_URI")
TERABOX_COOKIE:  str       = _require("TERABOX_COOKIE")
LOG_GROUP_ID:    int       = int(_require("LOG_GROUP_ID"))   # Admin log / forward group

# ── Optional ──────────────────────────────────────────────────────────────── #

BOT_USERNAME:    str       = _opt("BOT_USERNAME").lstrip("@")
ADMIN_IDS:       list[int] = _opt_list_int("ADMIN_IDS")      # Comma-separated user IDs

# ── Limits ────────────────────────────────────────────────────────────────── #

FREE_DAILY_LIMIT:       int = _opt_int("FREE_DAILY_LIMIT", 3)
REFERRALS_FOR_PREMIUM:  int = _opt_int("REFERRALS_FOR_PREMIUM", 5)
MAX_CONCURRENT_DL:      int = _opt_int("MAX_CONCURRENT_DOWNLOADS", 3)

# Practical per-file size cap (default 1.5 GB) to protect Railway disk space.
# Pyrogram via MTProto supports up to 2 GB but Railway free tier has ~1 GB disk.
MAX_FILE_BYTES: int = _opt_int("MAX_FILE_SIZE_MB", 1500) * 1024 * 1024

# ── Download / network tuning ─────────────────────────────────────────────── #

CHUNK_SIZE:         int   = 512 * 1024   # 512 KB per read chunk
REQUEST_TIMEOUT:    int   = 30           # seconds per HTTP request
MAX_RETRIES:        int   = 3
RETRY_BASE_DELAY:   float = 2.0          # seconds; doubled each attempt
PROGRESS_INTERVAL:  float = 3.0          # seconds between Telegram edits

# ── Temp directory ────────────────────────────────────────────────────────── #

TEMP_DIR: str = _opt("TEMP_DIR", "/tmp/terabox_bot")
os.makedirs(TEMP_DIR, exist_ok=True)
