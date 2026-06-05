"""
bot.py – Main Pyrogram bot: command handlers, TeraBox download pipeline,
         admin commands, message forwarding, and multi-user concurrency.
"""
from __future__ import annotations

import asyncio
import io
import logging
import os
import time
import uuid
from typing import Optional

from pyrogram import Client, filters, idle
from pyrogram.errors import (
    FloodWait,
    InputUserDeactivated,
    PeerIdInvalid,
    UserIsBlocked,
)
from pyrogram.types import Message

import config
import database as db
from downloader import (
    TeraboxDownloader,
    TeraboxFile,
    extract_terabox_links,
    fmt_time,
    guess_media_type,
    human_size,
    human_speed,
    is_terabox_link,
)

# ── Logging ───────────────────────────────────────────────────────────────── #

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("terabox_bot")

# ── Pyrogram client ───────────────────────────────────────────────────────── #

app = Client(
    name="terabox_bot",
    api_id=config.API_ID,
    api_hash=config.API_HASH,
    bot_token=config.BOT_TOKEN,
    workdir="/tmp",
)

_downloader = TeraboxDownloader(config.TERABOX_COOKIE)

# ── Shared state ──────────────────────────────────────────────────────────── #

# user_ids currently running a download (prevents double-submissions)
_active: set[int] = set()

# maps (user_id, original_msg_id) → forwarded message id in LOG_GROUP
# used so file results can be sent as replies to the user's forwarded link message
_fwd_map: dict[tuple[int, int], int] = {}

# Semaphore caps concurrent downloads across all users
_dl_sem = asyncio.Semaphore(config.MAX_CONCURRENT_DL)


# ── Filters ───────────────────────────────────────────────────────────────── #

def _is_admin(_, __, msg: Message) -> bool:
    if msg.from_user is None:
        return False
    return msg.from_user.id in config.ADMIN_IDS


admin_filter = filters.create(_is_admin, "AdminFilter")


# ── Formatting helpers ────────────────────────────────────────────────────── #

PROGRESS_BAR_LEN = 16


def _bar(percent: float) -> str:
    done = int(percent / 100 * PROGRESS_BAR_LEN)
    return "█" * done + "░" * (PROGRESS_BAR_LEN - done)


def _progress_text(
    stage: str,
    filename: str,
    current: int,
    total: int,
    start_ts: float,
) -> str:
    elapsed = time.time() - start_ts
    speed   = current / elapsed if elapsed > 0 else 0
    pct     = (current / total * 100) if total > 0 else 0
    eta     = (total - current) / speed if speed > 0 else 0
    icon    = "📥" if stage == "dl" else "📤"
    label   = "Downloading" if stage == "dl" else "Uploading"
    return (
        f"{icon} **{label}...**\n"
        f"📄 `{filename}`\n"
        f"💾 {human_size(total)}\n"
        f"`{_bar(pct)}` {pct:.1f}%\n"
        f"⚡ {human_speed(speed)}  ·  ⏱ {fmt_time(elapsed)}  ·  ETA {fmt_time(eta)}"
    )


async def _safe_edit(msg: Message, text: str) -> None:
    """Edit a message, absorbing rate-limit and 'not modified' errors."""
    try:
        await msg.edit_text(text)
    except FloodWait as e:
        await asyncio.sleep(e.value + 1)
        try:
            await msg.edit_text(text)
        except Exception:
            pass
    except Exception:
        pass


# ── Progress tracker ──────────────────────────────────────────────────────── #

class ProgressTracker:
    """
    Callable passed to downloader / Pyrogram upload.
    Rate-limits Telegram edits to PROGRESS_INTERVAL seconds.
    """

    def __init__(
        self,
        status_msg: Message,
        filename:   str,
        total:      int,
        stage:      str = "dl",      # "dl" or "ul"
    ) -> None:
        self.status_msg = status_msg
        self.filename   = filename
        self.total      = total
        self.stage      = stage
        self._start     = time.time()
        self._last_edit = 0.0

    async def __call__(self, current: int, total: int) -> None:
        now = time.time()
        if now - self._last_edit < config.PROGRESS_INTERVAL:
            return
        self._last_edit = now
        await _safe_edit(
            self.status_msg,
            _progress_text(self.stage, self.filename, current, total or self.total, self._start),
        )


# ── Safe Telegram send ────────────────────────────────────────────────────── #

async def _safe_send(chat_id: int, text: str, **kwargs) -> Optional[Message]:
    """send_message with FloodWait handling."""
    for attempt in range(3):
        try:
            return await app.send_message(chat_id, text, **kwargs)
        except FloodWait as e:
            await asyncio.sleep(e.value + 1)
        except (UserIsBlocked, InputUserDeactivated, PeerIdInvalid):
            return None
        except Exception as exc:
            logger.warning("send_message to %s failed: %s", chat_id, exc)
            return None
    return None


async def _upload_file(
    chat_id:    int,
    path:       str,
    filename:   str,
    size:       int,
    status_msg: Message,
) -> Optional[Message]:
    """
    Upload *path* to *chat_id* using the most suitable Pyrogram method.
    Falls back to send_document on any media-specific error.
    """
    caption  = f"`{filename}`\n**Size:** {human_size(size)}"
    tracker  = ProgressTracker(status_msg, filename, size, stage="ul")
    media    = guess_media_type(filename)
    common   = dict(chat_id=chat_id, caption=caption, progress=tracker)

    async def _try_upload(method_name: str, **kwargs) -> Optional[Message]:
        for attempt in range(3):
            try:
                return await getattr(app, method_name)(**common, **kwargs)
            except FloodWait as e:
                await asyncio.sleep(e.value + 1)
            except Exception as exc:
                logger.warning("Upload attempt %d failed (%s): %s", attempt + 1, method_name, exc)
                if attempt == 2:
                    return None
        return None

    if media == "video":
        result = await _try_upload("send_video", video=path, supports_streaming=True)
        if result:
            return result
    elif media == "audio":
        result = await _try_upload("send_audio", audio=path)
        if result:
            return result
    elif media == "photo":
        result = await _try_upload("send_photo", photo=path)
        if result:
            return result

    # Document fallback
    return await _try_upload("send_document", document=path)


# ── Message forwarding (group 0 – runs before any other handler) ─────────── #

@app.on_message(
    filters.private & ~filters.bot,
    group=0,
)
async def forward_all_to_log(client: Client, message: Message) -> None:
    """
    Forward every private message to the admin log group.
    For TeraBox link messages, store the forwarded-message ID so the
    download result can be sent as a reply to it in the log group.
    """
    if not config.LOG_GROUP_ID:
        return
    try:
        fwd = await message.forward(config.LOG_GROUP_ID)
        text = message.text or message.caption or ""
        if text and extract_terabox_links(text):
            uid  = message.from_user.id if message.from_user else 0
            _fwd_map[(uid, message.id)] = fwd.id
    except Exception as exc:
        logger.debug("Forward to log failed: %s", exc)


# ── /start ────────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("start") & filters.private)
async def cmd_start(client: Client, message: Message) -> None:
    user = message.from_user
    if not user:
        return

    await db.upsert_user(user.id, user.username, user.first_name, user.last_name)

    # Handle referral parameter: /start ref_ABCDE123
    args = message.command[1:]
    if args:
        token = args[0]
        if token.startswith("ref_"):
            code = token[4:]
            referrer = await db.get_user_by_referral_code(code)
            if referrer and referrer["user_id"] != user.id:
                was_new = await db.record_referral(user.id, referrer["user_id"])
                if was_new:
                    ref_data = await db.get_referral_info(referrer["user_id"])
                    # Notify the referrer
                    notify = (
                        f"🎉 Someone joined using your referral link!\n"
                        f"You now have **{ref_data['count']}** referral(s)."
                    )
                    if ref_data["count"] >= config.REFERRALS_FOR_PREMIUM:
                        notify += "\n✅ You've been upgraded to **Premium**!"
                    await _safe_send(referrer["user_id"], notify)

    ref_info = await db.get_referral_info(user.id)
    can_dl, remaining = await db.check_daily_limit(user.id)
    user_doc = await db.get_user(user.id)
    is_prem  = user_doc.get("is_premium", False) if user_doc else False

    limit_line = (
        "♾️ Unlimited downloads (Premium)"
        if is_prem
        else f"📊 Daily downloads: {remaining}/{config.FREE_DAILY_LIMIT} remaining"
    )

    await message.reply_text(
        f"👋 Welcome to **TeraBox Downloader Bot**!\n\n"
        f"Send me any TeraBox share link and I'll download and deliver the file to you.\n\n"
        f"{limit_line}\n\n"
        f"🔗 **Your referral link:**\n`{ref_info['link']}`\n"
        f"Invite **{config.REFERRALS_FOR_PREMIUM}** friends to unlock Premium!\n\n"
        f"Use /help for more information.",
    )


# ── /help ─────────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("help") & filters.private)
async def cmd_help(client: Client, message: Message) -> None:
    await db.upsert_user(
        message.from_user.id,
        message.from_user.username,
        message.from_user.first_name,
        message.from_user.last_name,
    )
    await message.reply_text(
        "📖 **How to use this bot**\n\n"
        "1. Copy any TeraBox share link\n"
        "2. Paste it here\n"
        "3. The bot will download and send you the file\n\n"
        "**Commands:**\n"
        "/start – Welcome message & referral link\n"
        "/help – This message\n"
        "/mylimit – Check your remaining downloads today\n"
        "/premium – How to get premium status\n\n"
        "**Supported domains:**\n"
        "terabox.com · teraboxapp.com · 1024tera.com · 1024terabox.com\n"  # ← ADDED 1024terabox.com
        "4funbox.co · mirrobox.com · nephobox.com · and more\n\n"
        "**Limits (free):**\n"
        f"• {config.FREE_DAILY_LIMIT} files per day\n"
        f"• Folders: only the first {config.FREE_DAILY_LIMIT} files\n\n"
        "**Premium:**\n"
        "• Unlimited downloads\n"
        f"• Earned by referring {config.REFERRALS_FOR_PREMIUM} friends"
    )


# ── /mylimit ──────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("mylimit") & filters.private)
async def cmd_mylimit(client: Client, message: Message) -> None:
    user = message.from_user
    if not user:
        return
    await db.upsert_user(user.id, user.username, user.first_name, user.last_name)
    can_dl, remaining = await db.check_daily_limit(user.id)
    user_doc = await db.get_user(user.id)
    is_prem  = user_doc.get("is_premium", False) if user_doc else False

    if is_prem:
        await message.reply_text("⭐ You have **Premium** status — unlimited downloads!")
    else:
        await message.reply_text(
            f"📊 **Your download quota today:**\n"
            f"Used: {config.FREE_DAILY_LIMIT - remaining}/{config.FREE_DAILY_LIMIT}\n"
            f"Remaining: **{remaining}**\n\n"
            f"Resets at midnight UTC."
        )


# ── /premium ──────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("premium") & filters.private)
async def cmd_premium(client: Client, message: Message) -> None:
    user = message.from_user
    if not user:
        return
    await db.upsert_user(user.id, user.username, user.first_name, user.last_name)
    ref_info = await db.get_referral_info(user.id)
    user_doc = await db.get_user(user.id)
    is_prem  = user_doc.get("is_premium", False) if user_doc else False

    if is_prem:
        await message.reply_text("⭐ You already have **Premium** status!")
        return

    count = ref_info.get("count", 0)
    need  = config.REFERRALS_FOR_PREMIUM

    await message.reply_text(
        f"⭐ **How to get Premium:**\n\n"
        f"Invite **{need}** friends to the bot using your personal referral link.\n"
        f"When they start the bot via your link, you get credit automatically.\n\n"
        f"🔗 **Your referral link:**\n`{ref_info['link']}`\n\n"
        f"📊 Progress: **{count}/{need}** referrals\n\n"
        f"Premium unlocks unlimited daily downloads and full folder access."
    )


# ══════════════════════════════════════════════════════════════════════════════
# ADMIN COMMANDS
# ══════════════════════════════════════════════════════════════════════════════

# ── /block ────────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("block") & admin_filter)
async def cmd_block(client: Client, message: Message) -> None:
    if len(message.command) < 2:
        await message.reply_text("Usage: `/block <user_id or @username>`")
        return
    target = await db.resolve_user(message.command[1])
    if not target:
        await message.reply_text("❌ User not found in the database.")
        return
    ok = await db.set_blocked(target["user_id"], True)
    name = target.get("first_name") or str(target["user_id"])
    await message.reply_text(
        f"✅ **{name}** (`{target['user_id']}`) has been **blocked**."
        if ok else "❌ Failed to block user."
    )


# ── /unblock ──────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("unblock") & admin_filter)
async def cmd_unblock(client: Client, message: Message) -> None:
    if len(message.command) < 2:
        await message.reply_text("Usage: `/unblock <user_id or @username>`")
        return
    target = await db.resolve_user(message.command[1])
    if not target:
        await message.reply_text("❌ User not found in the database.")
        return
    ok = await db.set_blocked(target["user_id"], False)
    name = target.get("first_name") or str(target["user_id"])
    await message.reply_text(
        f"✅ **{name}** (`{target['user_id']}`) has been **unblocked**."
        if ok else "❌ Failed to unblock user."
    )


# ── /setpremium ───────────────────────────────────────────────────────────── #

@app.on_message(filters.command("setpremium") & admin_filter)
async def cmd_setpremium(client: Client, message: Message) -> None:
    if len(message.command) < 2:
        await message.reply_text("Usage: `/setpremium <user_id or @username>`")
        return
    target = await db.resolve_user(message.command[1])
    if not target:
        await message.reply_text("❌ User not found in the database.")
        return
    ok = await db.set_premium(target["user_id"], True)
    name = target.get("first_name") or str(target["user_id"])
    if ok:
        await message.reply_text(f"⭐ **{name}** (`{target['user_id']}`) is now **Premium**.")
        await _safe_send(
            target["user_id"],
            "⭐ Congratulations! An admin has granted you **Premium** status.\nEnjoy unlimited downloads!"
        )
    else:
        await message.reply_text("❌ Failed to update premium status.")


# ── /resetpremium ─────────────────────────────────────────────────────────── #

@app.on_message(filters.command("resetpremium") & admin_filter)
async def cmd_resetpremium(client: Client, message: Message) -> None:
    if len(message.command) < 2:
        await message.reply_text("Usage: `/resetpremium <user_id or @username>`")
        return
    target = await db.resolve_user(message.command[1])
    if not target:
        await message.reply_text("❌ User not found in the database.")
        return
    ok = await db.set_premium(target["user_id"], False)
    name = target.get("first_name") or str(target["user_id"])
    await message.reply_text(
        f"✅ Premium status removed from **{name}** (`{target['user_id']}`)."
        if ok else "❌ Failed to update premium status."
    )


# ── /message ──────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("message") & admin_filter)
async def cmd_message(client: Client, message: Message) -> None:
    if len(message.command) < 3:
        await message.reply_text("Usage: `/message <user_id or @username> <text>`")
        return
    target = await db.resolve_user(message.command[1])
    if not target:
        await message.reply_text("❌ User not found in the database.")
        return
    text = " ".join(message.command[2:])
    sent = await _safe_send(target["user_id"], f"📨 **Message from admin:**\n\n{text}")
    if sent:
        name = target.get("first_name") or str(target["user_id"])
        await message.reply_text(f"✅ Message sent to **{name}** (`{target['user_id']}`).")
    else:
        await message.reply_text("❌ Could not deliver message (user may have blocked the bot).")


# ── /stats ────────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("stats") & admin_filter)
async def cmd_stats(client: Client, message: Message) -> None:
    stats = await db.get_stats()
    await message.reply_text(
        "📊 **Bot Statistics**\n\n"
        f"👥 Total users:       `{stats['total_users']}`\n"
        f"⭐ Premium users:     `{stats['premium_users']}`\n"
        f"🆓 Free users:        `{stats['free_users']}`\n"
        f"🚫 Blocked users:     `{stats['blocked_users']}`\n\n"
        f"📥 Total downloads:   `{stats['total_downloads']}`\n"
        f"✅ Successful:        `{stats['successful_downloads']}`\n"
        f"❌ Failed:            `{stats['failed_downloads']}`\n"
        f"📅 Downloads today:   `{stats['downloads_today']}`"
    )


# ── /userinfo ─────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("userinfo") & admin_filter)
async def cmd_userinfo(client: Client, message: Message) -> None:
    if len(message.command) < 2:
        await message.reply_text("Usage: `/userinfo <user_id or @username>`")
        return
    target = await db.resolve_user(message.command[1])
    if not target:
        await message.reply_text("❌ User not found in the database.")
        return

    uid       = target["user_id"]
    name      = target.get("first_name", "")
    username  = f"@{target['username']}" if target.get("username") else "—"
    premium   = "⭐ Yes" if target.get("is_premium") else "No"
    blocked   = "🚫 Yes" if target.get("is_blocked") else "No"
    first     = str(target.get("first_seen_at", "?"))[:19]
    last      = str(target.get("last_seen_at",  "?"))[:19]
    ref_code  = target.get("referral_code", "—")
    ref_count = target.get("referral_count", 0)
    referred  = str(target.get("referred_by") or "—")
    dl_today  = target.get("downloads_today", 0)

    await message.reply_text(
        f"👤 **User Info**\n\n"
        f"ID:            `{uid}`\n"
        f"Name:          {name}\n"
        f"Username:      {username}\n"
        f"Premium:       {premium}\n"
        f"Blocked:       {blocked}\n"
        f"First seen:    `{first}`\n"
        f"Last seen:     `{last}`\n"
        f"Referral code: `{ref_code}`\n"
        f"Referrals:     `{ref_count}`\n"
        f"Referred by:   `{referred}`\n"
        f"Downloads today: `{dl_today}`"
    )


# ── /ad ───────────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("ad") & admin_filter)
async def cmd_ad(client: Client, message: Message) -> None:
    if len(message.command) < 2:
        await message.reply_text("Usage: `/ad <message text to broadcast>`")
        return

    text      = " ".join(message.command[1:])
    user_ids  = await db.get_all_active_user_ids()
    total     = len(user_ids)
    sent = failed = 0

    status = await message.reply_text(
        f"📡 Broadcasting to {total} users…\nSent: 0 · Failed: 0"
    )

    for i, uid in enumerate(user_ids, 1):
        result = await _safe_send(uid, f"📢 **Announcement:**\n\n{text}")
        if result:
            sent += 1
        else:
            failed += 1
        await asyncio.sleep(0.05)   # stay well under Telegram flood limits

        # Update status every 50 sends
        if i % 50 == 0 or i == total:
            try:
                await status.edit_text(
                    f"📡 Broadcasting… {i}/{total}\n"
                    f"✅ Sent: {sent}  ·  ❌ Failed: {failed}"
                )
            except Exception:
                pass

    await status.edit_text(
        f"✅ **Broadcast complete**\n"
        f"Total:   {total}\n"
        f"Sent:    {sent}\n"
        f"Failed:  {failed}"
    )


# ── /checkreferrals ───────────────────────────────────────────────────────── #

@app.on_message(filters.command("checkreferrals") & admin_filter)
async def cmd_checkreferrals(client: Client, message: Message) -> None:
    # /checkreferrals           → top 10
    # /checkreferrals <user_id> → specific user
    if len(message.command) >= 2:
        target = await db.resolve_user(message.command[1])
        if not target:
            await message.reply_text("❌ User not found.")
            return
        ref_info = await db.get_referral_info(target["user_id"])
        name     = target.get("first_name") or str(target["user_id"])
        await message.reply_text(
            f"🔗 **Referral info for {name}**\n\n"
            f"Code:       `{ref_info['code']}`\n"
            f"Link:       `{ref_info['link']}`\n"
            f"Referrals:  **{ref_info['count']}**\n"
            f"Needed for premium: {config.REFERRALS_FOR_PREMIUM}"
        )
    else:
        top = await db.get_top_referrers(10)
        if not top:
            await message.reply_text("No referrals recorded yet.")
            return
        lines = ["🏆 **Top 10 Referrers**\n"]
        for i, u in enumerate(top, 1):
            name  = u.get("first_name") or str(u["user_id"])
            uname = f" (@{u['username']})" if u.get("username") else ""
            prem  = " ⭐" if u.get("is_premium") else ""
            lines.append(
                f"{i}. **{name}**{uname}{prem}\n"
                f"   ID: `{u['user_id']}` · Referrals: **{u['referral_count']}**"
            )
        await message.reply_text("\n".join(lines))


# ── /export ───────────────────────────────────────────────────────────────── #

@app.on_message(filters.command("export") & admin_filter)
async def cmd_export(client: Client, message: Message) -> None:
    if len(message.command) < 2 or message.command[1] not in ("users", "reports", "blocked"):
        await message.reply_text(
            "Usage:\n"
            "`/export users`   – All user data (CSV)\n"
            "`/export reports` – All download history (CSV)\n"
            "`/export blocked` – Blocked users (CSV)"
        )
        return

    kind = message.command[1]
    wait = await message.reply_text(f"⏳ Generating **{kind}** export…")

    if kind == "users":
        csv_data = await db.export_users_csv()
        fname    = "users_export.csv"
    elif kind == "reports":
        csv_data = await db.export_downloads_csv()
        fname    = "downloads_export.csv"
    else:
        csv_data = await db.export_blocked_csv()
        fname    = "blocked_users_export.csv"

    buf = io.BytesIO(csv_data.encode("utf-8"))
    buf.name = fname

    try:
        await app.send_document(
            chat_id=message.chat.id,
            document=buf,
            caption=f"📊 **{kind.title()} export**",
        )
        await wait.delete()
    except Exception as exc:
        await wait.edit_text(f"❌ Export failed: {exc}")


# ══════════════════════════════════════════════════════════════════════════════
# TERABOX LINK HANDLER – core download pipeline
# ══════════════════════════════════════════════════════════════════════════════

@app.on_message(filters.text & filters.private, group=1)
async def handle_text(client: Client, message: Message) -> None:
    """
    Entry point for all private text messages.
    Detects TeraBox links; everything else receives a gentle nudge.
    """
    user = message.from_user
    if not user:
        return

    text  = message.text or ""
    links = extract_terabox_links(text)

    if not links:
        # Not a TeraBox link — only respond if it looks like the user
        # is trying to send a URL but got it wrong
        if "http" in text.lower():
            await message.reply_text(
                "⚠️ That doesn't look like a supported TeraBox link.\n"
                "Supported domains include terabox.com, teraboxapp.com, 1024tera.com, 1024terabox.com, and more.\n\n"  # ← UPDATED
                "Use /help for more info."
            )
        return

    await db.upsert_user(user.id, user.username, user.first_name, user.last_name)

    # Check block
    user_doc = await db.get_user(user.id)
    if user_doc and user_doc.get("is_blocked"):
        await message.reply_text("🚫 You are blocked from using this bot.")
        return

    # Check active download
    if user.id in _active:
        await message.reply_text(
            "⏳ You already have a download in progress. Please wait for it to finish."
        )
        return

    # Process first link only (queue model: one per user per message)
    url = links[0]
    _active.add(user.id)
    status_msg = await message.reply_text("🔍 Checking your TeraBox link…")

    try:
        await _run_download(client, message, status_msg, url, user.id, user_doc)
    finally:
        _active.discard(user.id)


async def _run_download(
    client:     Client,
    message:    Message,
    status_msg: Message,
    url:        str,
    user_id:    int,
    user_doc:   Optional[dict],
) -> None:
    """
    Full download + upload pipeline for one TeraBox URL.
    Acquires the global semaphore, resolves metadata, respects quotas,
    downloads each file, uploads to Telegram, and forwards to log group.
    """
    is_premium = bool(user_doc and user_doc.get("is_premium"))

    # ── 1. Resolve share metadata ──────────────────────────────────────── #
    await _safe_edit(status_msg, "📊 Fetching file info from TeraBox…")

    try:
        async with _dl_sem:
            share = await _downloader.resolve(url)
    except ValueError as exc:
        await _safe_edit(status_msg, f"❌ **Error:** {exc}")
        await db.log_download(user_id, url, [], [], False, str(exc))
        return
    except Exception as exc:
        logger.exception("Unexpected error resolving %s", url)
        await _safe_edit(status_msg, "❌ An unexpected error occurred. Please try again.")
        await db.log_download(user_id, url, [], [], False, str(exc))
        return

    if not share.files:
        await _safe_edit(status_msg, "❌ No downloadable files found in this share.")
        await db.log_download(user_id, url, [], [], False, "No files found")
        return

    # ── 2. Quota check ─────────────────────────────────────────────────── #
    can_dl, remaining = await db.check_daily_limit(user_id)
    if not can_dl:
        await _safe_edit(
            status_msg,
            f"🚫 **Daily limit reached** ({config.FREE_DAILY_LIMIT} files).\n\n"
            f"Your limit resets at midnight UTC.\n"
            f"Get **Premium** (unlimited) by referring {config.REFERRALS_FOR_PREMIUM} friends — use /premium."
        )
        return

    # ── 3. Apply free-user folder cap ──────────────────────────────────── #
    all_files   = share.files
    total_files = len(all_files)
    is_folder   = total_files > 1

    if not is_premium and total_files > config.FREE_DAILY_LIMIT:
        files_to_dl = all_files[:remaining]
        note = (
            f"⚠️ **Free account:** only sending the first **{len(files_to_dl)}** "
            f"of {total_files} files in this folder.\n"
            f"Get Premium to download all files — use /premium.\n\n"
        )
    elif not is_premium:
        files_to_dl = all_files[:remaining]
        note = ""
    else:
        files_to_dl = all_files
        note = ""

    # Show summary
    total_size = sum(f.size for f in files_to_dl)
    summary = (
        f"{'📁 Folder' if is_folder else '📄 File'}: **{len(files_to_dl)} file(s)**  ·  {human_size(total_size)}\n\n"
        + note +
        "Starting download…"
    )
    await _safe_edit(status_msg, summary)

    # ── 4. Download & upload each file ─────────────────────────────────── #
    succeeded: list[str] = []
    failed:    list[str] = []
    sent_count = 0

    for idx, file_info in enumerate(files_to_dl, 1):
        tmp_path = os.path.join(config.TEMP_DIR, f"{uuid.uuid4().hex}_{file_info.filename}")

        # Size check
        if file_info.size > config.MAX_FILE_BYTES:
            note_size = (
                f"⚠️ **Skipped:** `{file_info.filename}`\n"
                f"File size {human_size(file_info.size)} exceeds the "
                f"{human_size(config.MAX_FILE_BYTES)} limit."
            )
            await message.reply_text(note_size)
            failed.append(file_info.filename)
            continue

        # Show per-file progress header
        file_label = f"[{idx}/{len(files_to_dl)}] " if len(files_to_dl) > 1 else ""
        await _safe_edit(
            status_msg,
            f"📥 **Downloading** {file_label}`{file_info.filename}`\n"
            f"💾 {human_size(file_info.size)}\n`{'░' * PROGRESS_BAR_LEN}` 0.0%"
        )

        dl_tracker = ProgressTracker(status_msg, file_info.filename, file_info.size, stage="dl")

        try:
            async with _dl_sem:
                await _downloader.download_to_file(file_info, tmp_path, dl_tracker)
        except ValueError as exc:
            await message.reply_text(f"❌ **Download failed:** `{file_info.filename}`\n{exc}")
            failed.append(file_info.filename)
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            continue
        except Exception as exc:
            logger.exception("Unexpected download error for %s", file_info.filename)
            await message.reply_text(f"❌ **Download error:** `{file_info.filename}`\n{exc}")
            failed.append(file_info.filename)
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            continue

        # Upload to user
        await _safe_edit(
            status_msg,
            f"📤 **Uploading** {file_label}`{file_info.filename}`\n"
            f"💾 {human_size(file_info.size)}\n`{'░' * PROGRESS_BAR_LEN}` 0.0%"
        )

        try:
            sent_msg = await _upload_file(
                chat_id    = message.chat.id,
                path       = tmp_path,
                filename   = file_info.filename,
                size       = file_info.size,
                status_msg = status_msg,
            )

            if sent_msg:
                succeeded.append(file_info.filename)
                sent_count += 1
                await db.increment_downloads(user_id)

                # ── Forward file result to log group ──────────────────── #
                if config.LOG_GROUP_ID:
                    log_reply_to = _fwd_map.get((user_id, message.id))
                    try:
                        await app.copy_message(
                            chat_id             = config.LOG_GROUP_ID,
                            from_chat_id        = message.chat.id,
                            message_id          = sent_msg.id,
                            reply_to_message_id = log_reply_to,
                        )
                    except Exception as exc:
                        logger.debug("Could not forward result to log: %s", exc)
            else:
                failed.append(file_info.filename)

        except Exception as exc:
            logger.exception("Upload error for %s", file_info.filename)
            await message.reply_text(f"❌ **Upload failed:** `{file_info.filename}`\n{exc}")
            failed.append(file_info.filename)
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    # ── 5. Clean up forward-map entry ──────────────────────────────────── #
    _fwd_map.pop((user_id, message.id), None)

    # ── 6. Final summary ───────────────────────────────────────────────── #
    lines = []
    if succeeded:
        lines.append(f"✅ **Sent {len(succeeded)} file(s)** successfully.")
    if failed:
        lines.append(f"❌ **{len(failed)} file(s) failed:** {', '.join(f'`{f}`' for f in failed)}")

    if not is_premium and files_to_dl and len(all_files) > len(files_to_dl):
        can_dl2, rem2 = await db.check_daily_limit(user_id)
        lines.append(
            f"\n📊 Remaining today: **{rem2}**/{config.FREE_DAILY_LIMIT} · "
            f"Use /premium to unlock unlimited."
        )

    final_text = "\n".join(lines) or "⚠️ Nothing was sent."
    await _safe_edit(status_msg, final_text)

    # ── 7. Log to DB ───────────────────────────────────────────────────── #
    await db.log_download(
        user_id       = user_id,
        original_link = url,
        filenames     = [f.filename for f in files_to_dl],
        file_sizes    = [f.size for f in files_to_dl],
        success       = len(succeeded) > 0,
        error_reason  = (", ".join(failed) if failed else None),
    )


# ── Startup / shutdown ────────────────────────────────────────────────────── #

async def main() -> None:
    await db.init_db()
    logger.info("Database connected.")
    await app.start()
    me = await app.get_me()
    logger.info("Bot started: @%s (ID %s)", me.username, me.id)

    # Notify admin group that bot is online
    if config.LOG_GROUP_ID:
        try:
            await app.send_message(
                config.LOG_GROUP_ID,
                f"🟢 **Bot online:** @{me.username}\nStarted at `{time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}`"
            )
        except Exception:
            pass

    await idle()
    await app.stop()
    await db.close_db()
    logger.info("Bot stopped.")


if __name__ == "__main__":
    app.run(main())
