"""
downloader.py – TeraBox link validation, metadata resolution, and
                chunked async download with progress-callback support.
"""
from __future__ import annotations

import asyncio
import os
import re
import time
from dataclasses import dataclass, field
from typing import AsyncIterator, Awaitable, Callable, Optional
from urllib.parse import parse_qs, urlparse

import aiohttp
from aiohttp import ClientSession, ClientTimeout, TCPConnector

import config

# ── TeraBox domain whitelist ──────────────────────────────────────────────── #

TERABOX_DOMAINS: frozenset[str] = frozenset({
    "terabox.com",         "www.terabox.com",
    "teraboxapp.com",      "www.teraboxapp.com",
    "1024tera.com",        "www.1024tera.com",
    "1024terabox.com",     "www.1024terabox.com",     # ← ADDED
    "teraboxlink.com",     "www.teraboxlink.com",
    "terafileshare.com",   "www.terafileshare.com",
    "4funbox.co",          "www.4funbox.co",
    "mirrobox.com",        "www.mirrobox.com",
    "nephobox.com",        "www.nephobox.com",
    "freeterabox.com",     "www.freeterabox.com",
    "teraboxshare.com",    "www.teraboxshare.com",
    "terabox.fun",         "www.terabox.fun",
    "terabox.club",        "www.terabox.club",
    "terabox.xyz",         "www.terabox.xyz",
    "tibibox.com",         "www.tibibox.com",
    "teraboxvip.com",      "www.teraboxvip.com",
    "teraboxapp.online",   "www.teraboxapp.online",
})

_URL_RE = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)

TERABOX_API  = "https://www.terabox.com"
APP_ID       = "250528"

_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)

_BASE_HEADERS: dict[str, str] = {
    "User-Agent":      _BROWSER_UA,
    "Accept":          "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer":         "https://www.terabox.com/",
    "Origin":          "https://www.terabox.com",
}

# TeraBox errno → human-readable message
_ERRNO_MAP: dict[int, str] = {
    -6:     "Invalid or expired cookie. Please refresh TERABOX_COOKIE.",
    2:      "This share link has been cancelled or does not exist.",
    4:      "Login is required to access this share link.",
    9:      "File not found.",
    110:    "Share link has expired.",
    111:    "Share link is private or has been deleted.",
    400210: "Session expired or invalid cookie. Please refresh TERABOX_COOKIE.",  # ← ADDED
    9013:   "Too many requests – TeraBox is rate-limiting. Try again later.",
}

# File category int → media type hint
_CATEGORY_MAP: dict[int, str] = {
    1: "video",
    2: "audio",
    3: "photo",
    6: "video",   # short video
}


# ── Data classes ──────────────────────────────────────────────────────────── #

@dataclass
class TeraboxFile:
    """Represents a single file inside a TeraBox share."""
    fs_id:    int
    filename: str
    size:     int       # bytes
    is_dir:   bool
    category: int       # 1=video, 2=audio, 3=image, 5=document, …
    path:     str = "/"
    dlink:    str = ""  # authenticated direct-download URL


@dataclass
class TeraboxShare:
    """Resolved share metadata including the full flat file list."""
    surl:      str
    uk:        str
    shareid:   str
    sign:      str
    timestamp: str
    files:     list[TeraboxFile] = field(default_factory=list)


# ── URL helpers ───────────────────────────────────────────────────────────── #

def is_terabox_link(url: str) -> bool:
    """Return True iff *url* points to a TeraBox domain."""
    try:
        host = urlparse(url).netloc.lower()
        return host in TERABOX_DOMAINS
    except Exception:
        return False


def extract_terabox_links(text: str) -> list[str]:
    """Extract and return every TeraBox URL found in *text*."""
    return [u for u in _URL_RE.findall(text) if is_terabox_link(u)]


def _extract_surl(url: str) -> str:
    """
    Pull the short-URL token from any TeraBox link format:
      • https://www.terabox.com/s/{token}
      • https://terabox.com/sharing/link?surl={token}
      • https://1024tera.com/s/{token}
    """
    parsed = urlparse(url)

    # Pattern 1: /s/{token}  or  /sharing/{token}
    m = re.search(r"/s/([A-Za-z0-9_-]+)", parsed.path)
    if m:
        return m.group(1)

    # Pattern 2: ?surl=  in query string
    qs = parse_qs(parsed.query)
    if "surl" in qs:
        return qs["surl"][0]

    # Pattern 3: bare path token  /ABCDE123
    parts = [p for p in parsed.path.split("/") if p]
    if parts:
        return parts[-1]

    return ""


# ── Helper functions ──────────────────────────────────────────────────────── #

def human_size(n: int) -> str:
    """Return bytes as a human-readable string (e.g. '1.4 GB')."""
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024  # type: ignore[assignment]
    return f"{n:.1f} TB"


def human_speed(bps: float) -> str:
    """Return bytes-per-second as a human-readable speed string."""
    return human_size(int(bps)) + "/s"


def fmt_time(seconds: float) -> str:
    """Format a duration in seconds as MM:SS or HH:MM:SS."""
    seconds = max(0, int(seconds))
    h, rem  = divmod(seconds, 3600)
    m, s    = divmod(rem, 60)
    if h:
        return f"{h:02d}:{m:02d}:{s:02d}"
    return f"{m:02d}:{s:02d}"


def guess_media_type(filename: str) -> str:
    """Return 'video', 'audio', 'photo', or 'document' based on extension."""
    ext = os.path.splitext(filename)[1].lower()
    if ext in {".mp4", ".mkv", ".avi", ".mov", ".webm", ".m4v", ".flv", ".ts", ".3gp"}:
        return "video"
    if ext in {".mp3", ".flac", ".ogg", ".opus", ".m4a", ".wav", ".aac", ".wma"}:
        return "audio"
    if ext in {".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".tiff"}:
        return "photo"
    return "document"


# ── TeraBox downloader class ──────────────────────────────────────────────── #

ProgressCB = Callable[[int, int], Awaitable[None]]


class TeraboxDownloader:
    """
    Async client for TeraBox share resolution and file downloading.
    Uses the TERABOX_COOKIE from environment for authenticated access.
    """

    def __init__(self, cookie: str = "") -> None:
        self.cookie: str = cookie or config.TERABOX_COOKIE

    # ── Session factory ───────────────────────────────────────────────── #

    def _session(self) -> ClientSession:
        return ClientSession(
            connector=TCPConnector(ssl=True, limit=8),
            timeout=ClientTimeout(total=config.REQUEST_TIMEOUT, connect=10),
            headers={**_BASE_HEADERS, "Cookie": self.cookie},
        )

    # ── Raw API calls ─────────────────────────────────────────────────── #

    async def _api_get(
        self,
        session: ClientSession,
        path: str,
        params: dict,
        *,
        retries: int = config.MAX_RETRIES,
    ) -> dict:
        """GET *path* on TERABOX_API with retry / back-off."""
        url = f"{TERABOX_API}{path}"
        last_exc: Exception = RuntimeError("No attempts made")
        for attempt in range(retries):
            try:
                async with session.get(url, params=params) as resp:
                    resp.raise_for_status()
                    return await resp.json(content_type=None)
            except Exception as exc:
                last_exc = exc
                if attempt < retries - 1:
                    await asyncio.sleep(config.RETRY_BASE_DELAY * 2 ** attempt)
        raise last_exc

    # ── Share metadata ────────────────────────────────────────────────── #

    async def _fetch_share_info(
        self, session: ClientSession, surl: str
    ) -> dict:
        return await self._api_get(
            session,
            "/api/shorturlinfo",
            {"app_id": APP_ID, "shorturl": surl, "root": "1"},
        )

    async def _fetch_file_list_page(
        self,
        session:   ClientSession,
        surl:      str,
        uk:        str,
        shareid:   str,
        sign:      str,
        timestamp: str,
        dir_path:  str = "/",
        page:      int = 1,
        num:       int = 20,
    ) -> list[dict]:
        data = await self._api_get(
            session,
            "/share/list",
            {
                "app_id":   APP_ID,
                "shorturl": surl,
                "shareUk":  uk,
                "sign":     sign,
                "timestamp": timestamp,
                "num":      str(num),
                "page":     str(page),
                "order":    "name",
                "desc":     "0",
                "root":     "1",
                "dir":      dir_path,
            },
        )
        return data.get("list", [])

    async def _fetch_download_url(
        self,
        session:   ClientSession,
        surl:      str,
        fs_id:     int,
        filename:  str,
        uk:        str,
        shareid:   str,
        sign:      str,
        timestamp: str,
    ) -> str:
        """
        Ask TeraBox for the direct download URL of a specific file.
        Falls back to an empty string on failure.
        """
        try:
            data = await self._api_get(
                session,
                "/api/download",
                {
                    "app_id":    APP_ID,
                    "sign":      sign,
                    "timestamp": timestamp,
                    "shorturl":  surl,
                    "primaryid": str(fs_id),
                    "fid":       str(fs_id),
                    "filename":  filename,
                    "uk":        uk,
                    "shareid":   shareid,
                },
            )
            if data.get("errno") == 0:
                return data.get("dlink", "")
        except Exception:
            pass
        return ""

    # ── File list parsing ─────────────────────────────────────────────── #

    @staticmethod
    def _parse_items(raw: list[dict], dir_path: str) -> list[TeraboxFile]:
        out: list[TeraboxFile] = []
        for item in raw:
            out.append(TeraboxFile(
                fs_id    = int(item.get("fs_id", 0)),
                filename = item.get("server_filename") or item.get("filename") or "unknown",
                size     = int(item.get("size", 0)),
                is_dir   = bool(item.get("isdir", 0)),
                category = int(item.get("category", 0)),
                path     = dir_path,
                dlink    = item.get("dlink", ""),
            ))
        return out

    async def _collect_all_files(
        self,
        session:   ClientSession,
        surl:      str,
        uk:        str,
        shareid:   str,
        sign:      str,
        timestamp: str,
        dir_path:  str = "/",
    ) -> list[TeraboxFile]:
        """
        Recursively collect every file under *dir_path* in the share.
        Handles pagination (20 items per page).
        """
        result: list[TeraboxFile] = []
        page, page_size = 1, 20

        while True:
            raw = await self._fetch_file_list_page(
                session, surl, uk, shareid, sign, timestamp,
                dir_path=dir_path, page=page, num=page_size,
            )
            if not raw:
                break

            items = self._parse_items(raw, dir_path)
            for item in items:
                if item.is_dir:
                    sub = f"{dir_path.rstrip('/')}/{item.filename}"
                    children = await self._collect_all_files(
                        session, surl, uk, shareid, sign, timestamp,
                        dir_path=sub,
                    )
                    result.extend(children)
                else:
                    result.append(item)

            if len(raw) < page_size:
                break
            page += 1

        return result

    # ── Public: resolve ───────────────────────────────────────────────── #

    async def resolve(self, url: str) -> TeraboxShare:
        """
        Fully resolve a TeraBox share URL.

        For file links  → returns a TeraboxShare with one file.
        For folder links → recursively traverses and returns all files.

        Raises ValueError with a human-readable message on any API error.
        """
        surl = _extract_surl(url)
        if not surl:
            raise ValueError("Cannot extract share token from URL. Is this a valid TeraBox link?")

        async with self._session() as session:
            info = await self._fetch_share_info(session, surl)

            errno = int(info.get("errno", -1))
            if errno != 0:
                msg = _ERRNO_MAP.get(errno, f"TeraBox API error {errno}.")
                raise ValueError(msg)

            uk        = str(info.get("uk",        ""))
            shareid   = str(info.get("shareid",   ""))
            sign      = str(info.get("sign",      ""))
            timestamp = str(info.get("timestamp", ""))
            raw_list  = info.get("list", [])

            # Parse top-level items; expand any directories
            top_items = self._parse_items(raw_list, "/")
            files: list[TeraboxFile] = []

            for item in top_items:
                if item.is_dir:
                    sub_path = f"/{item.filename}"
                    children = await self._collect_all_files(
                        session, surl, uk, shareid, sign, timestamp,
                        dir_path=sub_path,
                    )
                    files.extend(children)
                else:
                    files.append(item)

            # Fill in any missing dlinks via the download API
            for f in files:
                if not f.dlink:
                    f.dlink = await self._fetch_download_url(
                        session, surl, f.fs_id, f.filename,
                        uk, shareid, sign, timestamp,
                    )

        return TeraboxShare(
            surl=surl, uk=uk, shareid=shareid,
            sign=sign, timestamp=timestamp, files=files,
        )

    # ── Public: download_to_file ──────────────────────────────────────── #

    async def download_to_file(
        self,
        file_info:   TeraboxFile,
        dest_path:   str,
        progress_cb: Optional[ProgressCB] = None,
    ) -> None:
        """
        Download *file_info* to *dest_path* in streaming chunks.

        *progress_cb(downloaded_bytes, total_bytes)* is called after
        every chunk; callers are expected to rate-limit edits themselves.

        Raises ValueError on unrecoverable errors.
        Cleans up a partial *.part* file on failure.
        """
        if not file_info.dlink:
            raise ValueError(f"No download link available for '{file_info.filename}'.")

        part_path = dest_path + ".part"

        async with self._session() as session:
            # Resolve any redirects first to get the real CDN URL
            cdn_url = await self._resolve_redirect(session, file_info.dlink)

            for attempt in range(config.MAX_RETRIES):
                try:
                    dl_timeout = ClientTimeout(
                        total=None,   # no total cap – file can be large
                        connect=20,
                        sock_read=60,
                    )
                    async with session.get(
                        cdn_url,
                        allow_redirects=True,
                        timeout=dl_timeout,
                    ) as resp:
                        resp.raise_for_status()
                        total = int(
                            resp.headers.get("Content-Length", file_info.size) or 0
                        )
                        downloaded = 0

                        try:
                            with open(part_path, "wb") as fh:
                                async for chunk in resp.content.iter_chunked(config.CHUNK_SIZE):
                                    fh.write(chunk)
                                    downloaded += len(chunk)
                                    if progress_cb:
                                        await progress_cb(downloaded, total or downloaded)

                            os.rename(part_path, dest_path)
                            return  # success

                        except Exception:
                            if os.path.exists(part_path):
                                os.unlink(part_path)
                            raise

                except aiohttp.ClientResponseError as exc:
                    if exc.status == 429:
                        wait = config.RETRY_BASE_DELAY * 2 ** attempt
                        await asyncio.sleep(wait)
                        if attempt == config.MAX_RETRIES - 1:
                            raise ValueError(
                                "TeraBox is rate-limiting downloads. Please wait and try again."
                            ) from exc
                        continue
                    if attempt == config.MAX_RETRIES - 1:
                        raise ValueError(f"Download failed with HTTP {exc.status}.") from exc
                    await asyncio.sleep(config.RETRY_BASE_DELAY * 2 ** attempt)

                except asyncio.TimeoutError:
                    if attempt == config.MAX_RETRIES - 1:
                        raise ValueError("Download timed out. The file server may be slow.")
                    await asyncio.sleep(config.RETRY_BASE_DELAY * 2 ** attempt)

                except Exception as exc:
                    if attempt == config.MAX_RETRIES - 1:
                        raise ValueError(f"Download failed: {exc}") from exc
                    await asyncio.sleep(config.RETRY_BASE_DELAY * 2 ** attempt)

    # ── Redirect resolver ─────────────────────────────────────────────── #

    async def _resolve_redirect(
        self, session: ClientSession, url: str
    ) -> str:
        """
        Follow the redirect chain of an authenticated dlink to get
        the final CDN URL. Returns the original URL on failure.
        """
        for attempt in range(config.MAX_RETRIES):
            try:
                async with session.head(
                    url,
                    allow_redirects=True,
                    timeout=ClientTimeout(total=20),
                ) as resp:
                    return str(resp.url)
            except Exception:
                if attempt == config.MAX_RETRIES - 1:
                    return url
                await asyncio.sleep(config.RETRY_BASE_DELAY)
        return url
