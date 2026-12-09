import asyncio
import hashlib
import io
import logging
import os
import re
from dataclasses import dataclass
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

import httpx
from telegram import BotCommand, InputMediaPhoto, InputMediaVideo, Update
from telegram.constants import ChatAction, ParseMode
from telegram.error import TelegramError
from telegram.ext import (
    AIORateLimiter,
    Application,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("ig-bot")

# Configuration
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
RAPIDAPI_KEY = os.environ.get("RAPIDAPI_KEY", "").strip()
RAPIDAPI_HOST = os.environ.get(
    "RAPIDAPI_HOST",
    "instagram-downloader-download-instagram-stories-videos4.p.rapidapi.com",
).strip()
RAPIDAPI_PATH = os.environ.get("RAPIDAPI_PATH", "/convert").strip()
if not RAPIDAPI_PATH.startswith("/"):
    RAPIDAPI_PATH = f"/{RAPIDAPI_PATH}"

WEBHOOK_URL = (
    os.environ.get("WEBHOOK_URL") or os.environ.get("RENDER_EXTERNAL_URL") or ""
).strip().rstrip("/")
PORT = int(os.environ.get("PORT", "10000"))

MAX_TG_BYTES = 49 * 1024 * 1024  # 49 MB margin under Telegram's 50 MB bot limit
MAX_CONCURRENT_DOWNLOADS = 4

IG_URL_REGEX = re.compile(
    r"https?://(?:www\.)?(?:instagram\.com|instagr\.am)/[^\s<>\"']+",
    re.IGNORECASE,
)
USERNAME_REGEX = re.compile(r"^[A-Za-z0-9._]{1,30}$")

CDN_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": "https://www.instagram.com/",
}

IGNORED_KEYS = {
    "thumbnail",
    "thumb",
    "cover",
    "avatar",
    "profile_pic",
    "profile_pic_url",
}
CONTAINER_KEYS = (
    "result",
    "data",
    "media",
    "medias",
    "items",
    "links",
    "carousel",
    "stories",
    "highlights",
)


@dataclass
class MediaItem:
    url: str
    is_video: bool


def clean_instagram_url(raw_url: str) -> str:
    """Strip tracking params like ?igsh= while keeping img_index if present."""
    parsed = urlparse(raw_url.rstrip(".,!?;)"))
    query = parse_qs(parsed.query)
    kept_query = {}
    if "img_index" in query:
        kept_query["img_index"] = query["img_index"][0]
    return urlunparse(
        (parsed.scheme or "https", parsed.netloc, parsed.path, "", urlencode(kept_query), "")
    )


def parse_media_items(payload: object) -> list[MediaItem]:
    """Recursively extract and deduplicate media URLs from RapidAPI JSON responses."""
    seen_urls: set[str] = set()
    items: list[MediaItem] = []

    def add_item(url: str, is_video: bool) -> None:
        if url.startswith("http") and url not in seen_urls:
            seen_urls.add(url)
            items.append(MediaItem(url=url, is_video=is_video))

    def walk(node: object) -> None:
        if isinstance(node, list):
            for element in node:
                walk(element)
            return

        if not isinstance(node, dict):
            return

        type_hint = " ".join(
            str(node.get(k, ""))
            for k in ("type", "mime", "ext", "format", "name", "media_type")
        ).lower()

        # 1. Explicit video URL
        video_url = node.get("video_url") or node.get("hd_url") or node.get("sd_url")
        if isinstance(video_url, str) and video_url.startswith("http"):
            add_item(video_url, is_video=True)
            return

        # 2. Generic URL / download link (can be a string OR a nested list/dict)
        for key in ("url", "download_url", "link", "src"):
            val = node.get(key)
            if isinstance(val, str) and val.startswith("http"):
                is_vid = (
                    node.get("is_video") is True
                    or "video" in type_hint
                    or "mp4" in type_hint
                    or ".mp4" in val.lower()
                )
                add_item(val, is_video=is_vid)
                return
            if isinstance(val, (list, dict)):
                walk(val)
                return

        # 3. Explicit image URL
        image_url = node.get("image_url") or node.get("display_url")
        if isinstance(image_url, str) and image_url.startswith("http"):
            add_item(image_url, is_video=False)
            return

        # 4. Recurse into known container fields
        for key in CONTAINER_KEYS:
            if key in node and key not in IGNORED_KEYS:
                walk(node[key])

    walk(payload)
    return items


async def fetch_instagram_media(
    client: httpx.AsyncClient, target_url: str
) -> list[MediaItem]:
    """Query the RapidAPI downloader endpoint for any public Instagram URL."""
    api_url = f"https://{RAPIDAPI_HOST}{RAPIDAPI_PATH}"
    headers = {
        "x-rapidapi-key": RAPIDAPI_KEY,
        "x-rapidapi-host": RAPIDAPI_HOST,
    }
    resp = await client.get(
        api_url, headers=headers, params={"url": target_url}, timeout=30.0
    )
    resp.raise_for_status()
    return parse_media_items(resp.json())


async def download_media_stream(
    client: httpx.AsyncClient, item: MediaItem, semaphore: asyncio.Semaphore
) -> tuple[io.BytesIO | None, MediaItem, float]:
    """Stream media into memory with a 49 MB cap to protect Render RAM and Telegram limits."""
    async with semaphore:
        async with client.stream(
            "GET", item.url, headers=CDN_HEADERS, timeout=60.0
        ) as resp:
            resp.raise_for_status()

            content_type = resp.headers.get("content-type", "").lower()
            if "video/" in content_type:
                item.is_video = True
            elif "image/" in content_type:
                item.is_video = False

            content_length = resp.headers.get("content-length")
            if content_length and content_length.isdigit():
                size_bytes = int(content_length)
                if size_bytes > MAX_TG_BYTES:
                    return None, item, round(size_bytes / (1024 * 1024), 1)

            buf = io.BytesIO()
            total_bytes = 0
            async for chunk in resp.aiter_bytes(chunk_size=65536):
                total_bytes += len(chunk)
                if total_bytes > MAX_TG_BYTES:
                    buf.close()
                    return None, item, round(total_bytes / (1024 * 1024), 1)
                buf.write(chunk)

            buf.seek(0)
            buf.name = "video.mp4" if item.is_video else "photo.jpg"
            return buf, item, round(total_bytes / (1024 * 1024), 1)


async def send_downloaded_media(
    update: Update,
    results: list[tuple[io.BytesIO | None, MediaItem, float]],
) -> None:
    """Send media as 10-item Telegram albums, falling back to single items or links."""
    ready = [(buf, item) for buf, item, _ in results if buf is not None]
    oversized = [(item, size_mb) for buf, item, size_mb in results if buf is None]

    try:
        if len(ready) == 1:
            buf, item = ready[0]
            if item.is_video:
                await update.message.reply_video(video=buf, supports_streaming=True)
            else:
                await update.message.reply_photo(photo=buf)

        elif len(ready) > 1:
            for i in range(0, len(ready), 10):
                batch = ready[i : i + 10]
                media_group = [
                    InputMediaVideo(media=buf, supports_streaming=True)
                    if item.is_video
                    else InputMediaPhoto(media=buf)
                    for buf, item in batch
                ]
                try:
                    await update.message.reply_media_group(media=media_group)
                except TelegramError:
                    for buf, item in batch:
                        buf.seek(0)
                        if item.is_video:
                            await update.message.reply_video(
                                video=buf, supports_streaming=True
                            )
                        else:
                            await update.message.reply_photo(photo=buf)

        if oversized:
            lines = [
                f"• [Media {idx} (~{size_mb}+ MB)]({item.url})"
                for idx, (item, size_mb) in enumerate(oversized, start=1)
            ]
            await update.message.reply_text(
                "These files exceed Telegram's 50 MB bot limit—open directly:\n"
                + "\n".join(lines),
                parse_mode=ParseMode.MARKDOWN,
                disable_web_page_preview=True,
            )
    finally:
        for buf, _ in ready:
            buf.close()


async def process_instagram_target(update: Update, target_url: str) -> None:
    status_msg = await update.message.reply_text("Fetching media...")
    client: httpx.AsyncClient = update.get_bot().bot_data["http"]

    try:
        await update.message.chat.send_action(ChatAction.TYPING)
        items = await fetch_instagram_media(client, target_url)

        if not items:
            await status_msg.edit_text(
                "No media found. Make sure the account is public and the link/username is valid."
            )
            return

        await status_msg.edit_text(f"Downloading {len(items)} item(s)...")
        action = ChatAction.UPLOAD_VIDEO if items[0].is_video else ChatAction.UPLOAD_PHOTO
        await update.message.chat.send_action(action)

        semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)
        tasks = [download_media_stream(client, item, semaphore) for item in items]
        downloaded = await asyncio.gather(*tasks)

        await send_downloaded_media(update, downloaded)
        await status_msg.delete()

    except httpx.HTTPStatusError as exc:
        code = exc.response.status_code
        logger.warning("Upstream HTTP %s for %s", code, target_url)
        if code == 429:
            await status_msg.edit_text(
                "Rate limit reached on the Instagram API. Try again in a minute."
            )
        else:
            await status_msg.edit_text(
                f"Instagram API returned HTTP {code}. Verify the profile is public."
            )
    except Exception as exc:
        logger.exception("Failed processing %s", target_url)
        await status_msg.edit_text(f"Failed to fetch media: {exc}")


async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(
        "Send me any public Instagram link or command:\n\n"
        "• Paste a Post, Carousel, Reel, Story, or Highlight link\n"
        "• `/stories <username>` — fetch active stories\n"
        "• `/highlights <highlight_link>` — fetch all slides in a highlight",
        parse_mode=ParseMode.MARKDOWN,
    )


async def stories_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not context.args:
        await update.message.reply_text("Usage: `/stories username`", parse_mode=ParseMode.MARKDOWN)
        return

    username = context.args[0].strip().lstrip("@").rstrip("/")
    if not USERNAME_REGEX.match(username):
        await update.message.reply_text("Invalid Instagram username.")
        return

    await process_instagram_target(
        update, f"https://www.instagram.com/stories/{username}/"
    )


async def highlights_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not context.args:
        await update.message.reply_text(
            "Usage: `/highlights <highlight_link>`\n"
            "Example: `/highlights https://www.instagram.com/stories/highlights/179.../`",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    raw = context.args[0].strip()
    match = IG_URL_REGEX.search(raw)
    if match:
        await process_instagram_target(update, clean_instagram_url(match.group(0)))
        return

    username = raw.lstrip("@").rstrip("/")
    if USERNAME_REGEX.match(username):
        await process_instagram_target(
            update, f"https://www.instagram.com/stories/highlights/{username}/"
        )
    else:
        await update.message.reply_text(
            "Please pass a valid Instagram highlight link (`/stories/highlights/...` or `/s/...`).",
            parse_mode=ParseMode.MARKDOWN,
        )


async def handle_message_link(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    text = update.message.text or ""
    match = IG_URL_REGEX.search(text)
    if not match:
        return

    clean_url = clean_instagram_url(match.group(0))
    await process_instagram_target(update, clean_url)


async def post_init(app: Application) -> None:
    app.bot_data["http"] = httpx.AsyncClient(follow_redirects=True)
    await app.bot.set_my_commands(
        [
            BotCommand("start", "Show usage instructions"),
            BotCommand("stories", "Fetch active stories by username"),
            BotCommand("highlights", "Fetch highlight slides from a link"),
        ]
    )


async def post_shutdown(app: Application) -> None:
    client: httpx.AsyncClient | None = app.bot_data.get("http")
    if client:
        await client.aclose()


def main() -> None:
    if not BOT_TOKEN or not RAPIDAPI_KEY:
        raise RuntimeError(
            "Missing required environment variables: BOT_TOKEN and RAPIDAPI_KEY must be set."
        )

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .rate_limiter(AIORateLimiter(max_retries=3))
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CommandHandler("help", start_cmd))
    app.add_handler(CommandHandler("stories", stories_cmd))
    app.add_handler(CommandHandler("highlights", highlights_cmd))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message_link))

    if WEBHOOK_URL:
        token_digest = hashlib.sha256(BOT_TOKEN.encode()).hexdigest()
        webhook_path = token_digest[:32]
        webhook_secret = token_digest[32:]
        logger.info("Starting webhook on port %s at %s/...", PORT, WEBHOOK_URL)
        app.run_webhook(
            listen="0.0.0.0",
            port=PORT,
            url_path=webhook_path,
            webhook_url=f"{WEBHOOK_URL}/{webhook_path}",
            secret_token=webhook_secret,
            drop_pending_updates=False,
        )
    else:
        logger.info("WEBHOOK_URL not set; starting local polling mode...")
        app.run_polling(drop_pending_updates=False)


if __name__ == "__main__":
    main()
