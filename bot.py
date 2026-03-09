"""
Geo News Bot
Telegram channels -> #war-updates (Discord)
Reuters RSS       -> #war-news (Discord)

Telegram source channels:
  @MenchOsint, @FotrosResistancee, @ourwarstoday,
  @auroraintel, @Middle_East_Spectator

Media handling:
  - Photos    : uploaded directly to Discord
  - Videos    : if under 25MB uploaded directly, else uploaded to catbox.moe
                and posted as an inline-playable link
  - Documents : linked back to Telegram

Bias detection:
  Posts containing one-sided language get a "Maybe Biased" label automatically.
"""

import os
import asyncio
import aiohttp
import logging
import hashlib
import json
import re
import feedparser
from datetime import datetime, timezone
from bs4 import BeautifulSoup

import discord
from discord.ext import tasks

from telethon import TelegramClient, events
from telethon.tl.types import (
    MessageMediaPhoto,
    MessageMediaDocument,
    DocumentAttributeVideo,
)

# ─────────────────────────────────────────────────────────────────────────────
#  CONFIG  —  set every value below as an environment variable on Koyeb
# ─────────────────────────────────────────────────────────────────────────────

TELEGRAM_API_ID    = int(os.getenv("TELEGRAM_API_ID",   "0"))
TELEGRAM_API_HASH  = os.getenv("TELEGRAM_API_HASH",     "YOUR_API_HASH")
TELEGRAM_PHONE     = os.getenv("TELEGRAM_PHONE",        "+977XXXXXXXXXX")

DISCORD_TOKEN          = os.getenv("DISCORD_TOKEN",          "YOUR_DISCORD_TOKEN")
WAR_UPDATES_CHANNEL_ID = int(os.getenv("WAR_UPDATES_CHANNEL_ID", "0"))  # Telegram forwards
WAR_NEWS_CHANNEL_ID    = int(os.getenv("WAR_NEWS_CHANNEL_ID",    "0"))  # Reuters RSS

RSS_CHECK_INTERVAL = int(os.getenv("RSS_CHECK_INTERVAL", "5"))  # minutes

SEEN_FILE    = "seen_rss.json"
CATCHUP_FLAG = "catchup_done.flag"

# ─────────────────────────────────────────────────────────────────────────────
#  TELEGRAM SOURCE CHANNELS
# ─────────────────────────────────────────────────────────────────────────────

TELEGRAM_SOURCES = {
    "MenchOsint": {
        "handle"  : "MenchOsint",
        "label"   : "MenchOsint",
        "color"   : 0x2F80ED,
        "url"     : "https://t.me/MenchOsint",
    },
    "FotrosResistancee": {
        "handle"  : "FotrosResistancee",
        "label"   : "AryJeay / Fotros",
        "color"   : 0x27AE60,
        "url"     : "https://t.me/FotrosResistancee",
    },
    "ourwarstoday": {
        "handle"  : "ourwarstoday",
        "label"   : "Our Wars Today",
        "color"   : 0xE67E22,
        "url"     : "https://t.me/ourwarstoday",
    },
    "auroraintel": {
        "handle"  : "auroraintel",
        "label"   : "Aurora Intel",
        "color"   : 0x8E44AD,
        "url"     : "https://t.me/auroraintel",
    },
    "Middle_East_Spectator": {
        "handle"  : "Middle_East_Spectator",
        "label"   : "Middle East Spectator",
        "color"   : 0xC0392B,
        "url"     : "https://t.me/Middle_East_Spectator",
    },
}

# ─────────────────────────────────────────────────────────────────────────────
#  REUTERS RSS
# ─────────────────────────────────────────────────────────────────────────────

REUTERS_FEEDS = [
    "https://feeds.reuters.com/reuters/worldNews",
    "https://feeds.reuters.com/Reuters/worldNews",
    "https://www.reutersagency.com/feed/?best-topics=political-general&post_type=best",
]

GEOPOLITICS_KEYWORDS = [
    # Middle East
    "iran", "israel", "gaza", "hamas", "hezbollah", "west bank", "palestin",
    "netanyahu", "idf", "beirut", "tehran", "jerusalem", "tel aviv",
    "middle east", "yemen", "houthi", "syria", "iraq", "lebanon",
    # US foreign policy
    "pentagon", "state department", "white house", "sanctions", "airstrike",
    "us military", "nato", "biden", "trump", "diplomacy",
    # Broader geopolitics
    "ukraine", "russia", "putin", "zelensky", "china", "taiwan", "north korea",
    "nuclear", "missile", "war", "conflict", "ceasefire", "invasion",
    "geopolit", "coup", "rebellion", "protest", "uprising",
]

# ─────────────────────────────────────────────────────────────────────────────
#  BIAS DETECTION
#  If a message contains obviously one-sided language it gets flagged
# ─────────────────────────────────────────────────────────────────────────────

BIAS_PHRASES = [
    # Pro-Iran / resistance axis
    "zionist regime", "zionist entity", "axis of resistance", "islamic resistance",
    "death to israel", "death to america", "great satan", "little satan",
    "resistance front", "martyrdom", "shaheed",
    # Pro-Israel / western
    "terrorist organization", "iran-backed terrorists", "proxy forces",
    "islamic terrorists", "radical islamists",
    # Pro-Russia
    "special military operation", "nato aggression", "nazi ukraine",
    "denazification",
    # Generic one-sided
    "genocide", "apartheid state", "occupation forces", "settler colonialism",
    "ethnic cleansing",
]

def detect_bias(text: str) -> bool:
    t = text.lower()
    return any(phrase in t for phrase in BIAS_PHRASES)

# ─────────────────────────────────────────────────────────────────────────────
#  LOGGING
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("geonews.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────────────────────
#  DISCORD CLIENT
# ─────────────────────────────────────────────────────────────────────────────

intents = discord.Intents.all()
discord_client = discord.Client(intents=intents)

# ─────────────────────────────────────────────────────────────────────────────
#  SEEN TRACKING  (for RSS only — Telegram uses live events)
# ─────────────────────────────────────────────────────────────────────────────

seen: set = set()

def load_seen() -> set:
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE) as f:
                return set(json.load(f))
        except Exception:
            pass
    return set()

def save_seen():
    with open(SEEN_FILE, "w") as f:
        json.dump(list(seen)[-5000:], f)

def uid(url: str) -> str:
    return hashlib.md5(url.encode()).hexdigest()

# ─────────────────────────────────────────────────────────────────────────────
#  CATBOX UPLOADER  —  free, no account, Discord plays videos inline
# ─────────────────────────────────────────────────────────────────────────────

async def upload_to_catbox(data: bytes, filename: str) -> str | None:
    """Upload bytes to catbox.moe and return the direct URL."""
    try:
        form = aiohttp.FormData()
        form.add_field("reqtype", "fileupload")
        form.add_field("userhash", "")
        form.add_field("fileToUpload", data, filename=filename)
        async with aiohttp.ClientSession() as session:
            async with session.post(
                "https://catbox.moe/user/api.php",
                data=form,
                timeout=aiohttp.ClientTimeout(total=60),
            ) as r:
                if r.status == 200:
                    url = await r.text()
                    url = url.strip()
                    if url.startswith("https://"):
                        log.info(f"Uploaded to catbox: {url}")
                        return url
    except Exception as e:
        log.error(f"Catbox upload failed: {e}")
    return None

# ─────────────────────────────────────────────────────────────────────────────
#  TELEGRAM MESSAGE HANDLER
# ─────────────────────────────────────────────────────────────────────────────

async def handle_telegram_message(event, source: dict, tg_client: TelegramClient):
    """Process a new Telegram message and forward it to Discord."""
    channel = discord_client.get_channel(WAR_UPDATES_CHANNEL_ID)
    if not channel:
        log.error("war-updates channel not found")
        return

    message  = event.message
    text     = message.text or message.message or ""
    msg_link = f"https://t.me/{source['handle']}/{message.id}"
    biased   = detect_bias(text)

    # Build the base embed
    embed = discord.Embed(
        color     = source["color"],
        timestamp = datetime.now(timezone.utc),
    )

    # Author line always shows source name
    author_name = f"{source['label']}"
    if biased:
        author_name += "   |   ⚠️ Maybe Biased"
    embed.set_author(name=author_name, url=source["url"])

    # Message text
    if text:
        # Trim if too long for Discord embed
        display_text = text[:3900] + ("…" if len(text) > 3900 else "")
        embed.description = display_text

    embed.set_footer(text=f"Source: {source['label']}  •  {msg_link}")

    # ── Handle media ─────────────────────────────────────────────────────────
    files_to_send = []

    if message.media:

        # PHOTO
        if isinstance(message.media, MessageMediaPhoto):
            try:
                photo_bytes = await tg_client.download_media(message.media, bytes)
                if photo_bytes:
                    files_to_send.append(
                        discord.File(
                            fp       = __import__("io").BytesIO(photo_bytes),
                            filename = "photo.jpg",
                        )
                    )
                    embed.set_image(url="attachment://photo.jpg")
            except Exception as e:
                log.error(f"Photo download failed: {e}")

        # VIDEO / DOCUMENT
        elif isinstance(message.media, MessageMediaDocument):
            doc  = message.media.document
            mime = doc.mime_type or ""
            size = doc.size or 0
            is_video = (
                mime.startswith("video/") or
                any(isinstance(a, DocumentAttributeVideo) for a in doc.attributes)
            )

            if is_video:
                ext = "mp4" if "mp4" in mime else "mov" if "mov" in mime else "mp4"
                filename = f"video.{ext}"

                if size <= 24 * 1024 * 1024:
                    # Under 25MB — upload directly to Discord
                    try:
                        video_bytes = await tg_client.download_media(message.media, bytes)
                        if video_bytes:
                            files_to_send.append(
                                discord.File(
                                    fp       = __import__("io").BytesIO(video_bytes),
                                    filename = filename,
                                )
                            )
                    except Exception as e:
                        log.error(f"Video download failed: {e}")
                else:
                    # Over 25MB — upload to catbox.moe
                    try:
                        video_bytes = await tg_client.download_media(message.media, bytes)
                        if video_bytes:
                            catbox_url = await upload_to_catbox(video_bytes, filename)
                            if catbox_url:
                                embed.add_field(
                                    name  = "Video",
                                    value = catbox_url,
                                    inline= False,
                                )
                            else:
                                embed.add_field(
                                    name  = "Video",
                                    value = f"[Watch on Telegram]({msg_link})",
                                    inline= False,
                                )
                    except Exception as e:
                        log.error(f"Large video handling failed: {e}")
                        embed.add_field(
                            name  = "Video",
                            value = f"[Watch on Telegram]({msg_link})",
                            inline= False,
                        )

    # Send to Discord
    try:
        if files_to_send:
            await channel.send(embed=embed, files=files_to_send)
        else:
            await channel.send(embed=embed)
        log.info(f"[{source['label']}] Forwarded message {message.id}")
    except discord.HTTPException as e:
        log.error(f"Discord send error: {e}")

# ─────────────────────────────────────────────────────────────────────────────
#  REUTERS RSS
# ─────────────────────────────────────────────────────────────────────────────

def is_geopolitics(title: str, summary: str = "") -> bool:
    text = (title + " " + summary).lower()
    return any(k in text for k in GEOPOLITICS_KEYWORDS)

def clean_html(raw: str) -> str:
    return BeautifulSoup(raw, "html.parser").get_text(separator=" ").strip()

async def fetch_reuters() -> list[dict]:
    articles = []
    for feed_url in REUTERS_FEEDS:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    feed_url,
                    timeout  = aiohttp.ClientTimeout(total=12),
                    headers  = {"User-Agent": "Mozilla/5.0 (compatible; GeoNewsBot/1.0)"},
                ) as r:
                    if r.status != 200:
                        continue
                    xml = await r.text(errors="ignore")
            feed = feedparser.parse(xml)
            for e in feed.entries:
                title   = e.get("title", "").strip()
                link    = e.get("link",  "").strip()
                summary = clean_html(e.get("summary", e.get("description", "")))[:400]
                pub     = e.get("published", "")
                if not title or not link:
                    continue
                if not is_geopolitics(title, summary):
                    continue
                articles.append({
                    "title"  : title,
                    "link"   : link,
                    "summary": summary,
                    "pub"    : pub,
                })
            if articles:
                break   # stop trying other feed URLs once one works
        except Exception as ex:
            log.error(f"Reuters feed error ({feed_url}): {ex}")
    return articles

async def rss_catchup():
    global seen
    log.info("RSS catch-up — marking existing Reuters articles as seen...")
    articles = await fetch_reuters()
    for a in articles:
        seen.add(uid(a["link"]))
    save_seen()
    open(CATCHUP_FLAG, "w").write("done")
    log.info(f"RSS catch-up done — {len(articles)} articles marked.")

async def rss_poll():
    global seen
    channel = discord_client.get_channel(WAR_NEWS_CHANNEL_ID)
    if not channel:
        log.error("war-news channel not found — check WAR_NEWS_CHANNEL_ID")
        return

    articles = await fetch_reuters()
    posted   = 0

    for a in articles:
        aid = uid(a["link"])
        if aid in seen:
            continue
        seen.add(aid)

        biased = detect_bias(a["title"] + " " + a["summary"])

        embed = discord.Embed(
            title     = a["title"],
            url       = a["link"],
            color     = 0xFF8000,
            timestamp = datetime.now(timezone.utc),
        )
        if a["summary"]:
            embed.description = a["summary"] + ("…" if len(a["summary"]) >= 400 else "")

        author_name = "Reuters"
        if biased:
            author_name += "   |   ⚠️ Maybe Biased"
        embed.set_author(name=author_name, url="https://www.reuters.com")
        embed.set_footer(text=f"Source: Reuters  •  {a['pub'] or 'Just published'}")

        try:
            await channel.send(embed=embed)
            posted += 1
            log.info(f"[Reuters] {a['title'][:70]}")
            await asyncio.sleep(1.5)
        except discord.HTTPException as e:
            log.error(f"Discord RSS send error: {e}")

    save_seen()
    if posted:
        log.info(f"Reuters: {posted} new article(s) posted.")

# ─────────────────────────────────────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────────────────────────────────────

async def main():
    global seen
    seen = load_seen()

    # ── Telegram client ───────────────────────────────────────────────────────
    tg_client = TelegramClient("geonews_session", TELEGRAM_API_ID, TELEGRAM_API_HASH)
    await tg_client.start(phone=TELEGRAM_PHONE)
    log.info("Telegram client connected.")

    # Register event handlers for each source channel
    for handle, source in TELEGRAM_SOURCES.items():
        @tg_client.on(events.NewMessage(chats=source["handle"]))
        async def handler(event, src=source):
            await handle_telegram_message(event, src, tg_client)

    log.info(f"Listening to {len(TELEGRAM_SOURCES)} Telegram channels.")

    # ── Discord client ────────────────────────────────────────────────────────
    @discord_client.event
    async def on_ready():
        log.info(f"Discord logged in as {discord_client.user}")
        log.info(f"war-updates: {WAR_UPDATES_CHANNEL_ID} | war-news: {WAR_NEWS_CHANNEL_ID}")

        # RSS catch-up on first run
        if not os.path.exists(CATCHUP_FLAG):
            await rss_catchup()

        # Start RSS polling loop
        while True:
            await rss_poll()
            await asyncio.sleep(RSS_CHECK_INTERVAL * 60)

    # Run both clients together
    await asyncio.gather(
        tg_client.run_until_disconnected(),
        discord_client.start(DISCORD_TOKEN),
    )


if __name__ == "__main__":
    missing = []
    if TELEGRAM_API_ID   == 0:             missing.append("TELEGRAM_API_ID")
    if TELEGRAM_API_HASH == "YOUR_API_HASH": missing.append("TELEGRAM_API_HASH")
    if TELEGRAM_PHONE    == "+977XXXXXXXXXX": missing.append("TELEGRAM_PHONE")
    if DISCORD_TOKEN     == "YOUR_DISCORD_TOKEN": missing.append("DISCORD_TOKEN")
    if WAR_UPDATES_CHANNEL_ID == 0:        missing.append("WAR_UPDATES_CHANNEL_ID")
    if WAR_NEWS_CHANNEL_ID    == 0:        missing.append("WAR_NEWS_CHANNEL_ID")

    if missing:
        print(f"\nMissing environment variables: {', '.join(missing)}\n")
    else:
        asyncio.run(main())
