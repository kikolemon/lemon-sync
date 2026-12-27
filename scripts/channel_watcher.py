"""
RelayVault Auto-Watcher & Joined Channels Sync (No Admin Needed!)
----------------------------------------------------------------
- Runs on GitHub Actions using a ONE-TIME StringSession (TG_STRING_SESSION).
- TIP: Generate TG_STRING_SESSION using a secondary Telegram account so your
  main personal account stays 100% safe.
- Reads ONLY channels marked is_targeted=1 in your D1 joined_channels table.
- Extracts startapp links from BOTH caption text/entities AND inline_keyboard buttons!
- Tracks source_channel_id, source_channel_name, and source_message_id for every post.
- Sends extracted links to Cloudflare Worker (/api/ingest/watcher), which checks
  confirmed uploads (blocks 24h-deleted & re-posted duplicates forever!).
"""

import asyncio
import os
import re
from typing import Any

import aiohttp
from hydrogram import Client

WORKER_BASE_URL = os.environ["WORKER_BASE_URL"].rstrip("/")
WORKER_API_KEY = os.environ["WORKER_API_KEY"]
TG_API_ID = int(os.environ["TG_API_ID"])
TG_API_HASH = os.environ["TG_API_HASH"]
TG_STRING_SESSION = os.environ["TG_STRING_SESSION"]
SYNC_CHANNELS = os.environ.get("SYNC_CHANNELS", "true").lower() == "true"
MAX_POSTS_PER_CHANNEL = int(os.environ.get("MAX_POSTS_PER_CHANNEL", "30"))

STARTAPP_RE = re.compile(r"startapp=([A-Za-z0-9_-]{3,128})")


def extract_links_from_message(msg) -> list[dict[str, str]]:
    found = []
    seen = set()

    def add_url(url: str | None, origin: str):
        if not url:
            return
        m = STARTAPP_RE.search(url)
        if m and m.group(1) not in seen:
            seen.add(m.group(1))
            found.append({"param": m.group(1), "url": url, "origin": origin})

    # 1. Inline keyboard buttons
    rm = getattr(msg, "reply_markup", None)
    if rm and getattr(rm, "inline_keyboard", None):
        for row in rm.inline_keyboard:
            for btn in row:
                add_url(getattr(btn, "url", None), "inline_button")
                wa = getattr(btn, "web_app", None)
                if wa:
                    add_url(getattr(wa, "url", None), "inline_button")

    # 2. Hidden text links in caption/text entities
    for ent in list(msg.entities or []) + list(msg.caption_entities or []):
        add_url(getattr(ent, "url", None), "channel_post")

    # 3. Plain URLs in caption or message text
    body = " ".join(filter(None, [msg.text, msg.caption]))
    for url in re.findall(r"https?://[^\s"'<>]+", body):
        add_url(url, "channel_post")

    return found


async def worker_request(http: aiohttp.ClientSession, method: str, path: str, body: Any = None):
    headers = {
        "Authorization": f"Bearer {WORKER_API_KEY}",
        "Content-Type": "application/json",
    }
    async with http.request(method, f"{WORKER_BASE_URL}{path}", headers=headers, json=body) as res:
        res.raise_for_status()
        return await res.json()


async def sync_joined_channels(app: Client, http: aiohttp.ClientSession):
    channels = []
    async for dialog in app.get_dialogs(limit=250):
        chat = dialog.chat
        if str(chat.type) not in ("ChatType.CHANNEL", "ChatType.SUPERGROUP", "channel", "supergroup"):
            continue
        is_admin = bool(getattr(chat, "is_creator", False))
        channels.append({
            "chat_id": str(chat.id),
            "name": chat.title or str(chat.id),
            "username": f"@{chat.username}" if getattr(chat, "username", None) else "",
            "is_admin": is_admin,
            "member_count": int(getattr(chat, "members_count", 0) or 0),
            # Note: Telegram avatars are private CDN files; optional public photo_url
            # can be added via Bot/Colab file proxy if desired.
            "photo_url": "",
        })
    await worker_request(http, "POST", "/api/channels/sync", {"channels": channels})
    print(f"Synced {len(channels)} joined channels.")


async def watch_targets(app: Client, http: aiohttp.ClientSession):
    data = await worker_request(http, "GET", "/api/channels/targets")
    targets = data.get("channels", [])
    if not targets:
        print("No target channels enabled yet.")
        return

    for ch in targets:
        chat_id = int(ch["chat_id"])
        last_seen = int(ch.get("last_seen_msg_id") or 0)
        newest_seen = last_seen
        scan_limit = 500 if last_seen == 0 else max(MAX_POSTS_PER_CHANNEL, 200)
        seen_params = set()
        batch_items = []

        async for msg in app.get_chat_history(chat_id, limit=scan_limit):
            if msg.id <= last_seen:
                break
            if msg.id > newest_seen:
                newest_seen = msg.id

            for item in extract_links_from_message(msg):
                if item["param"] in seen_params:
                    continue
                seen_params.add(item["param"])
                batch_items.append({
                    "source_message_id": msg.id,
                    "source_param": item["param"],
                    "source_url": item["url"],
                    "source_origin": "watcher_auto",
                })

        if batch_items:
            await worker_request(http, "POST", "/api/ingest/watcher-batch", {
                "source_channel_id": str(chat_id),
                "source_channel_name": ch.get("name", str(chat_id)),
                "source_channel_username": ch.get("username", ""),
                "items": batch_items,
            })

        if newest_seen > last_seen:
            await worker_request(http, "POST", "/api/channels/checkpoint", {
                "chat_id": str(chat_id),
                "last_seen_msg_id": newest_seen,
            })
        print(f"Checked {ch.get('name')} ({chat_id}): {len(batch_items)} link(s) batched.")


async def main():
    app = Client(
        name="relay_watcher",
        api_id=TG_API_ID,
        api_hash=TG_API_HASH,
        session_string=TG_STRING_SESSION,
        in_memory=True,
        no_updates=True,
    )
    await app.start()
    try:
        async with aiohttp.ClientSession() as http:
            if SYNC_CHANNELS:
                await sync_joined_channels(app, http)
            await watch_targets(app, http)
    finally:
        await app.stop()


if __name__ == "__main__":
    asyncio.run(main())
