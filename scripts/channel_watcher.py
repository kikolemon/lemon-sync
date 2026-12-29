import asyncio
import os
import re
import time
from typing import Any
import aiohttp
from hydrogram import Client
from hydrogram.errors import FloodWait

WORKER_BASE_URL = os.environ["WORKER_BASE_URL"].rstrip("/")
WORKER_API_KEY = os.environ["WORKER_API_KEY"]
TG_API_ID = int(os.environ["TG_API_ID"])
TG_API_HASH = os.environ["TG_API_HASH"]
TG_STRING_SESSION = os.environ["TG_STRING_SESSION"]
SYNC_CHANNELS = os.environ.get("SYNC_CHANNELS", "true").lower() == "true"
CHANNEL_GAP_SEC = max(0.3, min(float(os.environ.get("CHANNEL_GAP_SEC", "1.0")), 5.0))

STARTAPP_RE = re.compile(r"startapp=([A-Za-z0-9_-]{3,128})")


def extract_links(msg) -> list[dict[str, str]]:
    found = []
    seen = set()

    def add_url(url: str | None, origin: str):
        if not url:
            return
        m = STARTAPP_RE.search(url)
        if m and m.group(1) not in seen:
            seen.add(m.group(1))
            found.append({"param": m.group(1), "url": url, "origin": origin})

    rm = getattr(msg, "reply_markup", None)
    if rm and getattr(rm, "inline_keyboard", None):
        for row in rm.inline_keyboard:
            for btn in row:
                add_url(getattr(btn, "url", None), "inline_button")
                wa = getattr(btn, "web_app", None)
                if wa:
                    add_url(getattr(wa, "url", None), "inline_button")

    for ent in list(msg.entities or []) + list(msg.caption_entities or []):
        add_url(getattr(ent, "url", None), "channel_post")

    body = " ".join(filter(None, [msg.text, msg.caption]))
    for url in re.findall(r"https?://[^\s<>]+", body):
        add_url(url.rstrip('"\x27.,;:)'), "channel_post")

    return found


async def worker_request(http: aiohttp.ClientSession, method: str, path: str, body: Any = None):
    headers = {
        "Authorization": f"Bearer {WORKER_API_KEY}",
        "Content-Type": "application/json",
    }
    async with http.request(method, f"{WORKER_BASE_URL}{path}", headers=headers, json=body) as res:
        res.raise_for_status()
        return await res.json()


async def sync_dialogs(app: Client, http: aiohttp.ClientSession):
    channels = []
    async for dialog in app.get_dialogs(limit=250):
        chat = dialog.chat
        if str(chat.type) not in ("ChatType.CHANNEL", "ChatType.SUPERGROUP", "channel", "supergroup"):
            continue
        channels.append({
            "chat_id": str(chat.id),
            "name": chat.title or str(chat.id),
            "username": f"@{chat.username}" if getattr(chat, "username", None) else "",
            "is_admin": bool(getattr(chat, "is_creator", False)),
            "member_count": int(getattr(chat, "members_count", 0) or 0),
            "photo_url": "",
        })
    await worker_request(http, "POST", "/api/channels/sync", {"channels": channels})


async def watch_targets(app: Client, http: aiohttp.ClientSession):
    data = await worker_request(http, "GET", "/api/channels/targets")
    targets = data.get("channels", [])
    first_scan_limit = max(1, min(int(data.get("first_scan_limit") or 20), 200))
    max_catchup = max(200, min(int(os.environ.get("MAX_CATCHUP_POSTS", "2000")), 5000))
    if not targets:
        return

    status_batch = []
    for idx, ch in enumerate(targets):
        chat_id = int(ch["chat_id"])
        last_seen = int(ch.get("last_seen_msg_id") or 0)
        newest_seen = last_seen
        is_first_scan = last_seen == 0
        scan_limit = first_scan_limit if is_first_scan else max_catchup
        seen_params = set()
        batch_items = []
        scanned = 0
        err_msg = ""
        scanned_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

        try:
            if idx > 0:
                await asyncio.sleep(CHANNEL_GAP_SEC)

            for attempt in range(2):
                try:
                    batch_items.clear()
                    seen_params.clear()
                    scanned = 0
                    newest_seen = last_seen
                    async for msg in app.get_chat_history(chat_id, limit=scan_limit):
                        scanned += 1
                        if not is_first_scan and msg.id <= last_seen:
                            break
                        if msg.id > newest_seen:
                            newest_seen = msg.id

                        post_date = msg.date.isoformat() if getattr(msg, "date", None) else ""
                        for item in extract_links(msg):
                            if item["param"] in seen_params:
                                continue
                            seen_params.add(item["param"])
                            batch_items.append({
                                "source_message_id": msg.id,
                                "source_post_date": post_date,
                                "source_param": item["param"],
                                "source_url": item["url"],
                                "source_origin": "watcher_auto",
                            })
                    break
                except FloodWait as fw:
                    wait_s = int(getattr(fw, "value", 10) or 10)
                    if wait_s <= 90 and attempt == 0:
                        print(f"[floodwait] {ch.get('name', chat_id)}: sleeping {wait_s + 2}s")
                        await asyncio.sleep(wait_s + 2)
                        continue
                    err_msg = f"FloodWait {wait_s}s"
                    newest_seen = last_seen
                    batch_items.clear()
                    break

            if not err_msg and batch_items:
                for i in range(0, len(batch_items), 200):
                    chunk = batch_items[i:i + 200]
                    await worker_request(http, "POST", "/api/ingest/watcher-batch", {
                        "source_channel_id": str(chat_id),
                        "source_channel_name": ch.get("name", str(chat_id)),
                        "source_channel_username": ch.get("username", ""),
                        "items": chunk,
                    })
        except Exception as exc:
            err_msg = str(exc)[:180]
            newest_seen = last_seen
            print(f"[warn] {ch.get('name', chat_id)} skipped: {err_msg}")

        status_batch.append({
            "chat_id": str(chat_id),
            "last_seen_msg_id": newest_seen if newest_seen > last_seen else 0,
            "last_scan_at": scanned_at,
            "last_error": err_msg,
            "last_found_count": len(batch_items),
        })
        print(f"[watch] {ch.get('name', chat_id)}: scanned={scanned} links={len(batch_items)} last_seen={last_seen}->{newest_seen}{' err=' + err_msg if err_msg else ''}")

    if status_batch:
        try:
            await worker_request(http, "POST", "/api/channels/scan-status", {
                "watcher_version": "3.5",
                "results": status_batch,
            })
        except Exception:
            for item in status_batch:
                if item["last_seen_msg_id"]:
                    try:
                        await worker_request(http, "POST", "/api/channels/checkpoint", {
                            "chat_id": item["chat_id"],
                            "last_seen_msg_id": item["last_seen_msg_id"],
                        })
                    except Exception:
                        pass


async def main():
    app = Client(
        name="sync_reader",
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
                await sync_dialogs(app, http)
            await watch_targets(app, http)
    finally:
        await app.stop()


if __name__ == "__main__":
    asyncio.run(main())
