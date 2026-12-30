import asyncio
import os
import re
import time
from typing import Any
import aiohttp
from hydrogram import Client, raw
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


def _peer_key(peer) -> tuple[str, int] | None:
    if isinstance(peer, raw.types.PeerChannel):
        return ("channel", peer.channel_id)
    if isinstance(peer, raw.types.PeerChat):
        return ("chat", peer.chat_id)
    if isinstance(peer, raw.types.PeerUser):
        return ("user", peer.user_id)
    return None


def _to_input_peer(peer, chats_by_id: dict[int, Any], users_by_id: dict[int, Any]):
    if isinstance(peer, raw.types.PeerChannel):
        ch = chats_by_id.get(peer.channel_id)
        access_hash = getattr(ch, "access_hash", None) if ch is not None else None
        if access_hash is not None:
            return raw.types.InputPeerChannel(channel_id=peer.channel_id, access_hash=access_hash)
        return None
    if isinstance(peer, raw.types.PeerChat):
        return raw.types.InputPeerChat(chat_id=peer.chat_id)
    if isinstance(peer, raw.types.PeerUser):
        u = users_by_id.get(peer.user_id)
        access_hash = getattr(u, "access_hash", None) if u is not None else None
        if access_hash is not None:
            return raw.types.InputPeerUser(user_id=peer.user_id, access_hash=access_hash)
        return None
    return None


async def sync_dialogs(app: Client, http: aiohttp.ClientSession):
    seen: dict[str, dict[str, Any]] = {}
    offset_date = 0
    offset_id = 0
    offset_peer = raw.types.InputPeerEmpty()
    skipped_forbidden = 0

    for _page in range(3):
        res = None
        for attempt in range(2):
            try:
                res = await app.invoke(
                    raw.functions.messages.GetDialogs(
                        offset_date=offset_date,
                        offset_id=offset_id,
                        offset_peer=offset_peer,
                        limit=100,
                        hash=0,
                    )
                )
                break
            except FloodWait as fw:
                wait_s = int(getattr(fw, "value", 10) or 10)
                if wait_s <= 30 and attempt == 0:
                    print(f"[floodwait] sync_dialogs: sleeping {wait_s + 2}s")
                    await asyncio.sleep(wait_s + 2)
                    continue
                print(f"[warn] sync_dialogs FloodWait {wait_s}s; keeping {len(seen)} channels")
                res = None
                break

        if res is None:
            break

        dialogs = list(getattr(res, "dialogs", None) or [])
        chats = list(getattr(res, "chats", None) or [])
        users = list(getattr(res, "users", None) or [])
        messages = list(getattr(res, "messages", None) or [])

        chats_by_id = {}
        for c in chats:
            cid = getattr(c, "id", None)
            if cid is not None:
                chats_by_id[cid] = c
            if isinstance(c, (raw.types.ChannelForbidden, raw.types.ChatForbidden)):
                skipped_forbidden += 1
                continue
            if not isinstance(c, raw.types.Channel):
                continue
            if getattr(c, "left", False):
                continue
            chat_id = str(int(f"-100{c.id}"))
            if chat_id in seen:
                continue
            username = getattr(c, "username", None) or ""
            seen[chat_id] = {
                "chat_id": chat_id,
                "name": getattr(c, "title", None) or chat_id,
                "username": f"@{username}" if username else "",
                "is_admin": bool(getattr(c, "creator", False)),
                "member_count": int(getattr(c, "participants_count", 0) or 0),
                "photo_url": "",
            }

        if len(dialogs) < 100:
            break

        users_by_id = {u.id: u for u in users if getattr(u, "id", None) is not None}
        msg_dates_by_peer: dict[tuple[tuple[str, int], int], int] = {}
        for m in messages:
            m_peer = _peer_key(getattr(m, "peer_id", None))
            m_id = getattr(m, "id", None)
            m_date = int(getattr(m, "date", 0) or 0)
            if m_peer is not None and m_id is not None and m_date:
                msg_dates_by_peer[(m_peer, m_id)] = m_date

        next_peer = None
        next_id = offset_id
        next_date = offset_date
        for d in reversed(dialogs):
            d_peer = getattr(d, "peer", None)
            inp = _to_input_peer(d_peer, chats_by_id, users_by_id)
            if inp is None:
                continue
            top_id = int(getattr(d, "top_message", 0) or 0)
            pk = _peer_key(d_peer)
            top_date = msg_dates_by_peer.get((pk, top_id), 0) if pk is not None else 0
            next_peer = inp
            next_id = top_id
            next_date = top_date
            break

        if next_peer is None or (next_date == offset_date and next_id == offset_id):
            break
        offset_peer = next_peer
        offset_id = next_id
        offset_date = next_date

    channels = list(seen.values())
    print(f"[sync] channels={len(channels)} skipped_forbidden={skipped_forbidden}")
    if channels:
        await worker_request(http, "POST", "/api/channels/sync", {"channels": channels})


def _is_d1_quota_error(exc: Exception) -> bool:
    txt = str(exc).lower()
    return ("d1_error" in txt) or ("exceeded" in txt and "limit" in txt) or ("429" in txt and "quota" in txt)


async def _save_channel_status(
    http: aiohttp.ClientSession,
    row: dict[str, Any],
    include_version: bool,
):
    payload: dict[str, Any] = {"results": [row]}
    if include_version:
        payload["watcher_version"] = "3.7"
    try:
        await worker_request(http, "POST", "/api/channels/scan-status", payload)
    except Exception as exc:
        if _is_d1_quota_error(exc):
            raise
        if row.get("last_seen_msg_id"):
            try:
                await worker_request(http, "POST", "/api/channels/checkpoint", {
                    "chat_id": row["chat_id"],
                    "last_seen_msg_id": row["last_seen_msg_id"],
                })
            except Exception as cp_exc:
                if _is_d1_quota_error(cp_exc):
                    raise


async def watch_targets(app: Client, http: aiohttp.ClientSession):
    data = await worker_request(http, "GET", "/api/channels/targets")
    targets = data.get("channels", [])
    first_scan_limit = max(1, min(int(data.get("first_scan_limit") or 20), 200))
    max_catchup = max(50, min(int(os.environ.get("MAX_CATCHUP_POSTS", "250")), 1000))
    max_runtime_sec = max(120, min(int(os.environ.get("WATCH_MAX_SECONDS", "480")), 780))
    if not targets:
        return

    started_at = time.monotonic()
    sent_version = False

    for idx, ch in enumerate(targets):
        if time.monotonic() - started_at >= max_runtime_sec:
            print(f"[watch] soft budget ({max_runtime_sec}s) reached at channel {idx + 1}/{len(targets)}; remaining channels continue next run")
            break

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
                    if wait_s <= 45 and attempt == 0 and (time.monotonic() - started_at + wait_s + 2) < max_runtime_sec:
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
            if _is_d1_quota_error(exc):
                print(f"[quota] D1 limit hit; stopping cleanly at {ch.get('name', chat_id)}: {str(exc)[:180]}")
                break
            err_msg = str(exc)[:180]
            newest_seen = last_seen
            print(f"[warn] {ch.get('name', chat_id)} skipped: {err_msg}")

        row = {
            "chat_id": str(chat_id),
            "last_seen_msg_id": newest_seen if newest_seen > last_seen else 0,
            "last_scan_at": scanned_at,
            "last_error": err_msg,
            "last_found_count": len(batch_items),
        }
        try:
            await _save_channel_status(http, row, include_version=(not sent_version))
            sent_version = True
        except Exception as exc:
            if _is_d1_quota_error(exc):
                print(f"[quota] D1 limit hit saving checkpoint; stopping cleanly: {str(exc)[:180]}")
                break

        print(f"[watch] {ch.get('name', chat_id)}: scanned={scanned} links={len(batch_items)} last_seen={last_seen}->{newest_seen}{' err=' + err_msg if err_msg else ''}")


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
                try:
                    await sync_dialogs(app, http)
                except Exception as exc:
                    print(f"[warn] sync_dialogs skipped: {str(exc)[:180]}")
            await watch_targets(app, http)
    finally:
        await app.stop()


if __name__ == "__main__":
    asyncio.run(main())
