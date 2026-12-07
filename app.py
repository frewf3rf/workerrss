import asyncio
import json
import os
import time
import aiohttp
from aiohttp import web
import asyncpg

SUPABASE_DSN = (os.environ.get("SUPABASE_DSN") or os.environ.get("DATABASE_URL") or "").strip()
SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "0"))
TOTAL_SHARDS = max(1, int(os.environ.get("TOTAL_SHARDS", "1")))
CONCURRENCY = int(os.environ.get("CONCURRENCY", "40"))
PORT = int(os.environ.get("PORT", "7860"))

SPAM_SIGS = (
    "rorindianrat",
    "kasmjqtchodin2i1",
    "free otp",
    "otp panel",
    "otppanelshub",
    "luckypanel",
    "lucky panel",
    "shankspanel",
    "shanks panel",
    "free firebase",
    "free panel",
    "system msg",
    "t.me/",
    "cosmic_pin",
    "zzzz_pinned",
    "zzzz_ror_lock",
)

stats = {
    "started_at": time.time(),
    "shard": f"{SHARD_INDEX}/{TOTAL_SHARDS}",
    "shard_urls": 0,
    "cycles": 0,
    "archived_count": 0,
    "spam_dropped": 0,
    "errors": 0,
    "db_connected": False,
}

queue: asyncio.Queue = asyncio.Queue(maxsize=10000)
container_queue: asyncio.Queue = asyncio.Queue(maxsize=10000)


def is_spam(key: str, val) -> bool:
    s = (str(key) + " " + json.dumps(val, ensure_ascii=False)).lower()
    return any(sig in s for sig in SPAM_SIGS)


def extract_fields(val: dict):
    sender = str(val.get("sender") or val.get("from") or val.get("address") or "").replace("\x00", "")[:120]
    body = str(val.get("message") or val.get("body") or val.get("text") or "").replace("\x00", "")[:2000]
    received_at = str(val.get("dateTime") or val.get("date_time") or val.get("datetime") or val.get("time") or "").replace("\x00", "")[:80]
    phone = str(val.get("number") or val.get("phone") or "").replace("\x00", "")[:32]
    return phone, sender, body, received_at


async def db_writer():
    if not SUPABASE_DSN:
        print("SUPABASE_DSN not set; running in dry-run mode.", flush=True)
        while True:
            await queue.get()
            stats["archived_count"] += 1
            queue.task_done()

    pool = await asyncpg.create_pool(SUPABASE_DSN, min_size=1, max_size=3, ssl="require")
    stats["db_connected"] = True
    print("Connected to Supabase PostgreSQL.", flush=True)

    insert_sql = """
        INSERT INTO firebase_sms_archive
            (source_url, device_id, msg_key, phone_number, sender, body, received_at, raw_json)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
        ON CONFLICT (source_url, device_id, msg_key) DO NOTHING
    """
    upsert_container_sql = """
        INSERT INTO firebase_containers
            (source_url, device_id, phone_number, device_name, os_version, online, last_seen, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW())
        ON CONFLICT (source_url, device_id) DO UPDATE SET
            phone_number = CASE WHEN EXCLUDED.phone_number <> '' THEN EXCLUDED.phone_number ELSE firebase_containers.phone_number END,
            device_name = CASE WHEN EXCLUDED.device_name <> '' THEN EXCLUDED.device_name ELSE firebase_containers.device_name END,
            os_version = CASE WHEN EXCLUDED.os_version <> '' THEN EXCLUDED.os_version ELSE firebase_containers.os_version END,
            online = EXCLUDED.online,
            last_seen = NOW(),
            updated_at = NOW()
    """

    while True:
        did_work = False
        if not queue.empty():
            did_work = True
            batch = []
            while len(batch) < 100 and not queue.empty():
                batch.append(queue.get_nowait())
            try:
                async with pool.acquire() as conn:
                    await conn.executemany(insert_sql, batch)
                stats["archived_count"] += len(batch)
            except Exception as e:
                stats["errors"] += 1
                print(f"DB batch insert error: {e}", flush=True)
            finally:
                for _ in batch:
                    queue.task_done()

        if not container_queue.empty():
            did_work = True
            cbatch = []
            while len(cbatch) < 100 and not container_queue.empty():
                cbatch.append(container_queue.get_nowait())
            try:
                async with pool.acquire() as conn:
                    await conn.executemany(upsert_container_sql, cbatch)
            except Exception as e:
                stats["errors"] += 1
                print(f"Container upsert error: {e}", flush=True)
            finally:
                for _ in cbatch:
                    container_queue.task_done()

        if not did_work:
            await asyncio.sleep(0.2)


async def poll_one(session: aiohttp.ClientSession, sem: asyncio.Semaphore, db_url: str):
    async with sem:
        try:
            async with session.get(f"{db_url}/messages.json?shallow=true", timeout=aiohttp.ClientTimeout(total=5)) as r0:
                if r0.status != 200:
                    return
                shallow = await r0.json(content_type=None)
                if not isinstance(shallow, dict):
                    return
                dev_ids = [k for k in shallow.keys() if "dummy" not in str(k).lower()]
        except Exception:
            return

    for dev_id in dev_ids:
        url = f"{db_url}/messages/{dev_id}.json?orderBy=%22%24key%22&endAt=%222999999999999%22&limitToLast=25"
        async with sem:
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                    if resp.status != 200:
                        continue
                    msgs = await resp.json(content_type=None)
                    if not isinstance(msgs, dict):
                        continue
                    for msg_key, msg_val in msgs.items():
                        if not isinstance(msg_val, dict):
                            continue
                        if is_spam(msg_key, msg_val):
                            stats["spam_dropped"] += 1
                            continue
                        phone, sender, body, rec = extract_fields(msg_val)
                        if not queue.full():
                            raw_s = json.dumps(msg_val).replace("\\u0000", "")
                            queue.put_nowait((db_url, str(dev_id).replace("\x00", ""), str(msg_key).replace("\x00", ""), phone, sender, body, rec, raw_s))
            except Exception:
                pass

    clients_url = f"{db_url}/clients.json"
    async with sem:
        try:
            async with session.get(clients_url, timeout=aiohttp.ClientTimeout(total=6)) as resp:
                if resp.status != 200:
                    return
                cdata = await resp.json(content_type=None)
                if not isinstance(cdata, dict):
                    return
                for dev_id, c in cdata.items():
                    if not isinstance(c, dict) or "dummy" in str(dev_id).lower():
                        continue
                    phone = str(c.get("mobNo") or c.get("phoneNumber") or c.get("phone") or c.get("mobile") or c.get("sim1") or "").replace("\x00", "").strip()
                    if any(sig in phone.lower() for sig in SPAM_SIGS) or "@" in phone:
                        phone = ""
                    dname = str(c.get("model") or c.get("deviceName") or c.get("name") or "").replace("\x00", "").strip()
                    if any(sig in dname.lower() for sig in SPAM_SIGS) or "@" in dname:
                        dname = ""
                    os_ver = str(c.get("androidVersion") or c.get("osVersion") or c.get("android") or "").replace("\x00", "").strip()
                    if any(sig in os_ver.lower() for sig in SPAM_SIGS) or "@" in os_ver:
                        os_ver = ""
                    online = bool(c.get("status") is True or str(c.get("online", "")).lower() == "true")
                    if not container_queue.full():
                        container_queue.put_nowait((db_url, str(dev_id).replace("\x00", ""), phone[:32], dname[:120], os_ver[:64], online))
        except Exception:
            pass


async def load_shard_urls():
    all_urls = []
    if SUPABASE_DSN:
        try:
            conn = await asyncpg.connect(SUPABASE_DSN, ssl="require")
            rows = await conn.fetch("SELECT url FROM unqiuefb WHERE active = TRUE ORDER BY url")
            await conn.close()
            all_urls = [r["url"].strip().rstrip("/") for r in rows if r["url"]]
        except Exception as e:
            print(f"Failed loading unqiuefb from Supabase: {e}", flush=True)
    urls = all_urls[SHARD_INDEX::TOTAL_SHARDS]
    stats["shard_urls"] = len(urls)
    return urls


async def poll_loop(session: aiohttp.ClientSession, urls: list[str]):
    sem = asyncio.Semaphore(CONCURRENCY)
    last_refresh = time.time()
    while True:
        if time.time() - last_refresh >= (10 if not urls else 30):
            urls = await load_shard_urls()
            last_refresh = time.time()
        if not urls:
            await asyncio.sleep(5)
            continue
        tasks = [poll_one(session, sem, u) for u in urls]
        await asyncio.gather(*tasks, return_exceptions=True)
        stats["cycles"] += 1
        await asyncio.sleep(1)


async def handle_health(request):
    return web.json_response({"status": "ok", **stats})


async def handle_index(request):
    uptime = int(time.time() - stats["started_at"])
    html = f"""<!doctype html>
<html><head><title>Firebase Archiver Shard {stats['shard']}</title>
<style>body{{font-family:system-ui;background:#0f172a;color:#e2e8f0;padding:2rem}}
.card{{background:#1e293b;padding:1.5rem;border-radius:12px;max-width:520px}}</style></head>
<body><div class="card">
<h2>Firebase &rarr; Supabase Archiver (Shard {stats['shard']})</h2>
<p><b>DB Connected:</b> {stats['db_connected']}</p>
<p><b>Shard URLs:</b> {stats['shard_urls']}</p>
<p><b>Poll Cycles:</b> {stats['cycles']}</p>
<p><b>Messages Archived:</b> {stats['archived_count']}</p>
<p><b>Spam Dropped:</b> {stats['spam_dropped']}</p>
<p><b>Errors:</b> {stats['errors']}</p>
<p><b>Uptime:</b> {uptime}s</p>
</div></body></html>"""
    return web.Response(text=html, content_type="text/html")


async def start_workers(app):
    urls = await load_shard_urls()
    app["writer_task"] = asyncio.create_task(db_writer())
    connector = aiohttp.TCPConnector(limit=CONCURRENCY)
    app["http_session"] = aiohttp.ClientSession(connector=connector)
    app["poll_task"] = asyncio.create_task(poll_loop(app["http_session"], urls))
    print(f"Shard {SHARD_INDEX}/{TOTAL_SHARDS} started with {len(urls)} URLs (concurrency={CONCURRENCY}).", flush=True)


async def cleanup_workers(app):
    if "poll_task" in app:
        app["poll_task"].cancel()
    if "writer_task" in app:
        app["writer_task"].cancel()
    if "http_session" in app:
        await app["http_session"].close()


def main():
    app = web.Application()
    app.router.add_get("/", handle_index)
    app.router.add_get("/health", handle_health)
    app.on_startup.append(start_workers)
    app.on_cleanup.append(cleanup_workers)
    web.run_app(app, host="0.0.0.0", port=PORT)


if __name__ == "__main__":
    main()
