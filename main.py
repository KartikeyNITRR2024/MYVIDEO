import os, re, hmac, hashlib, asyncio, socket, shutil, time, logging
from collections import deque
from contextlib import asynccontextmanager
from urllib.parse import unquote
import asyncpg
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import StreamingResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.tl.types import InputPeerChannel
from telethon.utils import resolve_id

try:
    import psutil  # pip install psutil
except ImportError:
    psutil = None

# Show Telegram connection activity (connect, retries, DC migration) in the console
logging.basicConfig(format="%(asctime)s %(name)s %(levelname)s: %(message)s", level=logging.WARNING)
logging.getLogger("telethon").setLevel(logging.INFO)

API_ID = int(os.environ["API_ID"]); API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]; CHANNEL_ID = int(os.environ["CHANNEL_ID"])
DB_URL = os.environ["DB_URL"]; PIN = os.environ["PIN"]
TOKEN = hmac.new(PIN.encode(), b"tvstream", hashlib.sha256).hexdigest()
CHAN, _ = resolve_id(CHANNEL_ID)
CHUNK = 1024 * 1024   # Telegram max request size; offsets must be multiples of this
AHEAD = 4             # chunks fetched in parallel (raise to 6-8 if still buffering)
STATS_EVERY = 600     # seconds between resource log lines
WARM_EVERY = 40       # seconds between keep-alive pings to Telegram's download connection
MSG_TTL = 300         # seconds a looked-up Telegram message is reused
SYNC_EVERY = 300      # seconds between checks that listed videos still exist in Telegram
S, thumbs = {}, {}
rows, msgs = {}, {}   # caches: video row by id, (time, message) by id
active_streams = 0

# Used only if the OS resolver fails for the DB host (from nslookup of the Supabase pooler).
FALLBACK_IPS = ["54.179.210.0", "13.213.241.248", "3.1.167.181"]


def parse_db_url(url):
    """Parse postgresql://user:pass@host:port/db safely.
    Splits at the LAST '@' so a raw '@' inside the password still works."""
    rest = url.split("://", 1)[1]
    userinfo, hostpart = rest.rsplit("@", 1)
    user, _, password = userinfo.partition(":")
    hostport, _, path = hostpart.partition("/")
    db = path.split("?", 1)[0] or "postgres"
    host, _, port = hostport.partition(":")
    return dict(host=host, port=int(port or 5432), user=unquote(user),
                password=unquote(password), database=db)


def build_db_kwargs(url):
    kw = parse_db_url(url)
    try:
        socket.getaddrinfo(kw["host"], kw["port"])
    except socket.gaierror:
        print(f"DNS failed for {kw['host']}, falling back to {FALLBACK_IPS[0]}")
        kw["host"] = FALLBACK_IPS[0]
    local = kw["host"] in ("localhost", "127.0.0.1", "::1")
    kw["ssl"] = None if local else "require"
    return kw


DB_KW = build_db_kwargs(DB_URL)


def mb(n): return f"{n / 1024 / 1024:.1f}MB"
def gb(n): return f"{n / 1024 ** 3:.1f}GB"


async def monitor():
    """Print memory and disk usage every STATS_EVERY seconds."""
    if psutil is None:
        print("[stats] psutil not installed -> run: pip install psutil")
        return
    proc = psutil.Process()
    proc.cpu_percent(None)  # prime the CPU counter
    drive = os.path.abspath(os.getcwd())
    while True:
        try:
            await asyncio.sleep(STATS_EVERY)
            rss = proc.memory_info().rss
            vm = psutil.virtual_memory()
            du = shutil.disk_usage(drive)
            cache = sum(len(x) for x in thumbs.values())
            print(
                f"[stats] app RAM {mb(rss)} | CPU {proc.cpu_percent(None):.0f}% | "
                f"system RAM {mb(vm.used)}/{mb(vm.total)} ({vm.percent:.0f}%) | "
                f"disk {gb(du.used)}/{gb(du.total)} used, {gb(du.free)} free | "
                f"thumb cache {len(thumbs)} items ({mb(cache)}) | streams {active_streams}",
                flush=True,
            )
        except asyncio.CancelledError:
            return
        except Exception as e:
            print(f"[stats] error: {e}", flush=True)


async def warmer():
    """Keep Telegram's download connection alive so the first play doesn't pay the
    connection + auth setup cost (the 5-10s 'Buffering...' at the start of a video)."""
    while True:
        try:
            r = await S["pool"].fetchrow("select msg_id from videos order by msg_id desc limit 1")
            if r and "peer" in S:
                m = await get_msg(r["msg_id"])
                async for _ in S["client"].iter_download(m.media, offset=0, request_size=4096, limit=1):
                    break
        except asyncio.CancelledError:
            return
        except Exception as e:
            print(f"[warm] {type(e).__name__}: {e}", flush=True)
        await asyncio.sleep(WARM_EVERY)


async def purge(ids):
    """Remove videos from the DB and every cache."""
    ids = [int(i) for i in ids]
    if not ids: return
    await S["pool"].execute("delete from videos where msg_id=any($1::bigint[])", ids)
    for i in ids:
        rows.pop(i, None); msgs.pop(i, None); thumbs.pop(i, None)


async def sync_deleted():
    """Drop DB entries whose Telegram message was deleted (bots often miss delete events)."""
    if "peer" not in S: return 0
    ids = [r["msg_id"] for r in await S["pool"].fetch("select msg_id from videos")]
    gone = []
    for i in range(0, len(ids), 100):
        batch = ids[i:i + 100]
        res = await S["client"].get_messages(S["peer"], ids=batch)
        for mid, m in zip(batch, res):
            if m is None or not m.media: gone.append(mid)
    await purge(gone)
    return len(gone)


async def syncer():
    while True:
        try:
            n = await sync_deleted()
            if n: print(f"[sync] removed {n} video(s) deleted from Telegram", flush=True)
        except asyncio.CancelledError:
            return
        except Exception as e:
            print(f"[sync] {type(e).__name__}: {e}", flush=True)
        await asyncio.sleep(SYNC_EVERY)


@asynccontextmanager
async def lifespan(app):
    mon = asyncio.create_task(monitor())
    pool = S["pool"] = await asyncpg.create_pool(**DB_KW, min_size=1, max_size=4, statement_cache_size=0)
    await pool.execute("create table if not exists videos(msg_id bigint primary key, title text, duration int, size bigint, mime text)")
    await pool.execute("create table if not exists meta(k text primary key, v text)")
    getm = lambda k: pool.fetchval("select v from meta where k=$1", k)
    setm = lambda k, v: pool.execute("insert into meta values($1,$2) on conflict(k) do update set v=$2", k, v)
    client = S["client"] = TelegramClient(StringSession(await getm("session") or ""), API_ID, API_HASH)
    await client.start(bot_token=BOT_TOKEN)
    await setm("session", client.session.save())
    h = await getm("hash")
    if h: S["peer"] = InputPeerChannel(CHAN, int(h))

    @client.on(events.NewMessage())
    async def on_msg(ev):
        if ev.chat_id != CHANNEL_ID: return
        if "peer" not in S:
            p = await ev.get_input_chat(); S["peer"] = p; await setm("hash", str(p.access_hash))
        m = ev.message
        if not (m.file and (m.file.mime_type or "").startswith("video/")): return
        cap = (m.message or "").strip().split("\n")[0]
        title = cap or os.path.splitext(m.file.name or "")[0] or f"Video {m.id}"
        await pool.execute(
            "insert into videos values($1,$2,$3,$4,$5) on conflict(msg_id) do update set title=$2",
            m.id, title, int(m.file.duration or 0), m.file.size, m.file.mime_type)
        rows.pop(m.id, None)

    @client.on(events.MessageDeleted())
    async def on_del(ev):
        if ev.chat_id in (None, CHANNEL_ID):
            await pool.execute("delete from videos where msg_id=any($1::bigint[])", ev.deleted_ids)
            for i in ev.deleted_ids: rows.pop(i, None); msgs.pop(i, None)

    warm = asyncio.create_task(warmer())
    sync = asyncio.create_task(syncer())
    yield
    mon.cancel(); warm.cancel(); sync.cancel()
    await client.disconnect(); await pool.close()


app = FastAPI(lifespan=lifespan)


def auth(t):
    if not hmac.compare_digest(t or "", TOKEN): raise HTTPException(401)


class Login(BaseModel): pin: str


@app.get("/health")
async def health(): return {"ok": True}


@app.post("/api/login")
async def login(b: Login):
    if hmac.compare_digest(b.pin, PIN): return {"token": TOKEN}
    await asyncio.sleep(1.5); raise HTTPException(401)


@app.get("/api/videos")
async def videos(t: str = ""):
    auth(t)
    rs = await S["pool"].fetch("select msg_id,title,duration,size from videos order by msg_id desc")
    return [{"id": r["msg_id"], "title": r["title"], "duration": r["duration"]} for r in rs]


@app.delete("/api/videos/{mid}")
async def delete_video(mid: int, t: str = "", telegram: bool = False):
    """Remove a video from the app. With telegram=true also delete the channel message
    (the bot must be a channel admin with 'delete messages' permission)."""
    auth(t)
    tg_deleted = False
    if telegram and "peer" in S:
        try:
            await S["client"].delete_messages(S["peer"], [mid])
            tg_deleted = True
        except Exception as e:
            print(f"[delete] telegram delete failed: {type(e).__name__}: {e}", flush=True)
    await purge([mid])
    return {"ok": True, "telegram_deleted": tg_deleted}


async def get_msg(mid):
    """Look up a Telegram message, reusing a recent lookup to save a network round trip."""
    if "peer" not in S: raise HTTPException(503, "Post a video in the channel first")
    hit = msgs.get(mid)
    if hit and time.time() - hit[0] < MSG_TTL: return hit[1]
    m = await S["client"].get_messages(S["peer"], ids=mid)
    if not m or not m.media:
        await purge([mid])  # deleted in Telegram -> remove from the list too
        raise HTTPException(404)
    if len(msgs) > 200: msgs.clear()
    msgs[mid] = (time.time(), m)
    return m


@app.get("/thumb/{mid}")
async def thumb(mid: int, t: str = ""):
    auth(t)
    if mid not in thumbs:
        data = await S["client"].download_media(await get_msg(mid), file=bytes, thumb=-1)
        if not data: raise HTTPException(404)
        if len(thumbs) > 300: thumbs.clear()
        thumbs[mid] = bytes(data)
    return Response(thumbs[mid], media_type="image/jpeg", headers={"Cache-Control": "max-age=86400"})


async def fetch(media, off):
    """Download exactly one CHUNK starting at byte offset `off`."""
    async def one():
        async for c in S["client"].iter_download(media, offset=off, request_size=CHUNK, limit=1):
            return bytes(c)
        return b""
    t0 = time.time()
    try:
        data = await asyncio.wait_for(one(), 30)
    except asyncio.TimeoutError:
        print(f"[fetch] TIMEOUT after 30s at offset {off // CHUNK}MB (Telegram not responding)", flush=True)
        raise
    except asyncio.CancelledError:
        raise
    except Exception as e:
        print(f"[fetch] ERROR at offset {off // CHUNK}MB: {type(e).__name__}: {e}", flush=True)
        raise
    dt = time.time() - t0
    if dt > 3 or off == 0:
        print(f"[fetch] offset {off // CHUNK}MB: {len(data) / 1024:.0f}KB in {dt:.1f}s", flush=True)
    return data


@app.get("/stream/{mid}")
async def stream(mid: int, request: Request, t: str = ""):
    auth(t)
    row = rows.get(mid)
    if not row:
        row = await S["pool"].fetchrow("select size,mime from videos where msg_id=$1", mid)
        if not row: raise HTTPException(404)
        rows[mid] = row
    size, start, end, status = row["size"], 0, row["size"] - 1, 200
    rng = request.headers.get("range")
    if rng:
        m = re.match(r"bytes=(\d*)-(\d*)", rng)
        if not m: raise HTTPException(416)
        a, b = m.groups()
        if a: start = int(a); end = int(b) if b else end
        elif b: start = max(0, size - int(b))
        end = min(end, size - 1)
        if start > end: raise HTTPException(416)
        status = 206
    msg = await get_msg(mid)
    aligned = start - start % CHUNK

    async def gen():
        global active_streams
        active_streams += 1
        skip, left = start - aligned, end - start + 1
        nxt, pending = aligned, deque()
        try:
            while True:
                # keep AHEAD chunk downloads in flight so Telegram latency doesn't stall playback
                while len(pending) < AHEAD and nxt <= end:
                    pending.append(asyncio.create_task(fetch(msg.media, nxt)))
                    nxt += CHUNK
                if not pending: break
                c = await pending.popleft()
                if not c: break
                if skip: c = c[skip:]; skip = 0
                c = c[:left]; left -= len(c)
                if c: yield c
                if left <= 0: break
        except asyncio.CancelledError:
            return  # browser closed/seeked mid-stream; normal
        finally:
            active_streams -= 1
            for tsk in pending: tsk.cancel()

    h = {"Accept-Ranges": "bytes", "Content-Length": str(end - start + 1)}
    if status == 206: h["Content-Range"] = f"bytes {start}-{end}/{size}"
    return StreamingResponse(gen(), status_code=status, media_type=row["mime"] or "video/mp4", headers=h)


app.mount("/", StaticFiles(directory="static", html=True), name="static")