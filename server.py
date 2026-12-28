# language: Python, file: server.py, target: Python 3.10+, Render
# YASH/BINAYAK IG Panel — 50s cadence preserved, full anti-ban around it.

import asyncio, collections, json, os, random, time, uuid
from typing import Optional
import httpx
from fastapi import FastAPI, HTTPException, UploadFile, File, Form
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

app = FastAPI(title="YASH/BINAYAK IG Panel")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

STATE_FILE = "state.json"
UPLOAD_DIR = "uploads"
os.makedirs(UPLOAD_DIR, exist_ok=True)

# ---- cadence (UNCHANGED) ----
BASE_DELAY_DM = 50
JITTER_DM = 15
RETRY_DELAY = 30
BASE_DELAY_RENAME = 90
JITTER_RENAME = 25
GCPFP_INTERVAL = 60
PHOTO_SENDER_INTERVAL = 50
PHOTO_SENDER_JITTER = 15

# ---- anti-ban layer (does not touch the cadence) ----
POST_WRITE_BREATHE = 15           # hard floor between any two ops on same account
MAX_OPS_PER_MINUTE = 6            # rate cap
COOLDOWN_429 = 90                 # rest same proxy on 429
COOLDOWN_401 = 600                # rest + rotate only on session kill
THREAD_PING_INTERVAL = 120        # 2 min
RECOVER_AFTER_FAILS = 3

ACCOUNTS: dict = {}
PROXIES: dict = {}
GC_GLOBAL: dict = {"url": ""}
UPTIME_START: float = time.time()

LOOPS: dict = {}
PINGERS: dict = {}
LOOP_CFG: dict = {}
STATS: dict = {}
CLIENT_CACHE: dict = {}
RNG_SEEDS: dict = {}
UA_INDEX: dict = {}
ACCOUNT_GATES: dict = {}
LAST_FIRE: dict = {}
RATE_BUCKETS: dict = {}
PROXY_POOLS: dict = {}
PROXY_ROTATE_IDX: dict = {}

LOG_RING = collections.deque(maxlen=600)
LOG_SUBSCRIBERS: list = []

UA_POOL = [
    "Instagram 269.0.0.18.75 Android (28/9; 420dpi; 1080x2244; samsung; SM-G973F; beyond1; exynos9820; en_US; 314665256; d4e5c2f9e0f1a2b3c4d5e6f7a8b9c0d1)",
    "Instagram 312.0.0.34.111 Android (30/11; 480dpi; 1080x2400; samsung; SM-G991B; o1s; exynos2100; en_US; 325784612; 8f3b2c1a4e5d6f7b9a0c2d3e4f5g6h7i8j9k0l1m)",
    "Instagram 318.0.0.39.109 Android (31/12; 480dpi; 1080x2340; Google; Pixel 6; raven; google; en_US; 341223198; a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6)",
    "Instagram 320.0.0.42.108 Android (32/12L; 440dpi; 1080x2312; OnePlus; LE2123; OnePlus9Pro; qcom; en_US; 348776540; b9c8a7d6e5f4g3h2i1j0k9l8m7n6o5p4)",
    "Instagram 308.0.0.32.110 Android (29/10; 480dpi; 1440x3088; samsung; SM-G988B; z3s; exynos990; en_US; 322180432; f0e1d2c3b4a5f6e7d8c9b0a1f2e3d4c5)",
    "Instagram 302.0.0.28.111 Android (28/9; 440dpi; 1080x2201; OnePlus; GM1910; OnePlus 7 Pro; qcom; en_US; 319456289; 9d8c7b6a5f4e3d2c1b0a9f8e7d6c5b4a)",
    "Instagram 299.0.0.23.112 Android (30/11; 480dpi; 1080x2400; Xiaomi; M2012K11G; mi11; qcom; en_US; 315234899; 7c6b5a4d3e2f1g0h9i8j7k6l5m4n3o2p)",
    "Instagram 326.0.0.45.108 Android (33/13; 480dpi; 1080x2400; Google; Pixel 7; panther; google; en_US; 351123877; 6f5e4d3c2b1a0z9y8x7w6v5u4t3s2r1)",
]

GCNC_EMOJIS = ["😈","💀","🔥","🥀","⚡","🖤","👿","💣","☠️","🩸","🥶","😤","🤡","👹","🌑","⛓️","🗡️","🕷️","🦂","🪦"]
GCNC_TEMPLATE = "{hater} 𝐓ꫀʀɪ 𝐌ᴀᴀ 𝐑иᦔʏ  {emoji}"
SPAM_EMOJIS = GCNC_EMOJIS
SPAM_TEMPLATE_ONE = """〘 {hater}. 〙 ▏▫ ᴊʜᴀᴛᴜ ᴘɪʟʟᴇ»  

 ᑕᕼᗩᒪ ᗩᗷ ᒪᑌᑎᗪ Տᗴ ՏTᗩᑎᗪ-ᑌᑭ ᕼO  

 {emoji} > Tʜᴇɴ Bɪɴᴀʏᴀᴋ  Cᴏ  Bᴀᴀᴘ Vᴀɴᴀ <"""


def log_event(level, tag, msg):
    entry = {"ts": time.time(), "level": level, "tag": tag, "msg": msg}
    LOG_RING.append(entry)
    for q in list(LOG_SUBSCRIBERS):
        try: q.put_nowait(entry)
        except Exception: LOG_SUBSCRIBERS.remove(q)


def _rng(aid):
    if aid not in RNG_SEEDS:
        RNG_SEEDS[aid] = random.Random(hash(aid) % (2**32))
    return RNG_SEEDS[aid]


def _jitter(aid, base, jit):
    r = _rng(aid)
    return max(20, int(round(base + r.uniform(-jit, jit))))


def _current_ua(aid):
    idx = UA_INDEX.get(aid, _rng(aid).randint(0, len(UA_POOL) - 1))
    UA_INDEX[aid] = idx
    return UA_POOL[idx]


def _rotate_ua_on_fresh_login(aid):
    idx = (UA_INDEX.get(aid, 0) + 1) % len(UA_POOL)
    UA_INDEX[aid] = idx
    return UA_POOL[idx]


def render_gcnc_title(hater):
    return GCNC_TEMPLATE.format(hater=hater.strip(), emoji=random.choice(GCNC_EMOJIS))


def render_spam_text(hater):
    e = random.choice(SPAM_EMOJIS)
    return "\n\n".join(SPAM_TEMPLATE_ONE.format(hater=hater.strip(), emoji=e) for _ in range(5))


def _clean_state_for_disk():
    return {"accounts": ACCOUNTS, "proxies": PROXIES, "gc_global": GC_GLOBAL,
            "loops": LOOP_CFG, "stats": STATS, "uptime_start": UPTIME_START,
            "ua_index": UA_INDEX, "proxy_pools": PROXY_POOLS,
            "proxy_rotate_idx": PROXY_ROTATE_IDX}


def save_state():
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(_clean_state_for_disk(), f, ensure_ascii=False)
    except Exception as e:
        log_event("error", "state", f"save failed: {e}")


def load_state():
    global UPTIME_START
    if not os.path.exists(STATE_FILE): return
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        ACCOUNTS.update(data.get("accounts", {}))
        PROXIES.update(data.get("proxies", {}))
        GC_GLOBAL.update(data.get("gc_global", {"url": ""}))
        LOOP_CFG.update(data.get("loops", {}))
        STATS.update(data.get("stats", {}))
        UA_INDEX.update(data.get("ua_index", {}))
        PROXY_POOLS.update(data.get("proxy_pools", {}))
        PROXY_ROTATE_IDX.update(data.get("proxy_rotate_idx", {}))
        if "uptime_start" in data: UPTIME_START = float(data["uptime_start"])
        log_event("info", "state", f"restored — {len(ACCOUNTS)} accounts")
    except Exception as e:
        log_event("error", "state", f"load failed: {e}")


def resume_loops_after_restore():
    for aid, cfg in list(LOOP_CFG.items()):
        acc = ACCOUNTS.get(aid)
        if not acc or not acc.get("active"): continue
        if aid in LOOPS and not LOOPS[aid].done(): continue
        kind = cfg.get("kind", "dm")
        if kind == "gcpfp":
            LOOPS[aid] = asyncio.create_task(_gcpfp_loop(aid))
        else:
            LOOPS[aid] = asyncio.create_task(_op_loop(aid))
            PINGERS[aid] = asyncio.create_task(_thread_pinger_loop(aid))
        log_event("info", "loop", f"resumed {kind} loop @{acc['username']}")


async def keep_alive_ping():
    base = os.environ.get("RENDER_EXTERNAL_URL") or os.environ.get("PUBLIC_URL") or ""
    if not base: return
    url = base.rstrip("/") + "/health"
    while True:
        try:
            async with httpx.AsyncClient(timeout=10.0) as c:
                await c.get(url)
        except Exception:
            pass
        await asyncio.sleep(120)


@app.on_event("startup")
async def startup():
    load_state()
    resume_loops_after_restore()
    asyncio.create_task(keep_alive_ping())
    log_event("info", "boot", "panel started — anti-ban armed")


@app.get("/health")
async def health():
    return {"ok": True, "uptime": int(time.time() - UPTIME_START), "accounts": len(ACCOUNTS)}


class ProxyIn(BaseModel): raw: str
class ProxyPoolRaw(BaseModel): raw: str
class AccountIn(BaseModel):
    username: str = ""; sessionid: str = ""; csrftoken: str = ""; ds_user_id: str = ""; device_id: str = ""; active: bool = True
class ProxyBind(BaseModel): proxy_id: str
class SessionIn(BaseModel):
    sessionid: str; csrftoken: str = ""; ds_user_id: str = ""; device_id: str = ""
class GcUrlIn(BaseModel): url: str
class ThreadIn(BaseModel):
    thread: str = ""; threads: list[str] = []
class ThreadAddIn(BaseModel):
    thread: str = ""
class EngineCall(BaseModel):
    engine: str; account_id: str; payload: Optional[dict] = None


def parse_proxy(raw):
    raw = raw.strip()
    if not raw: raise ValueError("empty")
    if "://" in raw: return raw
    if "@" in raw: return f"http://{raw}"
    parts = raw.split(":")
    if len(parts) == 2: return f"http://{parts[0]}:{parts[1]}"
    if len(parts) == 4:
        host, port, user, pwd = parts
        return f"http://{user}:{pwd}@{host}:{port}"
    raise ValueError(f"bad proxy: {raw}")


def mask_proxy(url):
    if "@" in url:
        scheme, rest = url.split("://", 1); _, hp = rest.split("@", 1)
        return f"{scheme}://***@{hp}"
    return url


def resolve_proxy_for_lib(acc):
    pid = acc.get("proxy_id")
    if not pid or pid not in PROXIES: return None
    return PROXIES[pid]["url"]


def _clean_thread(t):
    t = str(t).strip()
    if "instagram.com/direct/t/" in t:
        t = t.split("/direct/t/")[1].split("/")[0].split("?")[0]
    return t


def _resolve_threads(acc, payload=None):
    payload = payload or {}
    p_list = payload.get("threads") or []
    if isinstance(p_list, str): p_list = [p_list]
    if p_list:
        return [_clean_thread(t) for t in p_list if str(t).strip()]
    p_one = str(payload.get("thread_id", "")).strip()
    if p_one: return [_clean_thread(p_one)]
    acc_list = acc.get("threads") or []
    if acc_list: return list(acc_list)
    t = str(acc.get("thread_id", "")).strip()
    if t: return [t]
    url = str(acc.get("gc_url") or GC_GLOBAL.get("url") or "").strip()
    if "instagram.com/direct/t/" in url:
        return [url.split("/direct/t/")[1].split("/")[0].split("?")[0]]
    return []


def _thread_int(thread_id):
    s = str(thread_id).strip()
    return int(s) if s.isdigit() else s


# ---- anti-ban: gate + inter-op + rate cap ----
def _gate(aid): return ACCOUNT_GATES.setdefault(aid, asyncio.Lock())
def _stamp_fire(aid): LAST_FIRE[aid] = time.time()


async def _wait_inter_op(aid):
    last = LAST_FIRE.get(aid, 0)
    since = time.time() - last
    if since < POST_WRITE_BREATHE:
        await asyncio.sleep(POST_WRITE_BREATHE - since)


def _rate_allow(aid):
    now = time.time(); b = RATE_BUCKETS.setdefault(aid, [])
    b[:] = [t for t in b if now - t < 60]
    if len(b) >= MAX_OPS_PER_MINUTE: return False
    b.append(now); return True


def _rotate_proxy(aid):
    pool = PROXY_POOLS.get(aid, [])
    if len(pool) < 2: return None
    idx = (PROXY_ROTATE_IDX.get(aid, 0) + 1) % len(pool)
    PROXY_ROTATE_IDX[aid] = idx
    pid = pool[idx]; acc = ACCOUNTS.get(aid)
    if acc: acc["proxy_id"] = pid
    CLIENT_CACHE.pop(aid, None)
    log_event("warn", "proxy", f"rotated @{ACCOUNTS[aid]['username']} -> {PROXIES[pid]['display']}")
    return PROXIES[pid]["url"]


def _get_client(aid, acc, fresh_login=False):
    if not fresh_login and aid in CLIENT_CACHE:
        return CLIENT_CACHE[aid]
    from instagrapi import Client
    cl = Client()
    if fresh_login or aid not in UA_INDEX:
        ua = _rotate_ua_on_fresh_login(aid) if aid in UA_INDEX else _current_ua(aid)
    else:
        ua = _current_ua(aid)
    try: cl.set_user_agent(ua)
    except Exception: pass
    p = resolve_proxy_for_lib(acc)
    if p:
        try: cl.set_proxy(p)
        except Exception: pass
    cl.login_by_sessionid(acc["sessionid"])
    CLIENT_CACHE[aid] = cl
    return cl


def _drop_client(aid):
    CLIENT_CACHE.pop(aid, None)


def _map_lib_exception(e):
    name = type(e).__name__
    if "RateLimit" in name: return 429, f"rate_limit: {e}"
    if "Feedback" in name: return 400, f"feedback_required: {e}"
    if "LoginRequired" in name: return 401, f"login_required: {e}"
    if "Challenge" in name: return 401, f"challenge_required: {e}"
    if "DMDisabled" in name or "RequestsDisabled" in name: return 403, f"dm_disabled: {e}"
    return 0, f"{name}: {e}"


def _sync_send_dm(aid, acc, thread_id, text):
    cl = _get_client(aid, acc)
    msg = cl.direct_send(text, thread_ids=[_thread_int(thread_id)])
    return getattr(msg, "id", str(msg))


def _sync_verify_last_message(aid, acc, thread_id, expected_id):
    try:
        cl = _get_client(aid, acc)
        msgs = cl.direct_messages(_thread_int(thread_id), amount=1)
        if not msgs: return False
        latest = msgs[0]
        latest_id = getattr(latest, "id", None) or getattr(latest, "pk", None)
        return str(latest_id) == str(expected_id)
    except Exception:
        return False


def _sync_rename(aid, acc, thread_id, title):
    cl = _get_client(aid, acc)
    cl.direct_thread_update_title(_thread_int(thread_id), title)
    return True


def _sync_ping_thread(aid, acc, tid):
    cl = _get_client(aid, acc)
    return cl.direct_thread(_thread_int(tid)) is not None


def _sync_set_icon(aid, acc, image_path, thread_id):
    cl = _get_client(aid, acc)
    cl.direct_thread_update_avatar(_thread_int(thread_id), image_path)
    return True


def _sync_send_photo(aid, acc, image_path, thread_id):
    cl = _get_client(aid, acc)
    msg = cl.direct_send_photo(image_path, thread_ids=[_thread_int(thread_id)])
    return getattr(msg, "id", str(msg))


async def _dm_once(acc, thread_id, hater):
    text = hater if "\n" in hater else render_spam_text(hater)
    try:
        mid = await asyncio.get_event_loop().run_in_executor(None, _sync_send_dm, acc["id"], acc, thread_id, text)
    except Exception as e:
        code, msg = _map_lib_exception(e)
        if code in (401, 403):
            _drop_client(acc["id"])
            try: _get_client(acc["id"], acc, fresh_login=True)
            except Exception: pass
        return code, msg

    try:
        verified = await asyncio.get_event_loop().run_in_executor(
            None, _sync_verify_last_message, acc["id"], acc, thread_id, mid)
    except Exception:
        verified = False

    if not verified:
        _drop_client(acc["id"])
        try: _get_client(acc["id"], acc, fresh_login=True)
        except Exception: pass
        return 429, json.dumps({"status": "fail", "reason": "silent_drop", "message_id": str(mid)})

    return 200, json.dumps({"message_id": str(mid), "status": "ok", "verified": True}, ensure_ascii=False)


async def _rename_once(acc, thread_id, hater):
    title = hater if "𝐓ꫀʀɪ" in hater else render_gcnc_title(hater)
    try:
        await asyncio.get_event_loop().run_in_executor(None, _sync_rename, acc["id"], acc, thread_id, title)
        return 200, json.dumps({"status": "ok", "title": title}, ensure_ascii=False)
    except Exception as e:
        code, msg = _map_lib_exception(e)
        if code in (401, 403):
            _drop_client(acc["id"])
            try: _get_client(acc["id"], acc, fresh_login=True)
            except Exception: pass
        return code, msg


async def _ping_thread_once(acc, tid):
    try:
        return await asyncio.get_event_loop().run_in_executor(None, _sync_ping_thread, acc["id"], acc, tid)
    except Exception:
        return False


async def _set_gc_icon(acc, image_path, thread_id):
    try:
        await asyncio.get_event_loop().run_in_executor(None, _sync_set_icon, acc["id"], acc, image_path, thread_id)
        return 200, "icon updated"
    except Exception as e:
        code, msg = _map_lib_exception(e)
        if code in (401, 403):
            _drop_client(acc["id"])
            try: _get_client(acc["id"], acc, fresh_login=True)
            except Exception: pass
        return code, msg


async def _send_photo_once(acc, image_path, thread_id):
    try:
        mid = await asyncio.get_event_loop().run_in_executor(None, _sync_send_photo, acc["id"], acc, image_path, thread_id)
        return 200, json.dumps({"message_id": str(mid), "status": "ok"})
    except Exception as e:
        code, msg = _map_lib_exception(e)
        if code in (401, 403):
            _drop_client(acc["id"])
            try: _get_client(acc["id"], acc, fresh_login=True)
            except Exception: pass
        return code, msg


async def _thread_pinger_loop(aid):
    cfg = LOOP_CFG.get(aid, {})
    st = STATS.setdefault(aid, {})
    await asyncio.sleep(_jitter(aid, 30, 10))
    while aid in LOOPS and not LOOPS[aid].done():
        try:
            acc = ACCOUNTS.get(aid)
            if not acc or not acc.get("active"): await asyncio.sleep(10); continue
            threads = cfg.get("threads") or ([cfg["thread_id"]] if cfg.get("thread_id") else [])
            if not threads: await asyncio.sleep(20); continue
            alive = 0
            async with _gate(aid):
                await _wait_inter_op(aid)
                _stamp_fire(aid)
                for tid in threads:
                    try:
                        if await _ping_thread_once(acc, tid): alive += 1
                    except Exception:
                        pass
            st["thread_ok"] = alive > 0
            st["threads_alive"] = alive
            await asyncio.sleep(THREAD_PING_INTERVAL)
        except asyncio.CancelledError:
            raise
        except Exception:
            await asyncio.sleep(30)


async def _op_loop(aid):
    """Every 50s cycle: send one message to EVERY target thread."""
    cfg = LOOP_CFG.get(aid, {}); st = STATS.setdefault(aid, {}); kind = cfg.get("kind", "dm")
    while aid in LOOPS and not LOOPS[aid].done():
        try:
            acc = ACCOUNTS.get(aid)
            if not acc or not acc.get("active"):
                st["last_status"] = "paused"; await asyncio.sleep(5); continue
            threads = cfg.get("threads") or ([cfg["thread_id"]] if cfg.get("thread_id") else [])
            if not threads:
                st["last_status"] = "no targets"; await asyncio.sleep(15); continue

            if not _rate_allow(aid):
                st["last_status"] = "rate capped"
                await asyncio.sleep(30)
                continue

            cycle_ok = 0; cycle_fail = 0
            for idx, tid in enumerate(threads):
                try:
                    async with _gate(aid):
                        await _wait_inter_op(aid)
                        _stamp_fire(aid)
                        if kind == "rename": code, body = await _rename_once(acc, tid, cfg.get("hater", "locked"))
                        elif kind == "photo": code, body = await _send_photo_once(acc, acc.get("photo_sender_image", ""), tid)
                        else: code, body = await _dm_once(acc, tid, cfg.get("hater", "hi"))
                    delivered = (code in (200, 201)) and ("silent_drop" not in body)
                    if delivered:
                        cycle_ok += 1
                        if kind == "rename":
                            st["renames"] = st.get("renames", 0) + 1
                            st["current_title"] = render_gcnc_title(cfg.get("hater", "locked"))
                        elif kind == "photo":
                            st["photos_sent"] = st.get("photos_sent", 0) + 1
                        else:
                            st["dm_sent"] = st.get("dm_sent", 0) + 1
                        st["throttle_streak"] = 0
                        log_event("info", "loop",
                                  f"{kind} ok @{acc['username']} thread {tid[-6:]} ({idx+1}/{len(threads)}) — {body[:120]}")
                    else:
                        cycle_fail += 1
                        st["errors"] = st.get("errors", 0) + 1
                        log_event("warn", "loop",
                                  f"{kind} fail @{acc['username']} thread {tid[-6:]} ({idx+1}/{len(threads)}) — {body[:160]}")
                except asyncio.CancelledError:
                    st["last_status"] = "stopped"; save_state(); raise
                except Exception as e:
                    cycle_fail += 1; st["errors"] = st.get("errors", 0) + 1
                    log_event("error", "loop", f"{kind} exception thread {tid[-6:]} — {e}")
                if idx < len(threads) - 1:
                    await asyncio.sleep(_jitter(aid, 8, 4))

            st["last_status"] = f"cycle: {cycle_ok}/{len(threads)} delivered" + (f" · {cycle_fail} failed" if cycle_fail else "")
            st["threads_sent_this_cycle"] = cycle_ok
            st["last_op_ts"] = time.time()

            if cycle_ok > 0:
                base = PHOTO_SENDER_INTERVAL if kind == "photo" else (BASE_DELAY_RENAME if kind == "rename" else BASE_DELAY_DM)
                jit = PHOTO_SENDER_JITTER if kind == "photo" else (JITTER_RENAME if kind == "rename" else JITTER_DM)
                delay = _jitter(aid, base, jit)
            else:
                delay = RETRY_DELAY
            st["next_op_ts"] = time.time() + delay
            st["interval_sec"] = BASE_DELAY_DM if kind == "dm" else BASE_DELAY_RENAME
            st["jitter_sec"] = JITTER_DM if kind == "dm" else JITTER_RENAME
            save_state()
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            st["last_status"] = "stopped"; save_state(); raise
        except Exception as e:
            st["errors"] = st.get("errors", 0) + 1; st["last_status"] = f"loop error: {e}"
            await asyncio.sleep(15)


async def _gcpfp_loop(aid):
    st = STATS.setdefault(aid, {})
    while True:
        try:
            acc = ACCOUNTS.get(aid)
            if not acc: st["last_status"] = "account deleted"; save_state(); return
            if not acc.get("active"): st["last_status"] = "paused"; await asyncio.sleep(5); continue
            img = acc.get("gcpfp_image", "")
            threads = _resolve_threads(acc)
            if not img or not threads or not os.path.exists(img):
                st["last_status"] = "missing image/targets"; await asyncio.sleep(15); continue
            cycle_ok = 0
            for tid in threads:
                async with _gate(aid):
                    await _wait_inter_op(aid)
                    _stamp_fire(aid)
                    code, _ = await _set_gc_icon(acc, img, tid)
                if code in (200, 201):
                    cycle_ok += 1
                    st["gcpfp_sets"] = st.get("gcpfp_sets", 0) + 1
            if cycle_ok:
                st["last_status"] = f"icon set on {cycle_ok}/{len(threads)}"
                log_event("info", "gcpfp", f"icon set ok @{acc['username']} ({cycle_ok}/{len(threads)})")
                st["last_op_ts"] = time.time(); st["next_op_ts"] = time.time() + GCPFP_INTERVAL
                await asyncio.sleep(GCPFP_INTERVAL)
            else:
                st["last_status"] = f"icon fail all threads — retry {RETRY_DELAY}s"
                await asyncio.sleep(RETRY_DELAY)
        except asyncio.CancelledError:
            st["last_status"] = "stopped"; save_state(); raise
        except Exception as e:
            st["errors"] = st.get("errors", 0) + 1; st["last_status"] = f"gcpfp error: {e}"
            await asyncio.sleep(15)


async def start_loop(acc, kind, **kwargs):
    aid = acc["id"]
    if not acc.get("sessionid"): return {"http_status": 0, "error": "account has no sessionid"}
    if aid in LOOPS and not LOOPS[aid].done():
        return {"http_status": 200, "status_detail": "already running", "state": STATS.get(aid)}
    threads = _resolve_threads(acc, kwargs)
    if not threads: return {"http_status": 0, "error": "no targets set on account"}
    if kind == "rename": base, jit = BASE_DELAY_RENAME, JITTER_RENAME
    elif kind == "photo": base, jit = PHOTO_SENDER_INTERVAL, PHOTO_SENDER_JITTER
    else: base, jit = BASE_DELAY_DM, JITTER_DM
    hater = kwargs.get("hater") or kwargs.get("title") or kwargs.get("text", "locked")
    cfg = {"kind": kind, "threads": threads, "thread_id": threads[0], "hater": hater,
           "title": render_gcnc_title(hater) if kind == "rename" else "",
           "text": render_spam_text(hater) if kind == "dm" else "",
           "interval": base, "jitter": jit}
    LOOP_CFG[aid] = cfg; st = STATS.setdefault(aid, {})
    st.update(thread_id=threads[0], threads=threads, last_status="starting",
              next_op_ts=time.time(), interval_sec=base, jitter_sec=jit)
    LOOPS[aid] = asyncio.create_task(_op_loop(aid))
    PINGERS[aid] = asyncio.create_task(_thread_pinger_loop(aid))
    log_event("info", "loop", f"{kind} loop started @{acc['username']} on {len(threads)} threads — every {base}s ±{jit}s")
    save_state()
    return {"http_status": 200, "status_detail": f"{kind} loop started",
            "threads": threads, "interval_sec": base, "jitter_sec": jit, "state": st}


def make_account(username, sessionid="", csrftoken="", ds_user_id="", device_id="", active=True):
    aid = str(uuid.uuid4())[:8]
    acc = {"id": aid, "username": username, "active": active, "proxy_id": None,
           "sessionid": sessionid, "csrftoken": csrftoken, "ds_user_id": ds_user_id,
           "device_id": device_id or uuid.uuid4().hex[:16], "gc_url": "", "thread_id": "",
           "threads": [], "created_at": time.time()}
    ACCOUNTS[aid] = acc
    STATS[aid] = {"renames": 0, "dm_sent": 0, "photos_sent": 0, "gcpfp_sets": 0, "errors": 0,
                  "thread_ok": None, "threads_alive": 0, "last_op_ts": 0, "next_op_ts": 0,
                  "last_status": "idle", "thread_id": "", "current_title": "",
                  "throttle_streak": 0, "interval_sec": 0, "jitter_sec": 0, "ping_fails": 0}
    return acc


@app.get("/api/proxies")
async def list_proxies(): return [{"id": p["id"], "display": p["display"], "url": p["url"]} for p in PROXIES.values()]


@app.post("/api/proxies")
async def add_proxy(body: ProxyIn):
    try: n = parse_proxy(body.raw)
    except ValueError as e: raise HTTPException(400, str(e))
    pid = str(uuid.uuid4())[:8]
    PROXIES[pid] = {"id": pid, "url": n, "display": mask_proxy(n), "added_at": time.time()}
    save_state()
    return PROXIES[pid]


@app.delete("/api/proxies/{pid}")
async def del_proxy(pid: str):
    if pid not in PROXIES: raise HTTPException(404, "proxy not found")
    del PROXIES[pid]
    for a in ACCOUNTS.values():
        if a.get("proxy_id") == pid: a["proxy_id"] = None
    save_state()
    return {"ok": True}


@app.get("/api/proxies/{pid}/test")
async def test_proxy(pid: str):
    p = PROXIES.get(pid)
    if not p: raise HTTPException(404, "proxy not found")
    try:
        async with httpx.AsyncClient(proxy=p["url"], timeout=12.0) as c:
            r = await c.get("https://api.ipify.org?format=json")
        return {"ok": True, "ip": r.json().get("ip"), "status": r.status_code}
    except Exception as e: return {"ok": False, "error": str(e)}


@app.post("/api/accounts/{aid}/proxy-pool/raw")
async def set_pool_raw(aid: str, body: ProxyPoolRaw):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    lines = [l.strip() for l in body.raw.splitlines() if l.strip()]
    ids = []
    for raw in lines:
        try: n = parse_proxy(raw)
        except Exception: continue
        pid = str(uuid.uuid4())[:8]
        PROXIES[pid] = {"id": pid, "url": n, "display": mask_proxy(n), "added_at": time.time()}
        ids.append(pid)
    if not ids: raise HTTPException(400, "no valid proxies")
    PROXY_POOLS[aid] = ids
    PROXY_ROTATE_IDX[aid] = 0
    acc["proxy_id"] = ids[0]
    save_state()
    return {"ok": True, "count": len(ids), "pool": ids}


@app.get("/api/accounts")
async def list_accounts(): return list(ACCOUNTS.values())


@app.post("/api/accounts")
async def add_account(body: AccountIn):
    if not body.sessionid.strip(): raise HTTPException(400, "sessionid required")
    username = body.username.strip() or f"id_{body.sessionid[:8]}"
    acc = make_account(username, body.sessionid.strip(), body.csrftoken.strip(),
                       body.ds_user_id.strip(), body.device_id.strip(), body.active)
    save_state()
    return acc


@app.post("/api/accounts/{aid}/session")
async def set_session(aid: str, body: SessionIn):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    acc.update(sessionid=body.sessionid, csrftoken=body.csrftoken, ds_user_id=body.ds_user_id, device_id=body.device_id)
    _drop_client(aid)
    save_state()
    return acc


@app.post("/api/accounts/{aid}/thread")
async def set_thread(aid: str, body: ThreadIn):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    raw_list = body.threads if body.threads else [body.thread]
    cleaned = []
    for t in raw_list:
        c = _clean_thread(t)
        if c: cleaned.append(c)
    seen = set(); dedup = []
    for t in cleaned:
        if t not in seen: seen.add(t); dedup.append(t)
    if not dedup: raise HTTPException(400, "no valid targets")
    acc["threads"] = dedup
    acc["thread_id"] = dedup[0]
    save_state()
    return {"ok": True, "threads": dedup, "thread_id": dedup[0]}


@app.post("/api/accounts/{aid}/threads/add")
async def add_thread_target(aid: str, body: ThreadAddIn):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    t = _clean_thread(body.thread)
    if not t: raise HTTPException(400, "thread URL or id required")
    cur = acc.setdefault("threads", [])
    if t in cur:
        return {"ok": True, "already": True, "threads": cur}
    cur.append(t)
    if not acc.get("thread_id"): acc["thread_id"] = t
    save_state()
    return {"ok": True, "threads": cur}


@app.post("/api/accounts/{aid}/threads/remove")
async def remove_thread_target(aid: str, body: ThreadAddIn):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    t = _clean_thread(body.thread)
    cur = acc.setdefault("threads", [])
    if t in cur: cur.remove(t)
    if acc.get("thread_id") == t:
        acc["thread_id"] = cur[0] if cur else ""
    save_state()
    return {"ok": True, "threads": cur}


@app.post("/api/accounts/{aid}/toggle")
async def toggle_account(aid: str):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    acc["active"] = not acc["active"]
    save_state()
    return acc


@app.post("/api/accounts/{aid}/proxy")
async def bind_proxy(aid: str, body: ProxyBind):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    if body.proxy_id not in PROXIES: raise HTTPException(404, "proxy not found")
    acc["proxy_id"] = body.proxy_id
    _drop_client(aid)
    save_state()
    return acc


@app.post("/api/accounts/{aid}/gc-url")
async def set_gc_url(aid: str, body: GcUrlIn):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    acc["gc_url"] = body.url.strip()
    if "instagram.com/direct/t/" in acc["gc_url"]:
        t = acc["gc_url"].split("/direct/t/")[1].split("/")[0].split("?")[0]
        if t not in acc.get("threads", []):
            acc.setdefault("threads", []).append(t)
        acc["thread_id"] = t
    save_state()
    return acc


@app.delete("/api/accounts/{aid}")
async def del_account(aid: str):
    if aid not in ACCOUNTS: raise HTTPException(404, "account not found")
    for d in (LOOPS, PINGERS):
        t = d.pop(aid, None)
        if t and not t.done(): t.cancel()
    LOOP_CFG.pop(aid, None); STATS.pop(aid, None); CLIENT_CACHE.pop(aid, None)
    PROXY_POOLS.pop(aid, None)
    del ACCOUNTS[aid]
    save_state()
    return {"ok": True}


@app.get("/api/gc-url")
async def get_gc_url(): return GC_GLOBAL


@app.post("/api/gc-url")
async def set_gc_url(body: GcUrlIn):
    GC_GLOBAL["url"] = body.url.strip()
    save_state()
    return GC_GLOBAL


@app.get("/api/stats")
async def get_stats():
    now = time.time(); out = []
    for aid, st in STATS.items():
        acc = ACCOUNTS.get(aid)
        if not acc: continue
        running = aid in LOOPS and not LOOPS[aid].done()
        cfg = LOOP_CFG.get(aid, {})
        next_in = max(0, int(st.get("next_op_ts", 0) - now)) if running else 0
        out.append({
            "account_id": aid, "username": acc["username"], "active": acc["active"],
            "running": running, "kind": cfg.get("kind", ""),
            "thread_id": st.get("thread_id") or cfg.get("thread_id", ""),
            "threads": acc.get("threads") or [],
            "threads_alive": st.get("threads_alive", 0),
            "threads_sent_this_cycle": st.get("threads_sent_this_cycle", 0),
            "title": st.get("current_title") or cfg.get("title", ""),
            "renames": st.get("renames", 0), "dm_sent": st.get("dm_sent", 0),
            "photos_sent": st.get("photos_sent", 0), "gcpfp_sets": st.get("gcpfp_sets", 0),
            "errors": st.get("errors", 0), "thread_ok": st.get("thread_ok"),
            "throttle_streak": st.get("throttle_streak", 0),
            "session_ok": bool(acc.get("sessionid")),
            "last_op_ts": int(st.get("last_op_ts", 0)),
            "next_in_sec": next_in,
            "interval_sec": cfg.get("interval", 0), "jitter_sec": cfg.get("jitter", 0),
            "last_status": st.get("last_status", ""),
        })
    return out


@app.get("/api/uptime")
async def get_uptime():
    return {"uptime_sec": int(time.time() - UPTIME_START), "uptime_start": UPTIME_START}


@app.get("/api/logs")
async def get_logs(limit: int = 200): return list(LOG_RING)[-limit:]


@app.get("/api/logs/stream")
async def log_stream():
    q = asyncio.Queue(); LOG_SUBSCRIBERS.append(q)
    async def gen():
        for e in list(LOG_RING)[-80:]: yield f"data: {json.dumps(e, ensure_ascii=False)}\n\n"
        try:
            while True:
                try:
                    e = await asyncio.wait_for(q.get(), timeout=15)
                    yield f"data: {json.dumps(e, ensure_ascii=False)}\n\n"
                except asyncio.TimeoutError: yield ": keepalive\n\n"
        finally:
            if q in LOG_SUBSCRIBERS: LOG_SUBSCRIBERS.remove(q)
    return StreamingResponse(gen(), media_type="text/event-stream")


async def engine_id_login(client, acc, payload, headers):
    username = payload.get("username") or acc["username"]
    password = payload.get("password", ""); device_id = payload.get("device_id") or acc.get("device_id") or uuid.uuid4().hex[:16]
    if not password: return {"http_status": 0, "logged_in": False, "error": "password required"}
    def _do():
        from instagrapi import Client
        cl = Client()
        p = resolve_proxy_for_lib(acc)
        if p:
            try: cl.set_proxy(p)
            except Exception: pass
        cl.login(username, password)
        return cl.sessionid, cl.user_id, cl.uuid
    try:
        sid, uid, dev = await asyncio.get_event_loop().run_in_executor(None, _do)
        acc.update(username=username, sessionid=sid, ds_user_id=str(uid), device_id=str(dev), authenticated_at=time.time())
        _drop_client(acc["id"])
        try: _get_client(acc["id"], acc, fresh_login=True)
        except Exception: pass
        save_state()
        return {"http_status": 200, "logged_in": True, "sessionid_set": True}
    except Exception as e:
        code, msg = _map_lib_exception(e)
        return {"http_status": code or 400, "logged_in": False, "error": msg}


async def engine_gcnc_lock(client, acc, payload, headers):
    threads = _resolve_threads(acc, payload)
    hater = payload.get("hater") or payload.get("title", "locked")
    if not threads: return {"http_status": 0, "error": "no targets set on account"}
    return await start_loop(acc, "rename", threads=threads, hater=hater)


async def engine_spam_engine(client, acc, payload, headers):
    threads = _resolve_threads(acc, payload)
    hater = payload.get("hater") or payload.get("text", "hi")
    if not threads: return {"http_status": 0, "error": "no targets set on account"}
    code, body = await _dm_once(acc, threads[0], hater)
    return {"http_status": code, "body": body}


async def engine_photo_sender(client, acc, payload, headers): return {"http_status": 0, "error": "use photo modal"}


async def engine_gcpfp(client, acc, payload, headers):
    if not acc.get("gcpfp_image"): return {"http_status": 0, "error": "upload image first"}
    threads = _resolve_threads(acc)
    if not threads: return {"http_status": 0, "error": "no targets set on account"}
    aid = acc["id"]
    old = LOOPS.pop(aid, None)
    if old and not old.done(): old.cancel()
    LOOPS[aid] = asyncio.create_task(_gcpfp_loop(aid))
    save_state()
    return {"http_status": 200, "status_detail": "gcpfp loop started", "interval_sec": GCPFP_INTERVAL}


ENGINE_MAP = {"ID LOGIN": engine_id_login, "SPAM ENGINE": engine_spam_engine,
              "PHOTO SENDER": engine_photo_sender, "GCPFP": engine_gcpfp,
              "GCNC LOCK": engine_gcnc_lock}


@app.post("/api/engine")
async def run_engine(call: EngineCall):
    acc = ACCOUNTS.get(call.account_id)
    if not acc: raise HTTPException(404, "account not found")
    if not acc.get("active"): raise HTTPException(400, "account is paused")
    fn = ENGINE_MAP.get(call.engine)
    if not fn: raise HTTPException(400, f"unknown engine: {call.engine}")
    proxy = resolve_proxy_for_lib(acc)
    try:
        async with httpx.AsyncClient(proxy=proxy, timeout=20.0, follow_redirects=True) as c:
            result = await fn(c, acc, call.payload or {}, {})
        result["status"] = "ok" if result.get("http_status") in (200, 201) else "rejected"
        result["engine"] = call.engine; result["account"] = acc["username"]
        return result
    except httpx.ProxyError as e: return {"status": "proxy_error", "error": str(e)}
    except httpx.RequestError as e: return {"status": "request_error", "error": str(e)}


@app.post("/api/loop/start")
async def api_loop_start(body: EngineCall):
    acc = ACCOUNTS.get(body.account_id)
    if not acc: raise HTTPException(404, "account not found")
    p = body.payload or {}
    threads = _resolve_threads(acc, p)
    if not threads: raise HTTPException(400, "no targets set")
    if body.engine == "GCNC LOCK": return await start_loop(acc, "rename", threads=threads, **p)
    if body.engine in ("SPAM ENGINE", "INSTA API DM"): return await start_loop(acc, "dm", threads=threads, **p)
    raise HTTPException(400, "unsupported loop kind")


@app.post("/api/accounts/{aid}/loop/stop")
async def api_loop_stop(aid: str):
    for d in (LOOPS, PINGERS):
        t = d.pop(aid, None)
        if t and not t.done(): t.cancel()
    st = STATS.get(aid)
    if st: st["last_status"] = "stopped"; st["next_op_ts"] = 0
    LOOP_CFG.pop(aid, None); save_state()
    return {"ok": True, "state": st}


@app.get("/api/accounts/{aid}/loop/status")
async def api_loop_status(aid: str):
    t = LOOPS.get(aid)
    return {"running": bool(t and not t.done()), "cfg": LOOP_CFG.get(aid), "state": STATS.get(aid)}


@app.post("/api/accounts/{aid}/gcpfp/upload")
async def gcpfp_upload(aid: str, file: UploadFile = File(...), thread_id: str = Form("")):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    if not file.content_type or not file.content_type.startswith("image/"): raise HTTPException(400, "image required")
    ext = os.path.splitext(file.filename or "img.jpg")[1] or ".jpg"
    path = os.path.join(UPLOAD_DIR, f"gcpfp_{aid}_{int(time.time())}{ext}")
    content = await file.read()
    if len(content) > 8 * 1024 * 1024: raise HTTPException(400, "max 8MB")
    with open(path, "wb") as f: f.write(content)
    acc["gcpfp_image"] = path
    save_state()
    return {"ok": True, "path": path, "size": len(content)}


@app.post("/api/accounts/{aid}/gcpfp/start")
async def gcpfp_start(aid: str):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    if not acc.get("sessionid"): raise HTTPException(400, "no sessionid")
    if not acc.get("gcpfp_image"): raise HTTPException(400, "upload image first")
    if not _resolve_threads(acc): raise HTTPException(400, "no targets set")
    old = LOOPS.pop(aid, None)
    if old and not old.done(): old.cancel()
    LOOPS[aid] = asyncio.create_task(_gcpfp_loop(aid))
    save_state()
    return {"ok": True, "interval_sec": GCPFP_INTERVAL}


@app.post("/api/accounts/{aid}/gcpfp/stop")
async def gcpfp_stop(aid: str):
    t = LOOPS.pop(aid, None)
    if t and not t.done(): t.cancel()
    st = STATS.get(aid)
    if st: st["last_status"] = "stopped"; st["next_op_ts"] = 0
    save_state()
    return {"ok": True}


@app.post("/api/accounts/{aid}/photo/upload")
async def photo_upload(aid: str, file: UploadFile = File(...), thread_url: str = Form("")):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    if not file.content_type or not file.content_type.startswith("image/"): raise HTTPException(400, "image required")
    ext = os.path.splitext(file.filename or "img.jpg")[1] or ".jpg"
    path = os.path.join(UPLOAD_DIR, f"photo_{aid}_{int(time.time())}{ext}")
    content = await file.read()
    if len(content) > 8 * 1024 * 1024: raise HTTPException(400, "max 8MB")
    with open(path, "wb") as f: f.write(content)
    acc["photo_sender_image"] = path
    save_state()
    return {"ok": True, "path": path, "size": len(content)}


@app.post("/api/accounts/{aid}/photo/start")
async def photo_start(aid: str):
    acc = ACCOUNTS.get(aid)
    if not acc: raise HTTPException(404, "account not found")
    if not acc.get("sessionid"): raise HTTPException(400, "no sessionid")
    if not acc.get("photo_sender_image"): raise HTTPException(400, "upload image first")
    threads = _resolve_threads(acc)
    if not threads: raise HTTPException(400, "no targets set")
    old = LOOPS.pop(aid, None)
    if old and not old.done(): old.cancel()
    LOOP_CFG[aid] = {"kind": "photo", "threads": threads, "thread_id": threads[0], "hater": "",
                     "title": "", "text": "", "interval": PHOTO_SENDER_INTERVAL, "jitter": PHOTO_SENDER_JITTER}
    st = STATS.setdefault(aid, {}); st["last_status"] = "starting"
    st["next_op_ts"] = time.time()
    LOOPS[aid] = asyncio.create_task(_op_loop(aid))
    PINGERS[aid] = asyncio.create_task(_thread_pinger_loop(aid))
    save_state()
    return {"ok": True, "interval_sec": PHOTO_SENDER_INTERVAL, "jitter_sec": PHOTO_SENDER_JITTER}


@app.post("/api/accounts/{aid}/photo/stop")
async def photo_stop(aid: str):
    for d in (LOOPS, PINGERS):
        t = d.pop(aid, None)
        if t and not t.done(): t.cancel()
    st = STATS.get(aid)
    if st: st["last_status"] = "stopped"; st["next_op_ts"] = 0
    LOOP_CFG.pop(aid, None); save_state()
    return {"ok": True}


@app.get("/")
async def root(): return FileResponse("index.html")