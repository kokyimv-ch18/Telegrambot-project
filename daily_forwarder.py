import asyncio
import os
import re
from datetime import datetime, timedelta, timezone

from pymongo import MongoClient

MM_TZ = timezone(timedelta(hours=6, minutes=30))
DEFAULT_PER_CHANNEL = 100
DEFAULT_RUN_AT = "09:00"

MONGODB_URI = os.getenv("MONGODB_URI") or os.getenv("MONGO_URI")
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "telegram_bot")

_db = None
_cfg = None
_sources = None
_runs = None

_running_lock = asyncio.Lock()
_current_ack = {}


def _ack_waiter(ok=True, detail=""):
    box = _current_ack or {}
    box["ok"] = ok
    box["detail"] = detail
    fut = box.get("fut")
    print(f"[fwd-ack] ok={ok} detail={str(detail)[:80]} has_fut={fut is not None}", flush=True)
    if fut is not None and not fut.done():
        if ok:
            fut.set_result(detail or True)
        else:
            fut.set_exception(RuntimeError(detail or "post failed"))



def _get_db():
    global _db, _cfg, _sources, _runs
    if _db is not None:
        return _db
    if not MONGODB_URI:
        return None
    client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=8000)
    _db = client[MONGO_DB_NAME]
    _cfg = _db["fwd_config"]
    _sources = _db["fwd_sources"]
    _runs = _db["fwd_runs"]
    try:
        _sources.create_index("key", unique=True)
    except Exception:
        pass
    return _db


def _config():
    _get_db()
    base = {
        "target_bot": os.getenv("FORWARD_BOT", "@GussesFootballprowzn_bot").split(",")[0].strip(),
        "per_day": DEFAULT_PER_CHANNEL,
        "run_at": DEFAULT_RUN_AT,
        "auto_on": False,
        "last_run_date": "",
    }
    if _cfg is None:
        return base
    doc = _cfg.find_one({"_id": "config"}) or {}
    for k, v in base.items():
        doc.setdefault(k, v)
    return doc


def _save_config(patch: dict):
    _get_db()
    if _cfg is None:
        return
    _cfg.update_one({"_id": "config"}, {"$set": patch}, upsert=True)


def _list_sources():
    _get_db()
    if _sources is None:
        return []
    return list(_sources.find({}).sort([("order", 1), ("added_at", 1)]))


def _next_order():
    items = _list_sources()
    return (items[-1].get("order", len(items)) + 1) if items else 1


def _norm_chat_ref(text: str) -> str:
    t = (text or "").strip()
    m = re.search(r"(?:https?://)?t\.me/(?:c/(\d+)|([A-Za-z0-9_]{4,}))(?:/\d+)?", t)
    if m:
        if m.group(1):
            return "-100" + m.group(1)
        return "@" + m.group(2)
    if t.startswith("@"):
        return t
    if re.fullmatch(r"-?\d+", t):
        return t
    return t


def _source_label(s: dict) -> str:
    name = s.get("title") or s.get("username") or str(s.get("chat_id") or s.get("_id"))
    uname = s.get("username")
    if uname and uname not in str(name):
        return f"{name} ({uname})"
    return str(name)


async def _resolve_entity(client, ref: str):
    r = str(ref).strip()
    if re.fullmatch(r"-?\d+", r):
        r_int = int(r)
        attempts = [r_int]
        s = str(abs(r_int))
        # common forms
        if str(r_int).startswith("-100"):
            bare = int(s[3:])
            attempts.extend([bare, int("-100" + str(bare))])
        else:
            attempts.extend([int("-100" + s), int(s)])
        try:
            from telethon.tl.types import PeerChannel, PeerChat
            bare = int(s[3:]) if str(r_int).startswith("-100") else int(s)
            attempts.extend([PeerChannel(bare), PeerChannel(int(s)), PeerChat(bare)])
        except Exception:
            pass
        last = None
        seen = set()
        for cand in attempts:
            key = repr(cand)
            if key in seen:
                continue
            seen.add(key)
            try:
                return await client.get_entity(cand)
            except Exception as e:
                last = e
        # warm dialog cache then retry (fixes PeerUser/PeerChannel not found)
        try:
            async for _d in client.iter_dialogs(limit=300):
                pass
            for cand in attempts:
                key = repr(cand)
                try:
                    return await client.get_entity(cand)
                except Exception:
                    pass
        except Exception:
            pass
        # final fallback: scan dialogs and match by numeric id
        try:
            target_ids = {int(s), int(s[3:]) if str(r_int).startswith("-100") else int(s)}
            async for d in client.iter_dialogs(limit=500):
                ent = d.entity
                eid = int(getattr(ent, "id", 0) or 0)
                if eid in target_ids:
                    return ent
        except Exception:
            pass
        raise last or ValueError(f"cannot resolve {ref}")
    return await client.get_entity(r)


def _is_ai_movie_channel(title: str) -> bool:
    t = (title or "").lower()
    keys = ["ai movie", "ai film", "ai cinema", "ai cartoon", "ai animation", "ai series", "ai video", "ai short"]
    if any(k in t for k in keys):
        return True
    if "အေအိုင်" in (title or ""):
        return True
    if re.search(r"\bai\b", t) and re.search(r"movie|film|cinema|series|animation|cartoon", t):
        return True
    return False


def _log_run(data: dict):
    _get_db()
    if _runs is None:
        return
    data.setdefault("started_at", datetime.now(MM_TZ).isoformat())
    _runs.insert_one(data)


# ---------- commands ----------

async def cmd_fwdsrc(client, args: str):
    _get_db()
    if _sources is None:
        return "MongoDB မချိတ်ထားလို့ source list သိမ်းလို့မရပါ။ (MONGODB_URI စစ်ပါ)"
    items = _list_sources()
    cfg = _config()
    if not items:
        return (
            "📋 Forward source channel မရှိသေးပါ။\n\n"
            f"Target: {cfg.get('target_bot')}\n"
            f"Per channel: {cfg.get('per_day', DEFAULT_PER_CHANNEL)}\n"
            f"Auto: {'on' if cfg.get('auto_on') else 'off'} {cfg.get('run_at', DEFAULT_RUN_AT)} (MMT)\n\n"
            "/fwdadd <link|@username> [all] နဲ့ ထည့်ပါ။"
        )
    lines = [f"📋 Forward Sources (target: {cfg.get('target_bot')})"]
    for i, s in enumerate(items, 1):
        mark = "✅" if s.get("enabled", True) else "⛔"
        last = s.get("last_post_id") or 0
        lines.append(f"{i}. {mark} {_source_label(s)} | last_id={last}")
    lines.append("")
    lines.append(f"Per channel/run: {cfg.get('per_day', DEFAULT_PER_CHANNEL)} | Auto: {'on' if cfg.get('auto_on') else 'off'} {cfg.get('run_at', DEFAULT_RUN_AT)} (MMT)")
    lines.append("Cmd: /fwdadd /fwddel /fwdon /fwdoff /fwdinit /fwdnow /fwdauto /fwdset /fwdsettime /fwdtarget /fwdlog /fwdaudit /fwdfix")
    return "\n".join(lines)


async def cmd_fwdadd(client, args: str):
    _get_db()
    if _sources is None:
        return "MongoDB မချိတ်ထားလို့ မထည့်လို့ရပါ။"
    parts = (args or "").strip().split()
    if not parts:
        return "Usage: /fwdadd <link|@username|id> [all]"
    ref = _norm_chat_ref(parts[0])
    try:
        ent = await _resolve_entity(client, ref)
    except Exception as e:
        return f"Channel မတွေ့ပါ/မ join ရပါ: {e}"
    raw_id = int(getattr(ent, "id", 0))
    username = getattr(ent, "username", None)
    title = getattr(ent, "title", None) or username or str(raw_id)
    # store channel/supergroup ids in -100 form to avoid PeerUser ambiguity
    is_channel = getattr(ent, "broadcast", None) is not None or getattr(ent, "megagroup", None) is not None
    if is_channel and raw_id > 0:
        real_id = int(f"-100{raw_id}")
    else:
        real_id = raw_id
    key = (username.lower() if username else str(real_id))
    existing = _sources.find_one({"key": key})
    if existing:
        _sources.update_one({"_id": existing["_id"]}, {"$set": {"enabled": True, "title": title, "username": username, "chat_id": real_id}})
        return f"✅ ရှိပြီးသားကို update လုပ်ပြီး enable လုပ်လိုက်ပါပြီ: {title}"
    doc = {
        "key": key,
        "chat_id": real_id,
        "username": username,
        "title": title,
        "enabled": True,
        "order": _next_order(),
        "added_at": datetime.now(MM_TZ).isoformat(),
        "last_post_id": 0,
    }
    _sources.insert_one(doc)
    note = "\n(all: per-run cap ကို မကျော်ပါဘူး)" if len(parts) > 1 and parts[1].lower() == "all" else ""
    return f"✅ Source ထည့်ပြီး: {title} (id={real_id}){note}\n/fwdinit နဲ့ စမှတ် သတ်မှတ်နိုင်တယ်၊ ဒါမှမဟုတ် /fwdnow နဲ့ စမ်းပို့နိုင်တယ်။"


async def cmd_fwddel(client, args: str):
    _get_db()
    if _sources is None:
        return "MongoDB မချိတ်ထားပါ။"
    arg = (args or "").strip()
    if not arg:
        return "Usage: /fwddel <နံပါတ်>"
    items = _list_sources()
    if not arg.isdigit():
        ref = arg.lstrip("@").lower()
        found = None
        for s in items:
            if (s.get("username") or "").lower() == ref or str(s.get("chat_id")) == arg:
                found = s
                break
        if not found:
            return "မတွေ့ပါ။ /fwdsrc နဲ့ နံပါတ်ကြည့်ပါ။"
        _sources.delete_one({"_id": found["_id"]})
        return f"🗑 ဖျက်လိုက်ပါပြီ: {_source_label(found)}"
    idx = int(arg) - 1
    if idx < 0 or idx >= len(items):
        return "နံပါတ် မမှန်ပါ။ /fwdsrc နဲ့ ပြန်ကြည့်ပါ။"
    s = items[idx]
    _sources.delete_one({"_id": s["_id"]})
    return f"🗑 ဖျက်လိုက်ပါပြီ: {_source_label(s)}"


async def _set_enabled(args: str, enabled: bool):
    _get_db()
    if _sources is None:
        return "MongoDB မချိတ်ထားပါ။"
    arg = (args or "").strip()
    if not arg or not arg.isdigit():
        return f"Usage: {'/fwdon' if enabled else '/fwdoff'} <နံပါတ်>"
    items = _list_sources()
    idx = int(arg) - 1
    if idx < 0 or idx >= len(items):
        return "နံပါတ် မမှန်ပါ။"
    s = items[idx]
    _sources.update_one({"_id": s["_id"]}, {"$set": {"enabled": enabled}})
    return f"{'✅ ဖွင့်' if enabled else '⛔ ပိတ်'} လိုက်ပါပြီ: {_source_label(s)}"


async def cmd_fwdon(client, args: str):
    return await _set_enabled(args, True)


async def cmd_fwdoff(client, args: str):
    return await _set_enabled(args, False)


async def cmd_fwdtarget(client, args: str):
    _get_db()
    arg = (args or "").strip()
    cfg = _config()
    if not arg:
        return "Current target: " + str(cfg.get("target_bot")) + "\nUsage: /fwdtarget <@botusername>"
    if not arg.startswith("@"):
        arg = "@" + arg
    _save_config({"target_bot": arg})
    return "✅ Target bot set: " + arg


async def cmd_fwdset(client, args: str):
    arg = (args or "").strip()
    if not arg.isdigit():
        cfg = _config()
        return "Current per-channel: " + str(cfg.get("per_day", DEFAULT_PER_CHANNEL)) + "\nUsage: /fwdset <n>"
    n = max(1, min(500, int(arg)))
    _save_config({"per_day": n})
    return f"✅ တစ်ချန်နယ်ကို run တစ်ခါ {n} posts ပို့မယ်။"


async def cmd_fwdsettime(client, args: str):
    arg = (args or "").strip()
    m = re.match(r"^([01]?\d|2[0-3]):([0-5]\d)$", arg)
    if not m:
        cfg = _config()
        return "Current time: " + str(cfg.get("run_at", DEFAULT_RUN_AT)) + " (MMT)\nUsage: /fwdsettime <HH:MM>"
    t = f"{int(m.group(1)):02d}:{m.group(2)}"
    _save_config({"run_at": t})
    return f"✅ Daily auto time set: {t} (Asia/Yangon)"


async def cmd_fwdauto(client, args: str):
    arg = (args or "").strip().lower()
    cfg = _config()
    if arg in ("on", "1", "true", "yes"):
        _save_config({"auto_on": True})
        return f"✅ Auto forward ON ({cfg.get('run_at', DEFAULT_RUN_AT)} MMT, {cfg.get('per_day', DEFAULT_PER_CHANNEL)}/channel)"
    if arg in ("off", "0", "false", "no"):
        _save_config({"auto_on": False})
        return "⛔ Auto forward OFF"
    return f"Auto: {'on' if cfg.get('auto_on') else 'off'} at {cfg.get('run_at', DEFAULT_RUN_AT)} MMT\nUsage: /fwdauto on|off"


async def cmd_fwdlog(client, args: str):
    _get_db()
    if _runs is None:
        return "MongoDB မချိတ်ထားပါ။"
    rows = list(_runs.find({}).sort("started_at", -1).limit(10))
    if not rows:
        return "Log မရှိသေးပါ။"
    lines = ["🧾 Last forward runs:"]
    for r in rows:
        lines.append(
            f"- {r.get('started_at','?')} | {r.get('mode','?')} | ok={r.get('sent_posts',0)} skip={r.get('skipped',0)} err={r.get('errors',0)} | {str(r.get('note',''))[:120]}"
        )
    return "\n".join(lines)


async def cmd_fwdfix(client, args: str):
    # Re-resolve stored sources and normalize channel IDs to -100 form.
    _get_db()
    if _sources is None:
        return "MongoDB မချိတ်ထားပါ။"
    items = _list_sources()
    if not items:
        return "Source မရှိသေးပါ။"
    fixed = []
    failed = []
    for s in items:
        ref = s.get("username") or s.get("chat_id") or s.get("key")
        try:
            ent = await _resolve_entity(client, str(ref))
        except Exception as e:
            failed.append(f"{_source_label(s)}: {e}")
            continue
        raw_id = int(getattr(ent, "id", 0))
        username = getattr(ent, "username", None)
        title = getattr(ent, "title", None) or username or str(raw_id)
        is_channel = getattr(ent, "broadcast", None) is not None or getattr(ent, "megagroup", None) is not None
        real_id = int(f"-100{raw_id}") if is_channel and raw_id > 0 else raw_id
        _sources.update_one(
            {"_id": s["_id"]},
            {"$set": {
                "chat_id": real_id,
                "username": username,
                "title": title,
                "key": (username.lower() if username else str(real_id)),
            }},
        )
        fixed.append(f"{title} -> {real_id}")
    lines = ["🔧 Fix result:"]
    for x in fixed[:20]:
        lines.append("✅ " + x)
    for x in failed[:10]:
        lines.append("❌ " + str(x)[:200])
    if not fixed and not failed:
        lines.append("Nothing to do")
    return "\n".join(lines)


async def cmd_fwdaudit(client, args: str):
    _get_db()
    if _sources is None:
        return "MongoDB မချိတ်ထားပါ။"
    items = _list_sources()
    if not items:
        return "Source မရှိသေးပါ။"
    changed = []
    for s in items:
        title = s.get("title") or ""
        if _is_ai_movie_channel(title) and s.get("enabled", True):
            _sources.update_one({"_id": s["_id"]}, {"$set": {"enabled": False, "audit_note": "ai-movie"}})
            changed.append(title)
    if not changed:
        return "✅ AI movie channel လို့ သံသယမတွေ့ပါ (နာမည်အရ စစ်ထားတာ)။"
    return "⛔ AI movie လို့ သံသယတွေ့ပြီး auto ပိတ်လိုက်တဲ့ channel:\n- " + "\n- ".join(changed)


async def cmd_fwdinit(client, args: str):
    """Set start point from latest forwarded post in bot DM conversation."""
    _get_db()
    if _sources is None:
        return "MongoDB မချိတ်ထားပါ။"
    items = _list_sources()
    if not items:
        return "Source မရှိသေးပါ။ /fwdadd နဲ့ အရင်ထည့်ပါ။"
    cfg = _config()
    target = cfg.get("target_bot")
    try:
        bot_ent = await _resolve_entity(client, target)
    except Exception as e:
        return f"Target bot မတွေ့ပါ: {e}"

    by_id = {int(s.get("chat_id")): s for s in items if s.get("chat_id")}
    found = 0
    scanned = 0
    async for m in client.iter_messages(bot_ent, limit=500):
        scanned += 1
        fwd = getattr(m, "fwd_from", None)
        if not fwd:
            continue
        src_id = None
        from_id = getattr(fwd, "from_id", None)
        if from_id is not None:
            src_id = getattr(from_id, "channel_id", None) or getattr(from_id, "chat_id", None) or getattr(from_id, "user_id", None)
        if src_id is None:
            continue
        cand_ids = {int(src_id)}
        if int(src_id) > 0:
            cand_ids.add(int("-100" + str(src_id)))
        hit = None
        for cid in cand_ids:
            if cid in by_id:
                hit = by_id[cid]
                break
        if not hit:
            continue
        post_id = getattr(fwd, "channel_post", None) or getattr(fwd, "saved_from_msg_id", None)
        if not post_id:
            continue
        cur = int(hit.get("last_post_id") or 0)
        if int(post_id) > cur:
            _sources.update_one({"_id": hit["_id"]}, {"$set": {"last_post_id": int(post_id), "last_init_at": datetime.now(MM_TZ).isoformat()}})
            hit["last_post_id"] = int(post_id)
            found += 1
    if found == 0:
        return (
            f"DM ထဲက forward မှတ်တမ်းကို scan လုပ်ခဲ့ {scanned} msgs ထဲမှာ source channel နဲ့ ကိုက်တဲ့ forward မတွေ့ပါ။\n"
            "အကြံ: source channel ထဲက နောက်ဆုံးရောက်နေတဲ့ post ကို bot DM ထဲ တစ်ခါ forward လုပ်ပြီး /fwdinit ထပ်ခေါ်ပါ။"
        )
    return f"✅ Init ပြီးပါပြီ။ source {found} ခုအတွက် last_post_id ကို DM forward history ကနေ သတ်မှတ်လိုက်တယ်။ /fwdsrc နဲ့ စစ်ကြည့်ပါ။"


# ---------- forwarding runner ----------

async def _collect_next_posts(client, source_ent, last_post_id: int, limit_n: int):
    """Collect next post-units (album = 1 unit), ascending.
    last_post_id == 0 -> take the latest `limit_n` units (safe default for a newly added source).
    last_post_id > 0  -> take the next `limit_n` units strictly newer than that id.
    """
    if not last_post_id:
        # newest-first from Telegram
        units_desc = []
        cur_gid = None
        cur_album = []
        async for m in client.iter_messages(source_ent, limit=max(limit_n * 3, 60)):
            if not m or getattr(m, "action", None):
                continue
            gid = getattr(m, "grouped_id", None)
            if gid:
                if cur_gid is None:
                    cur_gid = gid
                    cur_album = [m]
                elif gid == cur_gid:
                    cur_album.append(m)
                else:
                    units_desc.append(cur_album)
                    cur_gid, cur_album = gid, [m]
                    if len(units_desc) >= limit_n:
                        break
                continue
            if cur_album:
                units_desc.append(cur_album)
                cur_gid, cur_album = None, []
                if len(units_desc) >= limit_n:
                    break
            if not (m.media or (m.message and str(m.message).strip())):
                continue
            units_desc.append([m])
            if len(units_desc) >= limit_n:
                break
        if cur_album and len(units_desc) < limit_n:
            units_desc.append(cur_album)
        units_desc = units_desc[:limit_n]
        units = [list(reversed(u)) for u in reversed(units_desc)]
        return units

    units = []
    pending_album = []
    pending_gid = None

    async def _flush_album():
        nonlocal pending_album, pending_gid
        if pending_album:
            units.append(pending_album)
            pending_album = []
            pending_gid = None

    async for m in client.iter_messages(source_ent, min_id=int(last_post_id), reverse=True):
        if not m:
            continue
        gid = getattr(m, "grouped_id", None)
        if gid:
            if pending_gid is None:
                pending_gid = gid
                pending_album = [m]
            elif gid == pending_gid:
                pending_album.append(m)
            else:
                await _flush_album()
                if len(units) >= limit_n:
                    return units[:limit_n]
                pending_gid = gid
                pending_album = [m]
            continue
        await _flush_album()
        if len(units) >= limit_n:
            return units[:limit_n]
        if getattr(m, "action", None):
            continue
        if not (m.media or (m.message and str(m.message).strip())):
            continue
        units.append([m])
        if len(units) >= limit_n:
            break
    if pending_album and len(units) < limit_n:
        units.append(pending_album)
    return units[:limit_n]


async def run_forward(client, *, dry=False, limit_n=None, mode="manual", progress_cb=None):
    """Forward next N posts per enabled source to target bot DM."""
    if _running_lock.locked():
        return {"ok": False, "error": "already running (တခြား run တစ်ခု လုပ်နေတုန်း)"}
    await _running_lock.acquire()
    try:
        _get_db()
        cfg = _config()
        per = int(limit_n or cfg.get("per_day", DEFAULT_PER_CHANNEL) or DEFAULT_PER_CHANNEL)
        per = max(1, min(500, per))
        target = cfg.get("target_bot") or os.getenv("FORWARD_BOT", "@GussesFootballprowzn_bot").split(",")[0].strip()
        items = [s for s in _list_sources() if s.get("enabled", True)]
        if not items:
            return {"ok": False, "error": "source မရှိသေးပါ (/fwdadd နဲ့ထည့်ပါ)"}
        try:
            target_ent = await _resolve_entity(client, target)
        except Exception as e:
            return {"ok": False, "error": f"target bot မတွေ့ပါ: {e}"}

        # ad / single-photo filter shared with link_forwarder
        try:
            from link_forwarder import should_skip_unit
        except Exception:
            should_skip_unit = None

        # ack waiter: football_bot.notify_post_done() also calls _ack_waiter directly
        import concurrent.futures
        global _current_ack
        _current_ack = {"fut": None, "ok": None, "detail": None}
        current = _current_ack
        try:
            import football_bot as _fb
            _fb.register_post_ack_callback(_ack_waiter)
        except Exception:
            pass

        total_sent = 0
        total_skipped = 0
        errors = []
        details = []
        for s in items:
            label = _source_label(s)
            try:
                ent = await _resolve_entity(client, s.get("username") or s.get("chat_id"))
            except Exception as e:
                errors.append(f"{label}: resolve failed {e}")
                continue
            last_id = int(s.get("last_post_id") or 0)
            try:
                posts = await _collect_next_posts(client, ent, last_id, per)
            except Exception as e:
                errors.append(f"{label}: fetch failed {e}")
                continue
            if not posts:
                details.append(f"{label}: new posts မရှိပါ (last_id={last_id})")
                continue
            first_id = posts[0][0].id
            last_unit_id = max(x.id for x in posts[-1])
            details.append(f"{label}: {len(posts)} posts {'(dry)' if dry else 'ပို့မယ်'} (from {first_id}..{last_unit_id})")
            if progress_cb:
                try:
                    await progress_cb(f"▶ {label}: {len(posts)} posts စပို့မယ်...")
                except Exception:
                    pass
            if dry:
                if should_skip_unit:
                    dry_skipped = sum(1 for u in posts if should_skip_unit(u))
                    total_skipped += dry_skipped
                    if dry_skipped:
                        details.append(f"{label}: ad/ပုံတစ်ပုံတည်း {dry_skipped} ခု ကျော်မယ်")
                continue
            src_skipped = 0
            for unit in posts:
                ids = [m.id for m in unit]
                if should_skip_unit and should_skip_unit(unit):
                    # Skip ads and single-photo posts, but move the cursor past
                    # them so the same posts are not re-read on the next run.
                    src_skipped += 1
                    total_skipped += 1
                    max_id = max(ids)
                    _sources.update_one(
                        {"_id": s["_id"]},
                        {"$set": {"last_post_id": int(max_id),
                                  "last_sent_at": datetime.now(MM_TZ).isoformat(),
                                  "last_note": "skipped-ad-or-photo"}},
                    )
                    s["last_post_id"] = int(max_id)
                    continue
                fut = concurrent.futures.Future()
                current["fut"] = fut
                current["ok"] = None
                current["detail"] = None
                try:
                    await client.forward_messages(target_ent, ids, from_peer=ent)
                except Exception as e:
                    current["fut"] = None
                    errors.append(f"{label}#{ids[0]}: forward failed {e}")
                    break
                try:
                    if current.get("ok") is not None:
                        if not current["ok"]:
                            raise RuntimeError(current.get("detail") or "post failed")
                    else:
                        await asyncio.wait_for(asyncio.wrap_future(fut), timeout=180)
                    total_sent += 1
                    max_id = max(ids)
                    _sources.update_one(
                        {"_id": s["_id"]},
                        {"$set": {"last_post_id": int(max_id), "last_sent_at": datetime.now(MM_TZ).isoformat(), "last_note": "ok"}},
                    )
                    s["last_post_id"] = int(max_id)
                except asyncio.TimeoutError:
                    # ACK missed but message was already forwarded to bot DM.
                    # Advance pointer to avoid duplicate-forward loop.
                    max_id = max(ids)
                    _sources.update_one(
                        {"_id": s["_id"]},
                        {"$set": {"last_post_id": int(max_id), "last_sent_at": datetime.now(MM_TZ).isoformat(), "last_note": "ack-timeout-advanced"}},
                    )
                    s["last_post_id"] = int(max_id)
                    total_sent += 1
                    details.append(f"{label}#{ids[0]}: ack timeout but forwarded; pointer advanced")
                    current["fut"] = None
                    await asyncio.sleep(1.5)
                    continue
                except Exception as e:
                    current["fut"] = None
                    errors.append(f"{label}#{ids[0]}: confirm failed {e}")
                    break
                await asyncio.sleep(1.5)
            current["fut"] = None
            if src_skipped:
                details.append(f"{label}: ad/ပုံတစ်ပုံတည်း {src_skipped} ခု ကျော်လိုက်တယ်")

        note = "; ".join(details[:6])
        if errors:
            note += " | ERR: " + "; ".join(errors[:3])
        _log_run({
            "mode": mode,
            "dry": dry,
            "per_channel": per,
            "sent_posts": total_sent,
            "skipped": total_skipped,
            "errors": len(errors),
            "note": note,
        })
        if not dry:
            _save_config({"last_run_at": datetime.now(MM_TZ).isoformat(), "last_run_date": datetime.now(MM_TZ).strftime("%Y-%m-%d")})
        return {"ok": True, "dry": dry, "per_channel": per, "sent_posts": total_sent, "errors": errors, "details": details, "target": target}
    finally:
        try:
            _running_lock.release()
        except Exception:
            pass


async def cmd_fwdnow(client, args: str):
    _get_db()
    if _sources is None:
        return "MongoDB မချိတ်ထားပါ။"
    parts = (args or "").strip().split()
    dry = any(p.lower() == "dry" for p in parts)
    n = None
    for p in parts:
        if p.isdigit():
            n = int(p)
            break
    cfg = _config()
    if n is None:
        n = int(cfg.get("per_day", DEFAULT_PER_CHANNEL) or DEFAULT_PER_CHANNEL)
    mode = "dry" if dry else "manual"
    msg = f"{'🧪 DRY RUN' if dry else '🚀 Forward run'} စတင်ပါမယ်... (per channel {n}, target {cfg.get('target_bot')})"
    res = await run_forward(client, dry=dry, limit_n=n, mode=mode)
    if not res.get("ok"):
        return msg + "\n❌ " + str(res.get("error"))
    lines = [msg, f"Target: {res.get('target')}", f"Per channel: {res.get('per_channel')}", f"Sent posts: {res.get('sent_posts')}", ""]
    for d in res.get("details", [])[:20]:
        lines.append("• " + d)
    errs = res.get("errors") or []
    if errs:
        lines.append("")
        lines.append("Errors:")
        for e in errs[:10]:
            lines.append("- " + str(e)[:200])
    if dry:
        lines.append("\n(dry run ဖြစ်လို့ မပို့ပါဘူး)")
    else:
        lines.append("\n✅ Done")
    return "\n".join(lines)


# ---------- scheduler (runs inside link_forwarder loop context) ----------

_scheduler_started = False

def start_scheduler(client):
    global _scheduler_started
    if _scheduler_started:
        return
    _scheduler_started = True
    try:
        loop = client.loop or asyncio.get_running_loop()
        loop.create_task(_scheduler_loop(client))
    except Exception as exc:
        print(f"[fwd-scheduler] start failed: {type(exc).__name__}: {exc}", flush=True)


async def _scheduler_loop(client):
    while True:
        try:
            await asyncio.sleep(30)
            cfg = _config()
            if not cfg.get("auto_on"):
                continue
            now = datetime.now(MM_TZ)
            today = now.strftime("%Y-%m-%d")
            if cfg.get("last_run_date") == today:
                continue
            run_at = str(cfg.get("run_at") or DEFAULT_RUN_AT)
            hm = now.strftime("%H:%M")
            if hm < run_at:
                continue
            # time reached and not run today
            _save_config({"last_run_date": today})  # mark first to avoid double
            await run_forward(client, dry=False, limit_n=int(cfg.get("per_day", DEFAULT_PER_CHANNEL)), mode="auto")
        except Exception as e:
            print(f"[fwd-scheduler] {type(e).__name__}: {e}", flush=True)


# ---------- command dispatcher (called from PTB thread) ----------

COMMANDS = {
    "fwdsrc": cmd_fwdsrc,
    "fwdinit": cmd_fwdinit,
    "fwdadd": cmd_fwdadd,
    "fwddel": cmd_fwddel,
    "fwdon": cmd_fwdon,
    "fwdoff": cmd_fwdoff,
    "fwdaudit": cmd_fwdaudit,
    "fwdfix": cmd_fwdfix,
    "fwdnow": cmd_fwdnow,
    "fwdauto": cmd_fwdauto,
    "fwdset": cmd_fwdset,
    "fwdsettime": cmd_fwdsettime,
    "fwdtarget": cmd_fwdtarget,
    "fwdlog": cmd_fwdlog,
}

LOGIN_HINTS = {
    "fwdqr": "🔐 Telegram user session ကို Render env `TG_SESSION` နဲ့ တပ်ဆင်ပြီးသားဖြစ်လို့ QR login မလိုပါ။ Session ပြောင်းချင်ရင် Render env မှာ `TG_SESSION` ပြန်တင်ပါ။",
    "fwdlogin": "🔐 User session က Render env `TG_SESSION` ထဲ ရှိပြီးသားပါ။ အသစ်ပြောင်းချင်ရင် Render env ကနေ တင်ပါ။",
    "fwdcode": "🔐 SMS/Code login ကို env session နဲ့ လုပ်ထားပြီးမို့ ဒီ bot ထဲမှာ မလိုပါ။",
    "fwdpass": "🔐 2FA password ကို env session ထဲမှာ သိမ်းပြီးသားပါ။",
}


def run_command(cmd: str, args: str, timeout: int = 3600) -> str:
    """Blocking call safe from PTB thread; executes on link_forwarder's Telethon loop."""
    cmd = (cmd or "").lower().lstrip("/")
    if cmd in LOGIN_HINTS:
        return LOGIN_HINTS[cmd]
    fn = COMMANDS.get(cmd)
    if fn is None:
        return "Unknown command"
    try:
        import link_forwarder as _lf
    except Exception as e:
        return f"link_forwarder မရနိုင်ပါ: {e}"
    client, loop = _lf.get_client_and_loop()
    if client is None or loop is None:
        return "⚠️ User session (TG_SESSION) အဆင်သင့် မဖြစ်သေးပါ။ Render log စစ်ပါ။"
    import asyncio as _aio
    fut = _aio.run_coroutine_threadsafe(fn(client, args), loop)
    try:
        return fut.result(timeout=timeout)
    except Exception as e:
        return f"❌ Error: {type(e).__name__}: {e}"
