"""
CIU Watch — Enterprise Facebook GraphQL Engine, Multi-ID Pool & Live Cookie Manager (fb_gql_module.py)
======================================================================================================
Features:
  1) Live Super Admin Cookie Management (UI -> Upstash Redis) + Render Env fallback (up to 25 accounts).
     UI-updated cookies automatically override expired Render Env cookies for the same c_user.
  2) Full-Text Post Extraction (up to 4,000 chars) supporting XD-MHLOO/facebook-gql-scraper Post,
     MediaPost, owner.display_name, message, caption, and shared attachment descriptions.
  3) Automatic 10-Min Feed & Multi-Query Load Distribution across ALL healthy FB accounts (LRU).
     No artificial hourly/daily cap blocking the FB pool; polite jitter + per-account spacing keeps IDs safe.
  4) Clean Status Separation:
     - WORKING / READY / PACING (brief load-balance rest — counted healthy, NOT shown as Rate Limit!)
     - COOLDOWN (genuine FB rate-limit)
     - DEAD (expired/checkpoint cookie — 2h pause, can be replaced live from Super Admin UI!)
"""
import asyncio
import hashlib
import json
import os
import random
import re
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

try:
    import facebook_gql_scraper as _fgs
    FGS_INSTALLED = True
    FGS_IMPORT_ERR = ""
except Exception as _imp_err:
    _fgs = None
    FGS_INSTALLED = False
    FGS_IMPORT_ERR = str(_imp_err)[:140]

IST = timezone(timedelta(hours=5, minutes=30))
COOKIE_TMP_DIR = Path(tempfile.gettempdir()) / "ciu_fb_cookies"

# ---------------- Configurable Human-Like Pacing & Multi-ID Safety ----------------
FB_MIN_CALL_GAP: float = max(4.0, float(os.getenv("FB_MIN_CALL_GAP", "5.5")))
FB_MAX_CALL_GAP: float = max(FB_MIN_CALL_GAP + 2.5, float(os.getenv("FB_MAX_CALL_GAP", "13.5")))
FB_GQL_CACHE_TTL: int = max(300, int(os.getenv("FB_GQL_CACHE_TTL", "600")))  # 10-min auto refresh TTL
FB_MAX_ITEMS_PER_QUERY: int = max(8, min(30, int(os.getenv("FB_GQL_MAX_ITEMS", "22"))))
FB_ALLOW_ANON: bool = os.getenv("FB_ALLOW_ANON", "false").strip().lower() in ("1", "true", "yes", "on")

# Human-like multi-cookie rotation & organic browsing pauses
FB_ACCOUNT_MIN_REST_S: float = max(15.0, float(os.getenv("FB_ACCOUNT_MIN_REST_S", "30.0")))
FB_ACCOUNT_MAX_REST_S: float = max(FB_ACCOUNT_MIN_REST_S + 10.0, float(os.getenv("FB_ACCOUNT_MAX_REST_S", "60.0")))
FB_REST_AFTER_CALLS: int = max(3, int(os.getenv("FB_REST_AFTER_CALLS", "4")))
FB_REST_WINDOW_MIN_S: int = max(45, int(os.getenv("FB_REST_WINDOW_MIN_S", "75")))
FB_REST_WINDOW_MAX_S: int = max(FB_REST_WINDOW_MIN_S + 30, int(os.getenv("FB_REST_WINDOW_MAX_S", "150")))
FB_SOFT_HOURLY_PER_COOKIE: int = max(6, int(os.getenv("FB_SOFT_HOURLY_PER_COOKIE", "14")))

_HUMAN_BROWSER_PROFILES: List[Dict[str, str]] = [
    {"ua": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36", "lang": "en-IN,en;q=0.9,hi;q=0.8"},
    {"ua": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36 Edg/130.0.0.0", "lang": "hi-IN,hi;q=0.9,en-IN;q=0.8"},
    {"ua": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36", "lang": "en-IN,en-US;q=0.9,en;q=0.8"},
    {"ua": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:132.0) Gecko/20100101 Firefox/132.0", "lang": "en-IN,en;q=0.9,hi;q=0.7"},
    {"ua": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36", "lang": "en-US,en;q=0.9,hi;q=0.7"},
]


def _human_profile_for_uid(uid: str) -> Dict[str, str]:
    """Deterministically assigns ONE sticky browser fingerprint per FB account so it never looks like a bot."""
    h = int(hashlib.md5((uid or "default").encode("utf-8")).hexdigest()[:8], 16)
    return _HUMAN_BROWSER_PROFILES[h % len(_HUMAN_BROWSER_PROFILES)]

# ---------------- Runtime Pool & Live UI Cookies State ----------------
RUNTIME_FB_COOKIES: List[Dict[str, Any]] = []  # Persisted in Upstash via main.py
FB_POOL_STATS: Dict[str, Dict[str, Any]] = {}  # keyed by c_user (stable even if slots shift!)
FB_COOLDOWN: Dict[str, Tuple[float, bool]] = {}  # c_user -> (until_ts, is_hard)
FB_GLOBAL_PAUSE_UNTIL: float = 0.0
FB_LAST_CALL_TS: float = 0.0
FB_CALL_LOCK: Optional[asyncio.Lock] = None
FB_SESSION_CALLS_SINCE_BREAK: int = 0
FB_NEXT_BREAK_AT: int = random.randint(5, 8)
LAST_AUTO_FEED_TS: float = 0.0
NEXT_AUTO_FEED_TS: float = 0.0

# Shared Query Cache & Single-Flight Locks
FB_QUERY_CACHE: Dict[str, Dict[str, Any]] = {}
FB_QUERY_LOCKS: Dict[str, asyncio.Lock] = {}
_FB_CTX_CACHE: Dict[str, Any] = {}  # cookie_file_path -> cached FacebookContext (avoids slow 10s handshake every call)

# Pause state callback wired by main.py (persisted in AUTH_SETTINGS)
_PAUSE_STATE_GETTER: Optional[Callable[[], Dict[str, Any]]] = None


def bind_pause_getter(fn: Callable[[], Dict[str, Any]]):
    global _PAUSE_STATE_GETTER
    _PAUSE_STATE_GETTER = fn


def _pause_info() -> Dict[str, Any]:
    if _PAUSE_STATE_GETTER:
        try:
            return _PAUSE_STATE_GETTER() or {}
        except Exception:
            pass
    return {"fb_paused": False, "fb_paused_by": "", "fb_paused_at": 0.0}


def is_fb_gql_paused() -> bool:
    return bool(_pause_info().get("fb_paused", False))


def _fmt_ist(ts: float) -> str:
    if not ts:
        return "-"
    return datetime.fromtimestamp(float(ts), tz=IST).strftime("%d %b %Y, %I:%M %p")


def _today_ist(now: Optional[float] = None) -> str:
    return datetime.fromtimestamp(now if now is not None else time.time(), tz=IST).strftime("%Y-%m-%d")


def _mask_val(val: str) -> str:
    s = (val or "").strip()
    if len(s) <= 6:
        return "****"
    return f"{s[:3]}...{s[-3:]}"


def _normalize_cookies_list(raw_obj: Any) -> Tuple[List[Dict[str, Any]], str]:
    """Converts Cookie-Editor JSON array or {name: value} dict into standard Facebook cookies list + c_user."""
    cookies: List[Dict[str, Any]] = []
    c_user = ""
    xs = ""

    if isinstance(raw_obj, dict):
        if "cookies" in raw_obj and isinstance(raw_obj["cookies"], list):
            raw_obj = raw_obj["cookies"]
        else:
            for k, v in raw_obj.items():
                ks = str(k).strip()
                vs = str(v).strip()
                if ks and vs:
                    cookies.append({"name": ks, "value": vs, "domain": ".facebook.com", "path": "/"})
                    if ks == "c_user":
                        c_user = vs
                    elif ks == "xs":
                        xs = vs

    if isinstance(raw_obj, list):
        for row in raw_obj:
            if not isinstance(row, dict):
                continue
            name = str(row.get("name") or "").strip()
            val = str(row.get("value") or "").strip()
            if not name or not val:
                continue
            cookies.append({
                "name": name,
                "value": val,
                "domain": str(row.get("domain") or ".facebook.com"),
                "path": str(row.get("path") or "/"),
            })
            if name == "c_user":
                c_user = val
            elif name == "xs":
                xs = val

    if not c_user or not xs:
        return [], ""
    return cookies, c_user


# ---------------- Live Super Admin Cookie Persistence Helpers ----------------
def load_runtime_cookies(raw_list: Any):
    """Hydrates UI-managed FB cookies from Upstash Redis on server startup."""
    RUNTIME_FB_COOKIES.clear()
    if not isinstance(raw_list, list):
        return
    seen: Set[str] = set()
    for row in raw_list[:25]:
        if not isinstance(row, dict):
            continue
        ck, uid = _normalize_cookies_list(row.get("cookies") or row)
        if not ck or not uid or uid in seen:
            continue
        seen.add(uid)
        RUNTIME_FB_COOKIES.append({
            "c_user": uid,
            "label": str(row.get("label") or f"UI Slot ({_mask_val(uid)})")[:40],
            "cookies": ck,
            "updated_at": float(row.get("updated_at") or time.time()),
            "updated_by": str(row.get("updated_by") or "")[:60],
        })


def export_runtime_cookies() -> List[Dict[str, Any]]:
    return [dict(r) for r in RUNTIME_FB_COOKIES]


def upsert_runtime_cookie(
    c_user: str = "",
    xs: str = "",
    datr: str = "",
    fr: str = "",
    label: str = "",
    cookies_json: str = "",
    updated_by: str = "",
) -> Tuple[bool, str, str]:
    """
    Adds or live-updates a Facebook account cookie from the Super Admin dashboard.
    Returns (ok, message, c_user).
    """
    ck: List[Dict[str, Any]] = []
    uid = ""
    if (cookies_json or "").strip():
        try:
            parsed = json.loads(cookies_json.strip())
            ck, uid = _normalize_cookies_list(parsed)
        except Exception as e:
            return False, f"Invalid Cookie JSON: {str(e)[:90]}", ""
        if not ck or not uid:
            return False, "Cookie JSON must contain both c_user and xs.", ""
    else:
        cu = (c_user or "").strip().strip('"').strip("'")
        xs_c = (xs or "").strip().strip('"').strip("'")
        if not cu or not xs_c:
            return False, "Both c_user and xs values are required.", ""
        ck_map = {"c_user": cu, "xs": xs_c}
        dt = (datr or "").strip().strip('"').strip("'")
        fr_c = (fr or "").strip().strip('"').strip("'")
        if dt:
            ck_map["datr"] = dt
        if fr_c:
            ck_map["fr"] = fr_c
        ck, uid = _normalize_cookies_list(ck_map)

    clean_lbl = re.sub(r"\s+", " ", (label or "").strip())[:40] or f"UI Live ({_mask_val(uid)})"
    rec = {
        "c_user": uid,
        "label": clean_lbl,
        "cookies": ck,
        "updated_at": time.time(),
        "updated_by": (updated_by or "")[:60],
    }

    replaced = False
    for i, existing in enumerate(RUNTIME_FB_COOKIES):
        if existing.get("c_user") == uid:
            RUNTIME_FB_COOKIES[i] = rec
            replaced = True
            break
    if not replaced:
        if len(RUNTIME_FB_COOKIES) >= 25:
            return False, "Maximum 25 live UI FB accounts reached. Delete an old slot first.", ""
        RUNTIME_FB_COOKIES.append(rec)

    # Clear any old expired/cooldown status for this c_user immediately!
    FB_COOLDOWN.pop(uid, None)
    for _ck in [k for k in list(_FB_CTX_CACHE) if uid[-6:] in k]:
        _FB_CTX_CACHE.pop(_ck, None)
    st = FB_POOL_STATS.get(uid)
    if st:
        st["status"] = "IDLE"
        st["cooldown_until"] = 0.0
        st["cooldown_reason"] = ""
        st["rest_until"] = 0.0
        st["last_err"] = ""
        st["auth_errors"] = 0
    return True, f"FB cookie {'updated' if replaced else 'added'} live (uid:{_mask_val(uid)}) — ready immediately!", uid


def delete_runtime_cookie(c_user: str) -> Tuple[bool, str]:
    uid = (c_user or "").strip()
    before = len(RUNTIME_FB_COOKIES)
    RUNTIME_FB_COOKIES[:] = [r for r in RUNTIME_FB_COOKIES if r.get("c_user") != uid]
    if len(RUNTIME_FB_COOKIES) == before:
        return False, "Only website-added (UI) cookies can be deleted here; Render Env cookies can be overridden by adding the same c_user above."
    FB_COOLDOWN.pop(uid, None)
    for _ck in [k for k in list(_FB_CTX_CACHE) if uid[-6:] in k]:
        _FB_CTX_CACHE.pop(_ck, None)
    FB_POOL_STATS.pop(uid, None)
    return True, f"Removed UI FB cookie (uid:{_mask_val(uid)})."


def get_fb_cookie_pool() -> List[Dict[str, Any]]:
    """Loads UI-managed cookies (highest priority) + Render Env cookies (up to 25 total accounts)."""
    pool: List[Dict[str, Any]] = []
    seen_users: Set[str] = set()

    def _add(cookies: List[Dict[str, Any]], c_user: str, env_name: str, source_kind: str = "env"):
        if not cookies or not c_user or c_user in seen_users:
            return
        seen_users.add(c_user)
        pool.append({
            "slot": len(pool) + 1,
            "env": env_name,
            "source_kind": source_kind,
            "c_user": c_user,
            "masked": f"uid:{_mask_val(c_user)}",
            "cookies": cookies,
        })

    # 1. Website UI live-updated cookies FIRST (overrides expired Render Env cookie with same c_user!)
    for row in RUNTIME_FB_COOKIES:
        _add(row["cookies"], row["c_user"], f"UI · {row.get('label', 'Live')}", source_kind="ui")

    # 2. Render Environment cookies (fallback / baseline)
    suffixes = [""] + [f"_{i}" for i in range(2, 21)]
    for suf in suffixes:
        raw_json = os.getenv(f"FB_COOKIES_JSON{suf}", "").strip()
        if raw_json:
            try:
                parsed = json.loads(raw_json)
                ck, uid = _normalize_cookies_list(parsed)
                _add(ck, uid, f"FB_COOKIES_JSON{suf}", source_kind="env")
            except Exception:
                pass

        cu = os.getenv(f"FB_C_USER{suf}", "").strip().strip('"').strip("'")
        xs = os.getenv(f"FB_XS{suf}", "").strip().strip('"').strip("'")
        if cu and xs:
            ck_map = {"c_user": cu, "xs": xs}
            datr = (
                os.getenv(f"FB_DATR{suf}", "").strip()
                or os.getenv(f"FB_DTR{suf}", "").strip()
            ).strip('"').strip("'")
            fr = os.getenv(f"FB_FR{suf}", "").strip().strip('"').strip("'")
            if datr:
                ck_map["datr"] = datr
            if fr:
                ck_map["fr"] = fr
            ck, uid = _normalize_cookies_list(ck_map)
            _add(ck, uid, f"FB_C_USER{suf}", source_kind="env")

    raw_list = os.getenv("FB_COOKIES_LIST", "").strip()
    if raw_list:
        for i, part in enumerate(re.split(r"[;\n]+", raw_list), start=1):
            part = part.strip()
            sep = ":" if ":" in part else ("|" if "|" in part else "")
            if sep:
                cu, xs = [x.strip() for x in part.split(sep, 1)]
                ck, uid = _normalize_cookies_list({"c_user": cu, "xs": xs})
                _add(ck, uid, f"FB_COOKIES_LIST[{i}]", source_kind="env")

    return pool


def _write_slot_cookie_file(slot_item: Dict[str, Any]) -> str:
    COOKIE_TMP_DIR.mkdir(parents=True, exist_ok=True)
    # Include cookie content hash so live UI updates immediately write a fresh file
    h = hashlib.md5(json.dumps(slot_item["cookies"], sort_keys=True).encode("utf-8")).hexdigest()[:12]
    fpath = COOKIE_TMP_DIR / f"fb_uid_{slot_item['c_user'][-6:]}_{h}.json"
    if not fpath.exists():
        fpath.write_text(json.dumps(slot_item["cookies"], ensure_ascii=False), encoding="utf-8")
    return str(fpath)


def _fb_stat(item: Dict[str, Any]) -> Dict[str, Any]:
    uid = item["c_user"]
    st = FB_POOL_STATS.setdefault(uid, {
        "slot": item["slot"], "env": item["env"], "masked": item["masked"],
        "source_kind": item.get("source_kind", "env"),
        "status": "IDLE", "calls_ok": 0, "calls_fail": 0, "rate_limits": 0, "auth_errors": 0,
        "last_used": 0.0, "last_slot_call_ts": 0.0, "last_ok": 0.0, "last_err": "",
        "cooldown_until": 0.0, "cooldown_reason": "",
        "hour_calls": [],
        "day_key": _today_ist(),
        "day_calls": 0,
        "streak_calls": 0,
        "rest_until": 0.0,
    })
    st["slot"], st["env"], st["masked"] = item["slot"], item["env"], item["masked"]
    st["source_kind"] = item.get("source_kind", "env")
    return st


def _prune_account_usage(st: Dict[str, Any], now: float) -> Tuple[int, int]:
    cutoff = now - 3600.0
    hc = [t for t in st.get("hour_calls", []) if t > cutoff]
    st["hour_calls"] = hc
    today = _today_ist(now)
    if st.get("day_key") != today:
        st["day_key"] = today
        st["day_calls"] = 0
        st["streak_calls"] = 0
    return len(hc), int(st.get("day_calls", 0))


def _account_block_info(uid: str, st: Dict[str, Any], now: float, force: bool = False) -> Tuple[str, float, str]:
    """
    Returns (state_kind, wait_until_ts, reason_str):
      - "READY"    : ready immediately
      - "PACING"   : healthy account in brief load-balancing rest (soft — fallback allowed if needed!)
      - "COOLDOWN" : hard rate-limit / error cooldown
      - "DEAD"     : expired / checkpointed cookie (2h backoff)
    """
    _prune_account_usage(st, now)

    cd_until, is_hard = FB_COOLDOWN.get(uid, (0.0, False))
    if cd_until > now and (is_hard or not force):
        kind = "DEAD" if st.get("status") == "DEAD" else ("ERROR" if st.get("status") == "ERROR" else "COOLDOWN")
        return kind, cd_until, st.get("cooldown_reason", "Cooldown active")

    rest_until = float(st.get("rest_until", 0.0))
    if rest_until > now and not force:
        return "PACING", rest_until, f"Load-balance rest ({int(rest_until - now)}s)"

    h_cnt, _ = _prune_account_usage(st, now)
    if h_cnt >= FB_SOFT_HOURLY_PER_COOKIE and not force:
        oldest_h = min(st.get("hour_calls") or [now])
        until_h = oldest_h + 3600.0
        return "PACING", until_h, f"Human hourly pacing ({h_cnt}/{FB_SOFT_HOURLY_PER_COOKIE} hr)"

    next_ok_ts = float(st.get("next_human_ts", 0.0))
    if next_ok_ts > now and not force:
        return "PACING", next_ok_ts, f"Human reading pause ({int(next_ok_ts - now)}s)"

    last_slot = float(st.get("last_slot_call_ts", 0.0))
    if last_slot > 0 and (now - last_slot) < FB_ACCOUNT_MIN_REST_S and not force:
        until = last_slot + FB_ACCOUNT_MIN_REST_S
        return "PACING", until, f"Multi-ID human spacing ({int(until - now)}s)"

    return "READY", 0.0, ""


def _pick_best_accounts(pool: List[Dict[str, Any]], now: float, force: bool = False) -> Tuple[List[int], str]:
    """
    Distributes load evenly across ALL healthy FB accounts (LRU + lowest hourly/daily count).
    If all healthy accounts are only in brief PACING rest (e.g. only 1 healthy ID), picks the least-recently-used one
    so feed/search never stalls unnecessarily!
    """
    ready: List[Tuple[int, int, float, float, int]] = []
    pacing: List[Tuple[int, int, float, float, int]] = []
    earliest_hard = 0.0
    earliest_reason = ""

    for idx, item in enumerate(pool):
        uid = item["c_user"]
        st = _fb_stat(item)
        kind, wait_until, reason = _account_block_info(uid, st, now, force=force)
        h_cnt, d_cnt = _prune_account_usage(st, now)
        last_slot = float(st.get("last_slot_call_ts", 0.0))
        if kind == "READY":
            ready.append((h_cnt, d_cnt, last_slot, random.random(), idx))
        elif kind == "PACING":
            pacing.append((h_cnt, d_cnt, last_slot, random.random(), idx))
        elif wait_until > now:
            if earliest_hard == 0.0 or wait_until < earliest_hard:
                earliest_hard = wait_until
                earliest_reason = reason

    if ready:
        ready.sort(key=lambda t: (t[0], t[1], t[2], t[3]))
        return [t[4] for t in ready], ""
    if pacing:
        pacing.sort(key=lambda t: (t[2], t[0], t[1], t[3]))
        return [t[4] for t in pacing], ""

    rem = max(1, int(earliest_hard - now)) if earliest_hard > now else 60
    return [], f"All {len(pool)} FB accounts unavailable ({earliest_reason or 'expired/cooldown'}, next retry in {rem}s)."


def _mark_fb_ok(item: Dict[str, Any]):
    now = time.time()
    uid = item["c_user"]
    FB_COOLDOWN.pop(uid, None)
    for _ck in [k for k in list(_FB_CTX_CACHE) if uid[-6:] in k]:
        _FB_CTX_CACHE.pop(_ck, None)
    st = _fb_stat(item)
    _prune_account_usage(st, now)
    st["calls_ok"] = int(st.get("calls_ok", 0)) + 1
    st["last_used"] = now
    st["last_slot_call_ts"] = now
    st["last_ok"] = now
    st["last_err"] = ""
    st["hour_calls"].append(now)
    st["day_calls"] = int(st.get("day_calls", 0)) + 1
    st["streak_calls"] = int(st.get("streak_calls", 0)) + 1
    st["next_human_ts"] = now + random.uniform(FB_ACCOUNT_MIN_REST_S, FB_ACCOUNT_MAX_REST_S)

    if st["streak_calls"] >= FB_REST_AFTER_CALLS:
        rest_s = random.randint(FB_REST_WINDOW_MIN_S, FB_REST_WINDOW_MAX_S)
        st["streak_calls"] = 0
        st["rest_until"] = now + rest_s
        st["status"] = "ACTIVE"
        st["cooldown_until"] = 0.0
        st["cooldown_reason"] = f"Breather rest ({rest_s}s)"
    else:
        st["rest_until"] = 0.0
        st["status"] = "ACTIVE"
        st["cooldown_until"] = 0.0
        st["cooldown_reason"] = ""


def _mark_fb_fail(item: Dict[str, Any], err: Any) -> str:
    global FB_GLOBAL_PAUSE_UNTIL
    now = time.time()
    uid = item["c_user"]
    if isinstance(err, (asyncio.TimeoutError, TimeoutError)):
        msg = "Timeout (>26s on Render IP) — auto-fallback to Crawler active"
        for _ck in [k for k in list(_FB_CTX_CACHE) if uid[-6:] in k]:
            _FB_CTX_CACHE.pop(_ck, None)
    else:
        msg = (str(err) or repr(err)).strip()
    low = msg.lower()

    is_checkpoint = any(k in low for k in (
        "checkpoint", "login", "unauthorized", "401", "suspended", "disabled",
        "not logged in", "invalid cookie", "expired", "session", "two-factor", "2fa",
    ))
    is_rl = (not is_checkpoint) and any(k in low for k in (
        "429", "rate limit", "rate-limit", "too many", "temporarily blocked",
        "slow down", "try again later", "1675004", "368", "spam",
    ))

    st = _fb_stat(item)
    _prune_account_usage(st, now)
    st["calls_fail"] = int(st.get("calls_fail", 0)) + 1
    st["last_used"] = now
    st["last_slot_call_ts"] = now
    st["last_err"] = msg[:160]
    st["streak_calls"] = 0

    if is_checkpoint:
        for _ck in [k for k in list(_FB_CTX_CACHE) if uid[-6:] in k]:
            _FB_CTX_CACHE.pop(_ck, None)
        cd = 7200  # 2h backoff — Super Admin can replace cookie live from UI anytime
        st["auth_errors"] = int(st.get("auth_errors", 0)) + 1
        st["status"] = "DEAD"
        st["cooldown_until"] = now + cd
        st["cooldown_reason"] = "Cookie expired / Checkpoint (replace via UI)"
        FB_COOLDOWN[uid] = (now + cd, True)
        return "checkpoint"
    if is_rl:
        cd = random.randint(1500, 2100)  # 25–35m randomized cooldown
        FB_GLOBAL_PAUSE_UNTIL = max(FB_GLOBAL_PAUSE_UNTIL, now + random.randint(60, 100))
        st["rate_limits"] = int(st.get("rate_limits", 0)) + 1
        st["status"] = "COOLDOWN"
        st["cooldown_until"] = now + cd
        st["cooldown_reason"] = f"FB Rate Limit ({cd // 60}m cooldown)"
        FB_COOLDOWN[uid] = (now + cd, True)
        return "rate_limit"

    cd = random.randint(60, 110)
    st["status"] = "ERROR"
    st["cooldown_until"] = now + cd
    st["cooldown_reason"] = f"Temp error ({cd}s retry)"
    FB_COOLDOWN[uid] = (now + cd, False)
    return "temp"


async def _pace_fb_call():
    """Human-like organic think-time pacing (triangular jitter + natural browsing breaks)."""
    global FB_LAST_CALL_TS, FB_CALL_LOCK, FB_SESSION_CALLS_SINCE_BREAK, FB_NEXT_BREAK_AT
    if FB_CALL_LOCK is None:
        FB_CALL_LOCK = asyncio.Lock()
    async with FB_CALL_LOCK:
        mode_gap = (FB_MIN_CALL_GAP + FB_MAX_CALL_GAP) * 0.45
        target_gap = random.triangular(FB_MIN_CALL_GAP, FB_MAX_CALL_GAP, mode_gap)
        if FB_SESSION_CALLS_SINCE_BREAK >= FB_NEXT_BREAK_AT:
            target_gap += random.uniform(10.0, 22.0)
            FB_SESSION_CALLS_SINCE_BREAK = 0
            FB_NEXT_BREAK_AT = random.randint(3, 6)
        elapsed = time.time() - FB_LAST_CALL_TS if FB_LAST_CALL_TS > 0 else target_gap
        wait = target_gap - elapsed
        if wait > 0:
            await asyncio.sleep(wait)
        FB_LAST_CALL_TS = time.time()
        FB_SESSION_CALLS_SINCE_BREAK += 1


def _extract_attr(obj: Any, *names: str, default: Any = "") -> Any:
    for nm in names:
        if isinstance(obj, dict) and nm in obj and obj[nm] is not None:
            return obj[nm]
        if hasattr(obj, nm):
            v = getattr(obj, nm, None)
            if v is not None:
                return v
    return default


def _extract_attachment_text(raw: Any) -> str:
    """Pulls full text/title/description from shared attachments or video captions on FB posts."""
    atts = _extract_attr(raw, "attachments", "attachment", "media", "shared_post", default=None)
    if not atts:
        return ""
    if not isinstance(atts, list):
        atts = [atts]
    parts: List[str] = []
    for a in atts[:3]:
        if a is None:
            continue
        for fn in ("text", "message", "title", "description", "caption", "name"):
            v = _extract_attr(a, fn, default="")
            if isinstance(v, dict):
                v = v.get("text") or v.get("title") or ""
            s = str(v or "").strip()
            if len(s) >= 8 and s not in parts:
                parts.append(s)
    return " — ".join(parts)


def _extract_post_record(raw: Any) -> Optional[Dict[str, Any]]:
    """Extracts FULL post text, author, timestamp, URL, and engagement from facebook-gql-scraper objects."""
    if raw is None:
        return None
    main_text = ""
    for fn in ("message", "text", "caption", "body", "description", "story", "title"):
        v = _extract_attr(raw, fn, default="")
        if isinstance(v, dict):
            v = v.get("text") or ""
        s = str(v or "").strip()
        if len(s) > len(main_text):
            main_text = s

    att_text = _extract_attachment_text(raw)
    if att_text and att_text[:30].lower() not in main_text.lower():
        text = f"{main_text} — {att_text}".strip(" —") if main_text else att_text
    else:
        text = main_text
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) < 8:
        return None

    pid = str(_extract_attr(raw, "post_id", "id", "fbid", "feedback_id", default="") or "").strip()
    url = str(_extract_attr(raw, "permalink_url", "url", "post_url", "permalink", "link", default="") or "").strip()
    if not url and pid:
        url = f"https://www.facebook.com/{pid}"

    author_raw = _extract_attr(raw, "owner", "author", "author_name", "actor", "user", "page_name", "display_name", "name", default="Facebook")
    if isinstance(author_raw, dict):
        author = str(author_raw.get("display_name") or author_raw.get("name") or author_raw.get("username") or "Facebook")
    elif hasattr(author_raw, "display_name") or hasattr(author_raw, "name"):
        author = str(getattr(author_raw, "display_name", "") or getattr(author_raw, "name", "") or getattr(author_raw, "username", "") or "Facebook")
    else:
        author = str(author_raw or "Facebook")

    ts_raw = _extract_attr(raw, "creation_time", "created_time", "timestamp", "published_at", "time", "date", default=None)
    likes_raw = _extract_attr(raw, "reactions_count", "reaction_count", "likes", "like_count", default=0)
    shares_raw = _extract_attr(raw, "shares_count", "share_count", "shares", "comments_count", "comment_count", default=0)

    def _safe_int(v: Any) -> int:
        if isinstance(v, (int, float)):
            return max(0, int(v))
        if isinstance(v, dict):
            return max(0, int(v.get("count") or v.get("total_count") or 0))
        try:
            return max(0, int(re.sub(r"\D+", "", str(v)) or 0))
        except Exception:
            return 0

    def _collect_imgs(obj: Any, out: List[str], depth: int = 0):
        if obj is None or depth > 3 or len(out) >= 4:
            return
        if isinstance(obj, str):
            s_u = obj.strip()
            if s_u.startswith("http") and any(x in s_u.lower() for x in ("fbcdn.net", "scontent", ".jpg", ".jpeg", ".png", ".webp", "lookaside")):
                if not any(b in s_u.lower() for b in ("emoji.php", "rsrc.php", "/images/icons/", "static.xx.fbcdn")):
                    if s_u not in out:
                        out.append(s_u)
            return
        if isinstance(obj, list):
            for el in obj[:6]:
                _collect_imgs(el, out, depth + 1)
            return
        for key in ("full_picture", "image_url", "photo_url", "thumbnail_url", "thumbnail", "picture", "image", "photo", "uri", "src", "media_url", "images", "media", "attachments", "attachment", "photos"):
            val = _extract_attr(obj, key, default=None)
            if val is not None:
                _collect_imgs(val, out, depth + 1)

    media_urls: List[str] = []
    _collect_imgs(raw, media_urls, 0)
    author_avatar = ""
    if author_raw is not None:
        av_list: List[str] = []
        for avk in ("profile_pic", "profile_picture", "avatar", "picture", "photo", "uri", "url"):
            av_v = _extract_attr(author_raw, avk, default=None)
            if av_v is not None:
                _collect_imgs(av_v, av_list, 1)
        if av_list:
            author_avatar = av_list[0]

    return {
        "pid": pid or hashlib.md5((url or text[:80]).encode("utf-8")).hexdigest()[:16],
        "author": author[:80],
        "text": text[:4000],
        "url": url,
        "ts_raw": ts_raw,
        "likes": _safe_int(likes_raw),
        "shares": _safe_int(shares_raw),
        "image_url": media_urls[0] if media_urls else "",
        "media_urls": media_urls[:4],
        "author_avatar": author_avatar,
    }


def _get_or_create_ctx(cookies_file: Optional[str], uid: str = ""):
    ckey = cookies_file or "__anon__"
    ctx = _FB_CTX_CACHE.get(ckey)
    if ctx is None:
        ctx = _fgs.FacebookContext(cookies_file=cookies_file, quiet=True) if cookies_file else _fgs.FacebookContext(quiet=True)
        prof = _human_profile_for_uid(uid or ckey)
        for attr in ("session", "_session", "client", "_client"):
            sess = getattr(ctx, attr, None)
            hdrs = getattr(sess, "headers", None) if sess is not None else None
            if hdrs is not None and hasattr(hdrs, "__setitem__"):
                try:
                    hdrs["User-Agent"] = prof["ua"]
                    hdrs["Accept-Language"] = prof["lang"]
                except Exception:
                    pass
        _FB_CTX_CACHE[ckey] = ctx
        if len(_FB_CTX_CACHE) > 30:
            _FB_CTX_CACHE.pop(next(iter(_FB_CTX_CACHE)), None)
    return ctx


def _sync_gql_search(cookies_file: Optional[str], query: str, scope: str, max_items: int, soft_budget_s: float = 26.0, uid: str = "") -> List[Dict[str, Any]]:
    """
    Blocking call executed inside asyncio.to_thread.
    Reuses FacebookContext per cookie (saves ~10s handshake per call) and stops cleanly at
    soft_budget_s so any already-collected posts are returned instead of throwing TimeoutError!
    """
    if not FGS_INSTALLED or _fgs is None:
        raise RuntimeError(f"facebook-gql-scraper not installed ({FGS_IMPORT_ERR})")

    deadline = time.monotonic() + max(10.0, soft_budget_s)
    ctx = _get_or_create_ctx(cookies_file, uid=uid)
    engine = _fgs.SearchEngine(ctx)

    filter_map = {"all": "post", "posts": "post", "groups": "group", "reels": "video"}
    ftype = filter_map.get(scope, "post")

    iterator = None
    gen = getattr(engine, "general", None)
    if gen is not None and hasattr(gen, "search"):
        try:
            iterator = gen.search(query, filter_type=ftype)
        except TypeError:
            iterator = gen.search(query)
    elif hasattr(engine, "posts") and hasattr(engine.posts, "search"):
        iterator = engine.posts.search(query)
    elif hasattr(engine, "search"):
        iterator = engine.search(query)
    else:
        raise RuntimeError("Unsupported facebook-gql-scraper SearchEngine version")

    rows: List[Dict[str, Any]] = []
    if iterator is None:
        return rows

    eff_limit = min(14, max(5, max_items))
    for raw_item in iterator:
        rec = _extract_post_record(raw_item)
        if rec:
            rows.append(rec)
        if len(rows) >= eff_limit or time.monotonic() >= deadline:
            break
    return rows


async def search_fb_gql(
    query: str,
    scope: str = "all",
    rajasthan_only: bool = True,
    max_items: int = FB_MAX_ITEMS_PER_QUERY,
    force: bool = False,
    ttl_override: Optional[int] = None,
    build_item_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    parse_ts_fn: Optional[Callable[[Any], Optional[float]]] = None,
    health_ok_fn: Optional[Callable[[str, int], None]] = None,
    health_fail_fn: Optional[Callable[[str, Any], None]] = None,
    allow_backup: bool = False,
) -> Tuple[List[Dict[str, Any]], str]:
    """
    Safe, jitter-paced, multi-ID LRU load-balanced Facebook GraphQL keyword search.
    Returns (items, error_message).
    """
    q_clean = re.sub(r"\s+", " ", (query or "").strip())[:90]
    if len(q_clean) < 2:
        return [], ""

    _pinfo = _pause_info()
    _fb_mode = str(_pinfo.get("fb_mode") or ("paused" if _pinfo.get("fb_paused") else "active")).lower()
    if is_fb_gql_paused() and not (allow_backup and _fb_mode == "backup"):
        return [], "FB cookies are in Standby/Paused mode (using cookie-free FB engines)."
    if not FGS_INSTALLED:
        return [], "facebook-gql-scraper package is not installed yet (add it to requirements.txt)."

    q_eff = f"{q_clean} Rajasthan" if (rajasthan_only and "rajasthan" not in q_clean.lower() and "राजस्थान" not in q_clean) else q_clean
    cache_key = f"fbgql:{scope}:{q_eff.lower()}"
    ttl = max(120, int(ttl_override)) if ttl_override else FB_GQL_CACHE_TTL
    now = time.time()

    if not force:
        ent = FB_QUERY_CACHE.get(cache_key)
        if ent and (now - float(ent.get("ts", 0))) < ttl:
            return list(ent.get("items") or []), ""

    qlock = FB_QUERY_LOCKS.setdefault(cache_key, asyncio.Lock())
    async with qlock:
        if not force:
            ent2 = FB_QUERY_CACHE.get(cache_key)
            if ent2 and (time.time() - float(ent2.get("ts", 0))) < ttl:
                return list(ent2.get("items") or []), ""

        if FB_GLOBAL_PAUSE_UNTIL > time.time():
            rem = int(FB_GLOBAL_PAUSE_UNTIL - time.time())
            return [], f"FB anti-block temporary pause ({rem}s remaining)"

        pool = get_fb_cookie_pool()
        if not pool and not FB_ALLOW_ANON:
            return [], "No FB cookies configured (add live cookie in FB Pool or Render Env)."

        raw_records: List[Dict[str, Any]] = []
        last_err = ""
        used_ok = False

        if pool:
            candidate_idxs, pool_msg = _pick_best_accounts(pool, time.time(), force=force)
            if not candidate_idxs:
                if health_fail_fn:
                    health_fail_fn("FB GraphQL", pool_msg)
                return [], pool_msg

            for idx in candidate_idxs[:2]:
                slot_item = pool[idx]
                try:
                    await _pace_fb_call()
                    cpath = _write_slot_cookie_file(slot_item)
                    raw_records = await asyncio.wait_for(
                        asyncio.to_thread(_sync_gql_search, cpath, q_eff, scope, max_items, 26.0, slot_item['c_user']),
                        timeout=36,
                    )
                    _mark_fb_ok(slot_item)
                    used_ok = True
                    break
                except Exception as e:
                    last_err = str(e)[:150]
                    kind = _mark_fb_fail(slot_item, e)
                    if kind == "rate_limit":
                        break
        elif FB_ALLOW_ANON:
            try:
                await _pace_fb_call()
                raw_records = await asyncio.wait_for(
                    asyncio.to_thread(_sync_gql_search, None, q_eff, scope, max_items),
                    timeout=20,
                )
                used_ok = True
            except Exception as e:
                last_err = str(e)[:150]

        if not used_ok:
            if health_fail_fn:
                health_fail_fn("FB GraphQL", last_err or "All FB cookies unavailable")
            return [], last_err or "All FB accounts are currently cooling down or expired."

        out_items: List[Dict[str, Any]] = []
        _cmp_rx = re.compile(r"(?:^|[\s·•,|\-—(])(\d{1,2})\s*(m|min|mins|h|hr|hrs|d|w)(?=[\s·•,|\-—).]|$)", re.I)
        for rec in raw_records:
            if is_fb_page_description_junk(rec.get("text", ""), rec.get("url", "")):
                continue
            ts_val = parse_ts_fn(rec["ts_raw"]) if parse_ts_fn else None
            if ts_val is None:
                m_c = _cmp_rx.search((rec.get("text") or "")[:320])
                if m_c:
                    n_v = int(m_c.group(1))
                    u_v = m_c.group(2).lower()
                    now_f = time.time()
                    if u_v in ("m", "min", "mins") and 1 <= n_v <= 59:
                        ts_val = now_f - n_v * 60
                    elif u_v in ("h", "hr", "hrs") and 1 <= n_v <= 48:
                        ts_val = now_f - n_v * 3600
                    elif u_v == "d" and 1 <= n_v <= 30:
                        ts_val = now_f - n_v * 86400
                    elif u_v == "w" and 1 <= n_v <= 8:
                        ts_val = now_f - n_v * 7 * 86400
            # STRICT DATE VERIFICATION: NEVER emit undated ('Date unverified') FB posts!
            if ts_val is None:
                continue
            if build_item_fn:
                it = build_item_fn(
                    id_=f"fbgql_{rec['pid']}",
                    source="FACEBOOK",
                    author=rec["author"],
                    text=rec["text"],
                    url=rec["url"],
                    ts=ts_val,
                    likes=rec["likes"],
                    retweets=rec["shares"],
                )
                it["fb_kind"] = "gql"
                if rec.get("image_url"):
                    it["image_url"] = rec["image_url"]
                if rec.get("media_urls"):
                    it["media_urls"] = rec["media_urls"]
                if rec.get("author_avatar"):
                    it["author_avatar"] = rec["author_avatar"]
                if "/groups/" in (rec["url"] or "").lower():
                    it["fb_sub"] = "group"
                elif any(x in (rec["url"] or "").lower() for x in ("/reel/", "/watch", "/videos/")):
                    it["fb_sub"] = "reel"
                else:
                    it["fb_sub"] = "post"
                out_items.append(it)
            else:
                out_items.append(rec)

        FB_QUERY_CACHE[cache_key] = {"ts": time.time(), "items": out_items}
        if len(FB_QUERY_CACHE) > 150:
            for old_k in sorted(FB_QUERY_CACHE, key=lambda k: FB_QUERY_CACHE[k]["ts"])[:35]:
                FB_QUERY_CACHE.pop(old_k, None)
        if health_ok_fn:
            health_ok_fn("FB GraphQL", len(out_items))
        return out_items, ""


def reset_fb_pool() -> Dict[str, Any]:
    global FB_GLOBAL_PAUSE_UNTIL, FB_SESSION_CALLS_SINCE_BREAK
    FB_GLOBAL_PAUSE_UNTIL = 0.0
    FB_SESSION_CALLS_SINCE_BREAK = 0
    FB_COOLDOWN.clear()
    _FB_CTX_CACHE.clear()
    for st in FB_POOL_STATS.values():
        st["cooldown_until"] = 0.0
        st["cooldown_reason"] = ""
        st["rest_until"] = 0.0
        st["last_slot_call_ts"] = 0.0
        st["streak_calls"] = 0
        st["hour_calls"] = []
        if st.get("status") in ("COOLDOWN", "ERROR", "DEAD"):
            st["status"] = "IDLE"
    return get_fb_pool_report()


async def test_fb_pool() -> Tuple[bool, str, Dict[str, Any]]:
    """Tests configured FB cookie slots ONE-BY-ONE with jitter pacing (stops immediately on rate-limit)."""
    global FB_GLOBAL_PAUSE_UNTIL
    if not FGS_INSTALLED:
        return False, "facebook-gql-scraper is not installed. Add facebook-gql-scraper to requirements.txt.", get_fb_pool_report()
    pool = get_fb_cookie_pool()
    if not pool:
        return False, "No FB cookies configured. Add live cookie in FB Pool or Render Environment.", get_fb_pool_report()

    FB_GLOBAL_PAUSE_UNTIL = 0.0
    rl_hit = False
    for slot_item in pool:
        st = _fb_stat(slot_item)
        st["last_used"] = time.time()
        try:
            await _pace_fb_call()
            cpath = _write_slot_cookie_file(slot_item)
            await asyncio.wait_for(
                asyncio.to_thread(_sync_gql_search, cpath, "Rajasthan", "posts", 3, 22.0),
                timeout=32,
            )
            _mark_fb_ok(slot_item)
        except Exception as e:
            kind = _mark_fb_fail(slot_item, e)
            if kind == "rate_limit":
                rl_hit = True
                break

    rep = get_fb_pool_report()
    msg = (
        "Facebook rate-limit detected — stopped testing to protect remaining accounts."
        if rl_hit else f"FB cookie test complete: {rep['working']}/{rep['total']} active."
    )
    return (not rl_hit and rep["working"] > 0), msg, rep


def get_fb_pool_report() -> Dict[str, Any]:
    pool = get_fb_cookie_pool()
    now = time.time()
    pinfo = _pause_info()
    gp_rem = max(0, int(FB_GLOBAL_PAUSE_UNTIL - now))
    rows: List[Dict[str, Any]] = []
    working = cooling = temp_err = dead = 0
    total_ok = total_fail = total_rl = 0
    earliest_cd = FB_GLOBAL_PAUSE_UNTIL if gp_rem > 0 else 0.0

    for item in pool:
        uid = item["c_user"]
        st = _fb_stat(item)
        h_cnt, d_cnt = _prune_account_usage(st, now)
        kind, wait_until, block_reason = _account_block_info(uid, st, now, force=False)

        rem = max(0, int(wait_until - now)) if wait_until > now else 0
        if kind == "DEAD":
            eff_status = "DEAD"
            dead += 1
        elif kind == "COOLDOWN":
            eff_status = "COOLDOWN"
            cooling += 1
            if wait_until > now and (earliest_cd == 0.0 or wait_until < earliest_cd):
                earliest_cd = wait_until
        elif kind == "ERROR":
            eff_status = "ERROR"
            temp_err += 1
            if wait_until > now and (earliest_cd == 0.0 or wait_until < earliest_cd):
                earliest_cd = wait_until
        elif kind == "PACING":
            eff_status = "PACING"
            working += 1  # Healthy account just taking a brief 12s load-balance breather!
        else:
            eff_status = "ACTIVE" if st.get("calls_ok", 0) > 0 else "IDLE"
            working += 1

        total_ok += int(st.get("calls_ok", 0))
        total_fail += int(st.get("calls_fail", 0))
        total_rl += int(st.get("rate_limits", 0))

        usage_note = f"Load: {h_cnt}/hr · {d_cnt}/day (Auto-distributed)"
        reason_display = block_reason if rem > 0 else ""
        err_or_usage = st.get("last_err") or (f"{reason_display} · {usage_note}" if reason_display else usage_note)

        rows.append({
            "slot": item["slot"],
            "env": item["env"],
            "source_kind": item.get("source_kind", "env"),
            "removable": item.get("source_kind") == "ui",
            "c_user_ref": uid if item.get("source_kind") == "ui" else "",
            "masked": item["masked"],
            "status": eff_status,
            "cooldown_remaining_s": rem,
            "refresh_at_ist": datetime.fromtimestamp(wait_until, tz=IST).strftime("%I:%M:%S %p") if rem > 0 else "Ready Now",
            "cooldown_reason": reason_display,
            "calls_ok": int(st.get("calls_ok", 0)),
            "calls_fail": int(st.get("calls_fail", 0)),
            "rate_limits": int(st.get("rate_limits", 0)),
            "auth_errors": int(st.get("auth_errors", 0)),
            "calls_this_hour": h_cnt,
            "calls_today": d_cnt,
            "last_used_str": _fmt_ist(st.get("last_used", 0)),
            "last_ok_str": _fmt_ist(st.get("last_ok", 0)),
            "last_err": err_or_usage,
        })

    tot_calls = total_ok + total_fail
    next_cd_s = max(0, int(earliest_cd - now)) if earliest_cd > now else 0
    next_auto_s = max(0, int(NEXT_AUTO_FEED_TS - now)) if NEXT_AUTO_FEED_TS > now else 0
    return {
        "server_time": now,
        "installed": FGS_INSTALLED,
        "import_error": FGS_IMPORT_ERR,
        "total": len(pool),
        "working": working,
        "cooling_down": cooling,
        "temp_error": temp_err,
        "dead": dead,
        "global_pause_s": gp_rem,
        "total_ok": total_ok,
        "total_fail": total_fail,
        "total_429": total_rl,
        "success_rate_pct": round((total_ok / tot_calls) * 100, 1) if tot_calls else 100.0,
        "next_cookie_refresh_s": next_cd_s,
        "next_cookie_refresh_ist": datetime.fromtimestamp(earliest_cd, tz=IST).strftime("%I:%M:%S %p IST") if earliest_cd > now else "All Ready",
        "min_gap_s": f"{FB_MIN_CALL_GAP:.0f}-{FB_MAX_CALL_GAP:.0f}",
        "auto_refresh_min": 10,
        "last_auto_feed_ist": _fmt_ist(LAST_AUTO_FEED_TS),
        "next_auto_feed_s": next_auto_s,
        "cache_entries": len(FB_QUERY_CACHE),
        "fb_mode": str(pinfo.get("fb_mode") or ("paused" if pinfo.get("fb_paused") else "active")),
        "fb_paused": bool(pinfo.get("fb_paused", False)),
        "fb_paused_by": str(pinfo.get("fb_paused_by") or ""),
        "fb_paused_at_ist": _fmt_ist(float(pinfo.get("fb_paused_at") or 0.0)),
        "cookies": rows,
    }


_FB_NEWS_POL_RX = re.compile(
    r"(?:bjp|congress|inc|cm\b|chief\s*minister|mla\b|mp\b|minister|govt|government|sarkar|"
    r"election|poll|vidhan\s*sabha|assembly|parliament|budget|scheme|yojana|police|crime|"
    r"protest|dharna|strike|scam|paper\s*leak|rpsc|reet|rssb|court|high\s*court|collector|"
    r"jda|municipal|nagar\s*nigam|panchayat|news|breaking|headline|report|cabinet|bhajanlal|"
    r"gehlot|pilot|dotasra|vasundhara|diya\s*kumari|kirodi|beniwal|jully|dipr|rajcmo|"
    r"भाजपा|बीजेपी|कांग्रेस|सरकार|मुख्यमंत्री|सीएम|विधायक|सांसद|मंत्री|चुनाव|विधानसभा|"
    r"बजट|योजना|पुलिस|अपराध|धरना|प्रदर्शन|हड़ताल|पेपर\s*लीक|घोटाला|भ्रष्टाचार|कोर्ट|"
    r"हाईकोर्ट|कलेक्टर|नगर\s*निगम|पंचायत|समाचार|खबर|ब्रेकिंग|रिपोर्ट|कैबिनेट|भजनलाल|"
    r"गहलोत|पायलट|डोटासरा|वसुंधरा|दिया\s*कुमारी|किरोड़ी|बेनीवाल|जूली)",
    re.I,
)
_FB_JUNK_RX = re.compile(
    r"(?:for\s*sale|buy\s*now|dm\s*for\s*price|whatsapp\s*\+?91|flat\s*for\s*rent|pg\s*available|"
    r"job\s*vacancy\s*work\s*from\s*home|online\s*earning|loan\s*approved|satta|dream11|"
    r"good\s*morning\s*friends|happy\s*birthday\s*dear|marriage\s*bureau|coaching\s*admission|"
    r"salon|boutique|bakery|catering|discount\s*offer|reels\s*viral\s*comedy|funny\s*video)",
    re.I,
)


def is_political_or_news_fb(text: str, author: str = "") -> bool:
    """Returns True only if FB post looks like genuine political, governance, civic, or news content."""
    hay = f"{author or ''} {text or ''}".strip()
    if len(hay) < 12:
        return False
    if _FB_JUNK_RX.search(hay) and not _FB_NEWS_POL_RX.search(hay):
        return False
    return bool(_FB_NEWS_POL_RX.search(hay))


_FB_MAJOR_RJ_GEO_RX = re.compile(
    r"(?:rajasthan|jaipur|jodhpur|udaipur|kota|ajmer|bikaner|bharatpur|alwar|sikar|barmer|nagaur|"
    r"bhilwara|jhunjhunu|churu|pali|tonk|dausa|karauli|dholpur|banswara|chittorgarh|jhalawar|"
    r"ganganagar|hanumangarh|sawai\s*madhopur|deeg|beawar|balotra|phalodi|salumbar|marwar|mewar|hadoti|shekhawati|"
    r"rajcmo|dipr|rpsc|rssb|reet|jda|ercp|bhajanlal|gehlot|pilot|dotasra|vasundhara|diya\s*kumari|bairwa|"
    r"kirodi|beniwal|jully|dilawar|madan\s*rathore|shekhawat|rajkumar\s*roat|ravindra\s*bhati|om\s*birla|"
    r"राजस्थान|जयपुर|जोधपुर|उदयपुर|कोटा|अजमेर|बीकानेर|भरतपुर|अलवर|सीकर|बाड़मेर|नागौर|भीलवाड़ा|झुंझुनू|"
    r"भजनलाल|गहलोत|पायलट|डोटासरा|वसुंधरा|दिया\s*कुमारी|दीया\s*कुमारी|बैरवा|किरोड़ी|बेनीवाल|जूली|दिलावर|रोत)",
    re.I,
)
_FB_MAJOR_POL_RX = re.compile(
    r"(?:bjp|congress|inc|rlp|bap|chief\s*minister|cm|deputy\s*cm|cabinet|vidhan\s*sabha|assembly|"
    r"parliament|mla|mp|minister|govt|government|sarkar|election|bypoll|panchayat|municipal|rally|"
    r"protest|dharna|strike|budget|yojana|scheme|inaugurat|foundation\s*stone|paper\s*leak|rpsc|reet|acb|"
    r"scam|corruption|transfer|collector|police|high\s*court|rajcmo|dipr|bhajanlal|gehlot|pilot|dotasra|"
    r"vasundhara|diya\s*kumari|kirodi|beniwal|jully|dilawar|bairwa|shekhawat|om\s*birla|ravindra\s*bhati|"
    r"भाजपा|बीजेपी|कांग्रेस|रालोपा|मुख्यमंत्री|सीएम|उपमुख्यमंत्री|कैबिनेट|मंत्रिमंडल|विधानसभा|विधायक|सांसद|"
    r"मंत्री|सरकार|चुनाव|उपचुनाव|रैली|जनसभा|धरना|प्रदर्शन|आंदोलन|बजट|योजना|लोकार्पण|शिलान्यास|उद्घाटन|"
    r"पेपर\s*लीक|घोटाला|भ्रष्टाचार|एसीबी|तबादला|प्रशासन|भजनलाल|गहलोत|पायलट|डोटासरा|वसुंधरा|दिया\s*कुमारी|"
    r"दीया\s*कुमारी|किरोड़ी|बेनीवाल|जूली|दिलावर|बैरवा)",
    re.I,
)
_FB_CURATED_POL_SLUGS = (
    "rajcmo", "bhajanlal", "bjp4rajasthan", "incrajasthan", "ashokgehlot", "sachinpilot",
    "govinddotasra", "kumaridiya", "vasundhara", "kirodilal", "tikaramjully", "hanumanbeniwal",
    "drprembairwa", "madandilawar", "madanrrathore", "zeerajasthan", "firstindianews",
    "dainikbhaskar", "rajasthanpatrika", "news18rajasthan", "diprrajasthan",
)


def is_major_rajasthan_political_fb(text: str, author: str = "", url: str = "") -> bool:
    """Strict high-signal filter for Major Rajasthan Political Activity (used by 1-hour FB Visual Political section)."""
    hay = f"{author or ''} {text or ''}".strip()
    if len(hay) < 18:
        return False
    if _FB_JUNK_RX.search(hay):
        return False
    low_src = f"{author or ''} {url or ''}".lower()
    is_curated = any(sl in low_src for sl in _FB_CURATED_POL_SLUGS)
    has_pol = bool(_FB_MAJOR_POL_RX.search(hay))
    has_geo = bool(_FB_MAJOR_RJ_GEO_RX.search(hay)) or is_curated
    if is_curated and (has_pol or len(text or "") >= 35):
        return True
    return has_pol and has_geo


_FB_PAGE_BIO_RX = re.compile(
    r"(?:"
    r"\d[\d,\.]*\s*(?:likes?|followers?|talking about this|were here)|"
    r"official\s+(?:facebook\s+)?page\s+of|"
    r"log\s*in\s*or\s*sign\s*up\s*to\s*view|"
    r"see\s+posts,\s+photos\s+and\s+more\s+on\s+facebook|"
    r"join\s+facebook\s+to\s+connect|"
    r"create\s+an\s+account\s+or\s+log\s+in\s+to\s+facebook|"
    r"welcome\s+to\s+the\s+official\s+(?:page|facebook)|"
    r"bharatiya\s+janata\s+party\s+rajasthan\.?\s*official"
    r")",
    re.I,
)


def is_fb_page_description_junk(text: str, url: str = "") -> bool:
    """Returns True if text/url is a static Facebook page bio/login boilerplate instead of a real post."""
    t = (text or "").strip()
    u = (url or "").strip().lower()
    if len(t) < 16:
        return True
    if _FB_PAGE_BIO_RX.search(t):
        return True
    if u and "facebook.com" in u:
        has_post_marker = any(
            mk in u
            for mk in ("/posts/", "/permalink.php", "/story.php", "/photo", "/videos/", "/reel/", "/watch", "pfbid", "story_fbid=", "fbid=")
        )
        if not has_post_marker and re.search(r"facebook\.com/(?:p/|people/|pages/|profile\.php|[^/]+/?$)", u):
            return True
    return False
