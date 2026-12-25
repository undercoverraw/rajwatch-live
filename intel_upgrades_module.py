"""
CIU Watch — Unified Intelligence Upgrades Module (intel_upgrades_module.py)
===========================================================================
Includes 4 production upgrades in one plug-and-play file:
  1) FB Pages & Public Groups Watchlist (Rajasthan official/political/media pages)
  2) Zero-Cost Rajasthan Public Telegram Channels Feed (t.me/s/<channel>, 0 API keys)
  3) Cross-Platform Early Crisis Trigger (X + FB + Telegram + News 45-min surge detector)
  4) YouTube Speech & Debate Transcripts Extractor (Hindi/English auto-captions + cache)
"""
import asyncio
import hashlib
import html
import json
import os
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET

import httpx
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

IST = timezone(timedelta(hours=5, minutes=30))

# ---------------- 1. Default Registries (Override via Render Env or Admin API) ----------------
DEFAULT_FB_WATCH_PAGES: List[Dict[str, str]] = [
    {"slug": "RajCMO", "name": "CMO Rajasthan", "category": "GOVT"},
    {"slug": "DIPRRajasthan", "name": "DIPR Rajasthan", "category": "GOVT"},
    {"slug": "BJP4Rajasthan", "name": "BJP Rajasthan", "category": "BJP"},
    {"slug": "INCRajasthan", "name": "Rajasthan Pradesh Congress", "category": "INC"},
    {"slug": "ZeeRajasthanNews", "name": "Zee Rajasthan", "category": "MEDIA"},
    {"slug": "FirstIndiaNewsRajasthan", "name": "First India News", "category": "MEDIA"},
    {"slug": "dainikbhaskar", "name": "Dainik Bhaskar", "category": "MEDIA"},
    {"slug": "rajasthanpatrika", "name": "Rajasthan Patrika", "category": "MEDIA"},
]

DEFAULT_TG_CHANNELS: List[Dict[str, str]] = [
    {"username": "utkarshclasses", "name": "Utkarsh Classes RJ", "category": "EXAM"},
    {"username": "rajasthan_patrika", "name": "Rajasthan Patrika TG", "category": "NEWS"},
    {"username": "dainikbhaskar", "name": "Dainik Bhaskar TG", "category": "NEWS"},
    {"username": "zeerajasthan", "name": "Zee Rajasthan TG", "category": "NEWS"},
    {"username": "zeerajasthannews", "name": "Zee Rajasthan News TG", "category": "NEWS"},
    {"username": "firstindianews", "name": "First India TG", "category": "NEWS"},
    {"username": "news18rajasthan", "name": "News18 Rajasthan TG", "category": "NEWS"},
    {"username": "rpsc_update", "name": "RPSC & Exam Updates", "category": "EXAM"},
    {"username": "reet_rajasthan", "name": "REET / RSSB Buzz", "category": "EXAM"},
    {"username": "jaipur_news_live", "name": "Jaipur Local News", "category": "LOCAL"},
]

FB_WATCH_PAGES_DB: List[Dict[str, str]] = [dict(x) for x in DEFAULT_FB_WATCH_PAGES]
TG_CHANNELS_DB: List[Dict[str, str]] = [dict(x) for x in DEFAULT_TG_CHANNELS]

# Runtime Caches
_TG_CACHE: Dict[str, Any] = {"ts": 0.0, "items": []}
_FB_PAGE_CACHE: Dict[str, Any] = {"ts": 0.0, "items": []}
_YT_TRANSCRIPT_CACHE: Dict[str, Dict[str, Any]] = {}  # video_id -> {ts, ok, text, lang, segments, error}

TG_TTL_S: int = max(300, int(os.getenv("TG_REFRESH_SECONDS", "600")))          # 10 min
FB_PAGES_TTL_S: int = max(300, int(os.getenv("FB_PAGES_REFRESH_SECONDS", "600")))  # 10 min
YT_TRANSCRIPT_TTL_S: int = 24 * 3600  # 24 hours (protects Gemini quota)
YT_GEMINI_DAILY_CAP: int = max(0, min(100, int(os.getenv("YT_GEMINI_DAILY_CAP", "10"))))
_YT_GEMINI_DAILY_USAGE: Dict[str, int] = {}  # YYYY-MM-DD (IST) -> count

_TG_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "hi-IN,hi;q=0.9,en-IN;q=0.8,en;q=0.7",
}


def init_from_env():
    """Optional env overrides: TG_CHANNELS='chan1,chan2' and FB_WATCH_PAGES='RajCMO,BJP4Rajasthan'."""
    raw_tg = os.getenv("TG_CHANNELS", "").strip()
    if raw_tg:
        seen = {c["username"].lower() for c in TG_CHANNELS_DB}
        for tok in re.split(r"[,;\s]+", raw_tg):
            u = re.sub(r"[^A-Za-z0-9_]", "", tok.strip().lstrip("@"))[:40]
            if u and u.lower() not in seen:
                seen.add(u.lower())
                TG_CHANNELS_DB.append({"username": u, "name": f"@{u}", "category": "CUSTOM"})

    raw_fb = os.getenv("FB_WATCH_PAGES", "").strip()
    if raw_fb:
        seen = {p["slug"].lower() for p in FB_WATCH_PAGES_DB}
        for tok in re.split(r"[,;\s]+", raw_fb):
            s = re.sub(r"[^A-Za-z0-9._-]", "", tok.strip().lstrip("@"))[:50]
            if s and s.lower() not in seen:
                seen.add(s.lower())
                FB_WATCH_PAGES_DB.append({"slug": s, "name": s, "category": "CUSTOM"})


init_from_env()


def load_saved_watchlists(meta_obj: Dict[str, Any]):
    if isinstance(meta_obj.get("fb_watch_pages"), list) and meta_obj["fb_watch_pages"]:
        FB_WATCH_PAGES_DB[:] = meta_obj["fb_watch_pages"][:40]
    if isinstance(meta_obj.get("tg_channels"), list) and meta_obj["tg_channels"]:
        TG_CHANNELS_DB[:] = meta_obj["tg_channels"][:40]


def export_watchlists() -> Dict[str, Any]:
    return {
        "fb_watch_pages": list(FB_WATCH_PAGES_DB),
        "tg_channels": list(TG_CHANNELS_DB),
    }


def add_fb_page(slug: str, name: str = "", category: str = "CUSTOM") -> Tuple[bool, str]:
    s = re.sub(r"https?://(?:www\.|m\.)?facebook\.com/", "", (slug or "").strip(), flags=re.I)
    s = s.strip("/").split("/")[0].split("?")[0]
    s = re.sub(r"[^A-Za-z0-9._-]", "", s)[:50]
    if len(s) < 2:
        return False, "Please provide a valid Facebook page username/slug (e.g. RajCMO)."
    if any(p["slug"].lower() == s.lower() for p in FB_WATCH_PAGES_DB):
        return False, f"Page '{s}' is already in the watchlist."
    if len(FB_WATCH_PAGES_DB) >= 35:
        return False, "Maximum 35 FB pages allowed."
    FB_WATCH_PAGES_DB.insert(0, {"slug": s, "name": (name or s).strip()[:60], "category": (category or "CUSTOM").upper()[:16]})
    _FB_PAGE_CACHE["ts"] = 0.0
    return True, f"Added FB page: {s}"


def remove_fb_page(slug: str) -> bool:
    sl = (slug or "").strip().lower()
    before = len(FB_WATCH_PAGES_DB)
    FB_WATCH_PAGES_DB[:] = [p for p in FB_WATCH_PAGES_DB if p["slug"].lower() != sl]
    return len(FB_WATCH_PAGES_DB) < before


def add_tg_channel(username: str, name: str = "", category: str = "CUSTOM") -> Tuple[bool, str]:
    u = re.sub(r"https?://(?:t\.me|telegram\.me)/(?:s/)?", "", (username or "").strip(), flags=re.I)
    u = u.strip("/").split("/")[0].split("?")[0].lstrip("@")
    u = re.sub(r"[^A-Za-z0-9_]", "", u)[:40]
    if len(u) < 3:
        return False, "Please provide a valid public Telegram channel username (e.g. zeerajasthan)."
    if any(c["username"].lower() == u.lower() for c in TG_CHANNELS_DB):
        return False, f"Channel @{u} is already added."
    if len(TG_CHANNELS_DB) >= 35:
        return False, "Maximum 35 Telegram channels allowed."
    TG_CHANNELS_DB.insert(0, {"username": u, "name": (name or f"@{u}").strip()[:60], "category": (category or "CUSTOM").upper()[:16]})
    _TG_CACHE["ts"] = 0.0
    return True, f"Added Telegram channel: @{u}"


def remove_tg_channel(username: str) -> bool:
    ul = (username or "").strip().lstrip("@").lower()
    before = len(TG_CHANNELS_DB)
    TG_CHANNELS_DB[:] = [c for c in TG_CHANNELS_DB if c["username"].lower() != ul]
    return len(TG_CHANNELS_DB) < before


# ============================================================================
# 1. ZERO-COST PUBLIC TELEGRAM CHANNELS SCRAPER (t.me/s/<username>)
# ============================================================================
_TG_MSG_SPLIT_RX = re.compile(r'<div[^>]+class="[^"]*tgme_widget_message_wrap[^"]*"[^>]*>', re.I)
_TG_TEXT_RX = re.compile(r'<div[^>]+class="[^"]*tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>\s*(?:<div|<span|<a|</div)', re.S | re.I)
_TG_TEXT_FB_RX = re.compile(r'class="[^"]*js-message_text[^"]*"[^>]*>(.*?)</div>', re.S | re.I)
_TG_DATE_RX = re.compile(r'<time[^>]+datetime="([^"]+)"', re.I)
_TG_POST_RX = re.compile(r'data-post="([^"]+)"', re.I)
_TG_VIEWS_RX = re.compile(r'class="[^"]*tgme_widget_message_views[^"]*"[^>]*>([^<]+)<', re.I)


def _clean_tg_html(raw: str) -> str:
    s = re.sub(r"<br\s*/?>", " ", raw or "", flags=re.I)
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", html.unescape(s)).strip()


def _parse_views_int(v: str) -> int:
    s = (v or "").strip().upper().replace(",", "")
    if not s:
        return 0
    try:
        if s.endswith("K"):
            return int(float(s[:-1]) * 1000)
        if s.endswith("M"):
            return int(float(s[:-1]) * 1_000_000)
        return int(re.sub(r"\D+", "", s) or 0)
    except Exception:
        return 0


async def fetch_telegram_channels(
    sem_get: Callable[..., Any],
    build_item_fn: Callable[..., Dict[str, Any]],
    parse_ts_fn: Callable[[Any], Optional[float]],
    health_ok_fn: Optional[Callable[[str, int], None]] = None,
    health_fail_fn: Optional[Callable[[str, Any], None]] = None,
    force: bool = False,
) -> List[Dict[str, Any]]:
    """Scrapes public Rajasthan Telegram channels via t.me/s/<channel> (0 cost, 0 API keys, 10-min cache)."""
    now = time.time()
    if not force and _TG_CACHE["items"] and (now - float(_TG_CACHE["ts"])) < TG_TTL_S:
        return list(_TG_CACHE["items"])

    cutoff = now - 14 * 86400  # 14-day rolling window so added & regional RJ channels always populate

    async def _scrape_one(ch: Dict[str, str]) -> List[Dict[str, Any]]:
        uname = ch["username"]
        label = ch.get("name") or f"@{uname}"
        url = f"https://t.me/s/{uname}"
        try:
            r = await sem_get(url, kind="http", headers=_TG_HEADERS, timeout=10)
            if r.status_code != 200 or not r.text or "tgme_widget_message" not in r.text:
                return []
            blocks = _TG_MSG_SPLIT_RX.split(r.text)[1:]
            out: List[Dict[str, Any]] = []
            for blk in blocks[-18:]:
                m_txt = _TG_TEXT_RX.search(blk) or _TG_TEXT_FB_RX.search(blk)
                if not m_txt:
                    continue
                txt = _clean_tg_html(m_txt.group(1))
                if len(txt) < 16:
                    continue
                m_dt = _TG_DATE_RX.search(blk)
                ts_val = parse_ts_fn(m_dt.group(1)) if m_dt else None
                if ts_val is not None and ts_val < cutoff:
                    continue
                m_post = _TG_POST_RX.search(blk)
                post_ref = m_post.group(1) if m_post else f"{uname}/{hashlib.md5(txt[:60].encode()).hexdigest()[:10]}"
                post_url = f"https://t.me/{post_ref}"
                m_v = _TG_VIEWS_RX.search(blk)
                views = _parse_views_int(m_v.group(1)) if m_v else 0

                it = build_item_fn(
                    id_=f"tg_{hashlib.md5(post_ref.encode('utf-8')).hexdigest()[:16]}",
                    source="TELEGRAM",
                    author=label,
                    handle=f"@{uname}",
                    text=txt[:2400],
                    url=post_url,
                    ts=ts_val,
                    likes=views,
                    retweets=0,
                )
                it["tg_category"] = ch.get("category", "NEWS")
                out.append(it)
            return out
        except Exception:
            return []

    results = await asyncio.gather(*(_scrape_one(c) for c in TG_CHANNELS_DB), return_exceptions=True)
    merged: List[Dict[str, Any]] = []
    seen: Set[str] = set()
    for res in results:
        if isinstance(res, list):
            for it in res:
                if it["id"] not in seen:
                    seen.add(it["id"])
                    merged.append(it)

    # Zero-cost public index backup if t.me/s/ returns 0 from cloud IP
    if not merged:
        try:
            ch_or = " OR ".join(f"site:t.me/{c['username']}" for c in TG_CHANNELS_DB[:5])
            q_tg = f"({ch_or} OR site:t.me) (Rajasthan OR Jaipur OR RPSC OR Utkarsh OR Bhajanlal OR राजस्थान)"
            u_bing = f"https://www.bing.com/search?q={urllib.parse.quote(q_tg)}&format=rss&cc=IN&setlang=en"
            rb = await sem_get(u_bing, kind="http", headers=_TG_HEADERS, timeout=9)
            if rb.status_code == 200 and rb.text and "<item>" in rb.text:
                for blk in re.findall(r"<item>(.*?)</item>", rb.text, re.S | re.I)[:15]:
                    mt = re.search(r"<title>(.*?)</title>", blk, re.S | re.I)
                    ml = re.search(r"<link>(.*?)</link>", blk, re.S | re.I)
                    md = re.search(r"<description>(.*?)</description>", blk, re.S | re.I)
                    mp = re.search(r"<pubDate>(.*?)</pubDate>", blk, re.S | re.I)
                    link = html.unescape(ml.group(1)).strip() if ml else ""
                    if "t.me/" not in link.lower():
                        continue
                    title = _clean_tg_html(mt.group(1)) if mt else ""
                    desc = _clean_tg_html(md.group(1)) if md else ""
                    txt = f"{title} — {desc}" if (title and desc) else (desc or title)
                    if len(txt) < 18:
                        continue
                    ts_v = parse_ts_fn(html.unescape(mp.group(1)).strip()) if mp else None
                    m_u = re.search(r"t\.me/(?:s/)?([A-Za-z0-9_]{3,40})", link, re.I)
                    uname = m_u.group(1) if m_u else "rajasthan_tg"
                    iid = f"tg_{hashlib.md5(link.encode('utf-8')).hexdigest()[:16]}"
                    if iid in seen:
                        continue
                    seen.add(iid)
                    it = build_item_fn(
                        id_=iid, source="TELEGRAM", author=f"@{uname} (TG)", handle=f"@{uname}",
                        text=txt[:1600], url=link, ts=ts_v, likes=0, retweets=0,
                    )
                    it["tg_category"] = "PUBLIC"
                    merged.append(it)
        except Exception:
            pass

    merged.sort(key=lambda x: x.get("ts", 0), reverse=True)
    if merged:
        _TG_CACHE["ts"] = time.time()
        _TG_CACHE["items"] = merged
        if health_ok_fn:
            health_ok_fn("Telegram RJ Channels", len(merged))
    elif _TG_CACHE["items"]:
        if health_ok_fn:
            health_ok_fn("Telegram RJ Channels", len(_TG_CACHE["items"]))
    elif health_fail_fn:
        health_fail_fn("Telegram RJ Channels", "No public messages returned")
    return list(_TG_CACHE["items"])


# ============================================================================
# 2. FB OFFICIAL / MEDIA / POLITICAL PAGES WATCHLIST
# ============================================================================
_FB_PAGE_TURN: int = 0


async def fetch_fb_watchlist_pages(
    fb_gql_mod: Any,
    build_item_fn: Callable[..., Dict[str, Any]],
    parse_ts_fn: Callable[[Any], Optional[float]],
    serper_search_fn: Optional[Callable[..., Any]] = None,
    health_ok_fn: Optional[Callable[[str, int], None]] = None,
    health_fail_fn: Optional[Callable[[str, Any], None]] = None,
    force: bool = False,
) -> List[Dict[str, Any]]:
    """
    Monitors Rajasthan's top official/media/political FB pages (0% junk!).
    Rotates 3 pages per 10-min cycle across all healthy FB cookies + Serper site:facebook.com/<slug> fallback.
    """
    global _FB_PAGE_TURN
    now = time.time()
    if not force and _FB_PAGE_CACHE["items"] and (now - float(_FB_PAGE_CACHE["ts"])) < FB_PAGES_TTL_S:
        return list(_FB_PAGE_CACHE["items"])

    if not FB_WATCH_PAGES_DB:
        return []

    collected: List[Dict[str, Any]] = []
    batch_size = min(3, len(FB_WATCH_PAGES_DB))
    picked: List[Dict[str, str]] = []
    for _ in range(batch_size):
        picked.append(FB_WATCH_PAGES_DB[_FB_PAGE_TURN % len(FB_WATCH_PAGES_DB)])
        _FB_PAGE_TURN += 1

    use_gql = bool(fb_gql_mod.FGS_INSTALLED and fb_gql_mod.get_fb_cookie_pool() and not fb_gql_mod.is_fb_gql_paused())
    for pg in picked:
        slug = pg["slug"]
        pname = pg["name"]
        page_items: List[Dict[str, Any]] = []
        if use_gql:
            try:
                its, err = await fb_gql_mod.search_fb_gql(
                    f"{pname} {slug}",
                    scope="posts",
                    rajasthan_only=False,
                    max_items=10,
                    force=force,
                    ttl_override=FB_PAGES_TTL_S,
                    build_item_fn=build_item_fn,
                    parse_ts_fn=parse_ts_fn,
                    health_ok_fn=health_ok_fn,
                    health_fail_fn=health_fail_fn,
                )
                for it in its:
                    it["fb_watch_page"] = slug
                    it["fb_page_cat"] = pg.get("category", "MEDIA")
                    page_items.append(it)
                if err and "paused" in err.lower():
                    break
            except Exception:
                pass

        if not page_items and serper_search_fn:
            try:
                s_items, _, _ = await serper_search_fn(
                    f"site:facebook.com/{slug}",
                    scope="all", window="7d", rajasthan_only=False, force=force, page_num=1, hl_lang="en",
                )
                for it in (s_items or []):
                    it["fb_watch_page"] = slug
                    it["fb_page_cat"] = pg.get("category", "MEDIA")
                    page_items.append(it)
            except Exception:
                pass

        collected.extend(page_items)

    # Merge into rolling 24h page cache
    cutoff = now - 24 * 3600
    by_id: Dict[str, Dict[str, Any]] = {
        it["id"]: it for it in _FB_PAGE_CACHE["items"] if float(it.get("ts", 0)) >= cutoff
    }
    for it in collected:
        by_id[it["id"]] = it
    merged = sorted(by_id.values(), key=lambda x: x.get("ts", 0), reverse=True)[:180]
    _FB_PAGE_CACHE["ts"] = time.time()
    _FB_PAGE_CACHE["items"] = merged
    if merged and health_ok_fn:
        health_ok_fn("FB Watchlist Pages", len(merged))
    return merged


# ============================================================================
# 3. CROSS-PLATFORM EARLY CRISIS TRIGGER (X + FB + TELEGRAM + NEWS)
# ============================================================================
_CRISIS_THEMES: List[Tuple[str, str, re.Pattern]] = [
    ("PAPER_LEAK", "Paper Leak / Exam Anger", re.compile(r"paper\s*leak|paperleak|rpsc|reet|rssb|omr|पेपर\s*लीक|नकल\s*माफिया|भर्ती\s*रद्द|आरपीएससी", re.I)),
    ("PROTEST_LATHI", "Protest / Dharna / Lathicharge", re.compile(r"protest|dharna|lathicharge|chakka\s*jam|strike|धरना|प्रदर्शन|लाठीचार्ज|हड़ताल|चक्का\s*जाम|घेराव|बवाल", re.I)),
    ("POWER_WATER", "Bijli / Water Crisis", re.compile(r"power\s*cut|blackout|water\s*crisis|shortage|phed|discom|बिजली\s*कटौती|पानी\s*संकट|पेयजल\s*किल्लत|किल्लत", re.I)),
    ("LAW_ORDER", "Major Crime / Law & Order", re.compile(r"murder|firing|gangster|encounter|rape|robbery|हत्या|फायरिंग|गैंगस्टर|लूट|अपराध|गुंडाराज|जंगलराज", re.I)),
    ("CORRUPTION", "Scam / ACB / Bribe Allegation", re.compile(r"scam|corruption|bribe|acb\s*trap|ghotala|घोटाला|भ्रष्टाचार|रिश्वत|धांधली|फर्जीवाड़ा", re.I)),
    ("FARMER_RURAL", "Farmer / Urea / Crop Distress", re.compile(r"farmer|kisan|urea|dap|msp|ओलावृष्टि|किसान\s*आंदोलन|खाद\s*किल्लत|यूरिया", re.I)),
    ("HEALTH_CIVIC", "Hospital / Civic Negligence", re.compile(r"hospital|sms\s*hospital|negligence|pothole|encroachment|अस्पताल\s*लापरवाही|बदहाल|खस्ताहाल", re.I)),
]


def detect_cross_platform_surges(
    items: List[Dict[str, Any]],
    window_minutes: int = 45,
) -> List[Dict[str, Any]]:
    """
    Detects early crisis spikes where NEGATIVE posts on the same Rajasthan issue
    appear across 2+ distinct platforms (e.g., X + FB, X + Telegram, FB + News) within 45 min.
    """
    now = time.time()
    cutoff = now - max(15, window_minutes) * 60
    buckets: Dict[str, Dict[str, Any]] = {}

    for it in items:
        ts = float(it.get("ts") or 0)
        if ts < cutoff or it.get("sentiment") != "negative":
            continue
        text = f"{it.get('text', '')} {it.get('author', '')}"
        src = str(it.get("source") or "NEWS").upper()
        plat = "FB" if src in ("FACEBOOK", "INSTAGRAM") else ("NEWS" if src in ("NEWS", "NEWSPAPER") else src)
        dist = it.get("district") or "Statewide"

        for code, label, rx in _CRISIS_THEMES:
            if not rx.search(text):
                continue
            bkey = f"{code}:{dist}" if dist != "Statewide" else f"{code}:Statewide"
            b = buckets.setdefault(bkey, {
                "id": bkey,
                "code": code,
                "label": f"{label} ({dist})" if dist != "Statewide" else label,
                "district": dist,
                "search_query": label.split("/")[0].strip() if dist == "Statewide" else dist,
                "platforms": set(),
                "count": 0,
                "latest_ts": 0.0,
                "samples": [],
                "_seen": set(),
            })
            if it["id"] in b["_seen"]:
                continue
            b["_seen"].add(it["id"])
            b["platforms"].add(plat)
            b["count"] += 1
            b["latest_ts"] = max(b["latest_ts"], ts)
            if len(b["samples"]) < 4:
                b["samples"].append({
                    "source": src,
                    "author": it.get("author", ""),
                    "text": (it.get("text") or "")[:140],
                    "url": it.get("url", ""),
                    "time_str": it.get("time_str", ""),
                })

    alerts: List[Dict[str, Any]] = []
    for b in buckets.values():
        p_cnt = len(b["platforms"])
        if (p_cnt >= 3 and b["count"] >= 3) or (p_cnt >= 2 and b["count"] >= 3):
            sev = "CRITICAL" if (p_cnt >= 3 or b["count"] >= 7) else "HIGH"
            alerts.append({
                "id": b["id"],
                "severity": sev,
                "label": b["label"],
                "district": b["district"],
                "search_query": b["search_query"],
                "platform_count": p_cnt,
                "platforms": sorted(b["platforms"]),
                "negative_count": b["count"],
                "window_min": window_minutes,
                "latest_time": datetime.fromtimestamp(b["latest_ts"], tz=IST).strftime("%I:%M %p IST"),
                "samples": b["samples"],
            })

    alerts.sort(key=lambda a: (a["severity"] == "CRITICAL", a["platform_count"], a["negative_count"]), reverse=True)
    return alerts[:5]


# ============================================================================
# 4. YOUTUBE SPEECH & DEBATE TRANSCRIPTS (5-Tier Zero-IP-Block Engine, 6h Cache)
# ============================================================================
_YT_DIRECT_BLOCKED_UNTIL: float = 0.0
_YT_INNERTUBE_BLOCKED_UNTIL: float = 0.0
_YT_LANG_PREF = ("hi", "hi-IN", "en-IN", "en")


def _extract_yt_id(raw: str) -> str:
    s = (raw or "").strip()
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", s):
        return s
    m = re.search(r"(?:v=|youtu\.be/|shorts/|live/|embed/)([A-Za-z0-9_-]{11})", s)
    return m.group(1) if m else ""


def _load_env_key_pool(base_name: str, max_n: int = 6) -> List[str]:
    out: List[str] = []
    seen: Set[str] = set()
    for suf in [""] + [f"_{i}" for i in range(2, max_n + 1)]:
        v = os.getenv(f"{base_name}{suf}", "").strip().strip('"').strip("'")
        if v and v not in seen:
            seen.add(v)
            out.append(v)
    return out


def _format_segments(raw_segs: List[Dict[str, Any]], lang_used: str, engine: str) -> Dict[str, Any]:
    segs: List[Dict[str, Any]] = []
    parts: List[str] = []
    for s in (raw_segs or []):
        t = re.sub(r"\s+", " ", html.unescape(str(s.get("text") or ""))).strip()
        if not t:
            continue
        try:
            st = max(0, int(float(s.get("start") or 0)))
        except Exception:
            st = 0
        mm, ss = divmod(st, 60)
        segs.append({"t": f"{mm:02d}:{ss:02d}", "start": st, "text": t})
        parts.append(t)

    full_text = " ".join(parts)[:16000].strip()
    if not full_text:
        return {"ok": False, "text": "", "lang": lang_used, "segments": [], "engine": engine, "error": "Empty transcript."}
    return {
        "ok": True,
        "text": full_text,
        "lang": lang_used or "hi/en",
        "segments": segs[:180],
        "engine": engine,
        "error": "",
    }


def _parse_timedtext_payload(raw_text: str) -> List[Dict[str, Any]]:
    body = (raw_text or "").strip()
    if not body:
        return []
    # JSON3 format
    if body.startswith("{"):
        try:
            obj = json.loads(body)
            out: List[Dict[str, Any]] = []
            for ev in (obj.get("events") or []):
                segs = ev.get("segs") or []
                txt = "".join(str(x.get("utf8") or "") for x in segs if isinstance(x, dict)).strip()
                txt = re.sub(r"\s+", " ", txt)
                if txt and txt != "\n":
                    st_ms = float(ev.get("tStartMs") or 0)
                    out.append({"start": st_ms / 1000.0, "text": txt})
            if out:
                return out
        except Exception:
            pass
    # XML format (<transcript><text start="...">...</text></transcript> or <timedtext><body><p t="...">)
    try:
        root = ET.fromstring(body)
        out_x: List[Dict[str, Any]] = []
        for elem in root.iter():
            tag = elem.tag.split("}")[-1].lower()
            if tag == "text":
                txt = "".join(elem.itertext()).strip()
                if txt:
                    out_x.append({"start": float(elem.attrib.get("start") or 0), "text": txt})
            elif tag == "p":
                txt = "".join(elem.itertext()).strip()
                if txt:
                    t_ms = float(elem.attrib.get("t") or 0)
                    out_x.append({"start": t_ms / 1000.0, "text": txt})
        if out_x:
            return out_x
    except Exception:
        pass
    return []


async def _fetch_yt_scrapecreators(video_id: str) -> Optional[Dict[str, Any]]:
    key = os.getenv("SCRAPECREATORS_API_KEY", "").strip()
    if not key:
        return None
    yt_url = f"https://www.youtube.com/watch?v={video_id}"
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(18.0, connect=6.0), follow_redirects=True) as cli:
            r = await cli.get(
                "https://api.scrapecreators.com/v1/youtube/video/transcript",
                params={"url": yt_url},
                headers={"x-api-key": key, "Accept": "application/json"},
            )
            if r.status_code != 200:
                return None
            data = r.json()
            lang_used = str(data.get("language") or data.get("lang") or "hi/en")
            tr_list = data.get("transcript")
            if isinstance(tr_list, list) and tr_list:
                raw_segs = []
                for row in tr_list:
                    if isinstance(row, dict):
                        st = row.get("startMs")
                        st_s = (float(st) / 1000.0) if st is not None else float(row.get("start") or row.get("offset") or 0)
                        raw_segs.append({"start": st_s, "text": row.get("text") or ""})
                res = _format_segments(raw_segs, lang_used, "ScrapeCreators YT API")
                if res.get("ok"):
                    return res
            txt_only = str(data.get("transcript_only_text") or data.get("text") or "").strip()
            if len(txt_only) >= 20:
                return {
                    "ok": True, "text": txt_only[:16000], "lang": lang_used,
                    "segments": [{"t": "00:00", "start": 0, "text": txt_only[:600]}],
                    "engine": "ScrapeCreators YT API", "error": "",
                }
    except Exception:
        pass
    return None


async def _fetch_yt_supadata(video_id: str) -> Optional[Dict[str, Any]]:
    key = os.getenv("SUPADATA_API_KEY", "").strip()
    if not key:
        return None
    yt_url = f"https://www.youtube.com/watch?v={video_id}"
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(18.0, connect=6.0), follow_redirects=True) as cli:
            r = await cli.get(
                "https://api.supadata.ai/v1/youtube/transcript",
                params={"url": yt_url, "text": "false"},
                headers={"x-api-key": key, "Accept": "application/json"},
            )
            if r.status_code != 200:
                return None
            data = r.json()
            lang_used = str(data.get("lang") or "hi/en")
            content = data.get("content")
            if isinstance(content, list) and content:
                raw_segs = [
                    {"start": float(row.get("offset") or 0) / 1000.0, "text": row.get("text") or ""}
                    for row in content if isinstance(row, dict)
                ]
                res = _format_segments(raw_segs, lang_used, "Supadata YT API")
                if res.get("ok"):
                    return res
            elif isinstance(content, str) and len(content.strip()) >= 20:
                c_txt = content.strip()[:16000]
                return {
                    "ok": True, "text": c_txt, "lang": lang_used,
                    "segments": [{"t": "00:00", "start": 0, "text": c_txt[:600]}],
                    "engine": "Supadata YT API", "error": "",
                }
    except Exception:
        pass
    return None


async def _fetch_yt_innertube(video_id: str) -> Optional[Dict[str, Any]]:
    """Fetches caption tracks directly via YouTube InnerTube mobile/embedded player API (bypasses web watch-page blocks)."""
    global _YT_INNERTUBE_BLOCKED_UNTIL
    if time.time() < _YT_INNERTUBE_BLOCKED_UNTIL:
        return None

    clients = [
        (
            "ANDROID",
            {"clientName": "ANDROID", "clientVersion": "20.10.38", "androidSdkVersion": 34, "hl": "hi", "gl": "IN"},
            "com.google.android.youtube/20.10.38 (Linux; U; Android 14; en_IN) gzip",
        ),
        (
            "IOS",
            {"clientName": "IOS", "clientVersion": "20.10.4", "deviceModel": "iPhone16,2", "hl": "hi", "gl": "IN"},
            "com.google.ios.youtube/20.10.4 (iPhone16,2; U; CPU iOS 18_1 like Mac OS X)",
        ),
        (
            "TVHTML5_SIMPLY_EMBEDDED_PLAYER",
            {"clientName": "TVHTML5_SIMPLY_EMBEDDED_PLAYER", "clientVersion": "2.0", "hl": "hi", "gl": "IN"},
            _TG_HEADERS["User-Agent"],
        ),
    ]
    blocked_hits = 0
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(12.0, connect=5.0), follow_redirects=True) as cli:
            for cname, ctx_obj, ua in clients:
                try:
                    payload = {
                        "videoId": video_id,
                        "context": {
                            "client": ctx_obj,
                            "thirdParty": {"embedUrl": "https://www.youtube.com/"},
                        },
                        "racyCheckOk": True,
                        "contentCheckOk": True,
                    }
                    r = await cli.post(
                        "https://www.youtube.com/youtubei/v1/player?prettyPrint=false",
                        json=payload,
                        headers={
                            "User-Agent": ua,
                            "Content-Type": "application/json",
                            "Accept-Language": "hi-IN,hi;q=0.9,en-IN;q=0.8",
                        },
                    )
                    if r.status_code in (403, 429):
                        blocked_hits += 1
                        continue
                    if r.status_code != 200:
                        continue
                    data = r.json()
                    ps = data.get("playabilityStatus") or {}
                    status_str = str(ps.get("status") or "").upper()
                    reason_str = str(ps.get("reason") or "").lower()
                    if status_str == "LOGIN_REQUIRED" or "bot" in reason_str or "sign in" in reason_str:
                        blocked_hits += 1
                        continue

                    tracks = (
                        ((data.get("captions") or {}).get("playerCaptionsTracklistRenderer") or {}).get("captionTracks")
                        or []
                    )
                    if not tracks:
                        continue

                    # Pick best matching Hindi / English track, else first available
                    chosen = None
                    for pref in _YT_LANG_PREF:
                        for tr in tracks:
                            lc = str(tr.get("languageCode") or "").lower()
                            if lc == pref.lower() or lc.startswith(pref.lower().split("-")[0]):
                                chosen = tr
                                break
                        if chosen:
                            break
                    if not chosen:
                        chosen = tracks[0]

                    base_url = str(chosen.get("baseUrl") or "").strip()
                    lang_code = str(chosen.get("languageCode") or "hi/en")
                    if not base_url:
                        continue

                    # Try JSON3 first, then raw XML
                    for fmt_suf in ("&fmt=json3", ""):
                        u_cap = base_url + (fmt_suf if ("fmt=" not in base_url) else "")
                        rc = await cli.get(u_cap, headers={"User-Agent": ua})
                        if rc.status_code == 200 and rc.text.strip():
                            parsed_segs = _parse_timedtext_payload(rc.text)
                            if parsed_segs:
                                res = _format_segments(parsed_segs, lang_code, f"YouTube InnerTube ({cname})")
                                if res.get("ok"):
                                    return res
                except Exception:
                    continue
    except Exception:
        pass

    if blocked_hits >= len(clients):
        _YT_INNERTUBE_BLOCKED_UNTIL = time.time() + 1800
    return None


def _sync_fetch_yt_transcript(video_id: str) -> Dict[str, Any]:
    """Direct youtube-transcript-api with optional proxy support (YT_PROXY_URL / WEBSHARE_PROXY_*) and IP-block breaker."""
    global _YT_DIRECT_BLOCKED_UNTIL
    proxy_url = os.getenv("YT_PROXY_URL", "").strip()
    ws_user = os.getenv("WEBSHARE_PROXY_USERNAME", "").strip()
    ws_pass = os.getenv("WEBSHARE_PROXY_PASSWORD", "").strip()
    has_proxy = bool(proxy_url or (ws_user and ws_pass))

    if not has_proxy and time.time() < _YT_DIRECT_BLOCKED_UNTIL:
        return {"ok": False, "text": "", "lang": "", "segments": [], "engine": "youtube-transcript-api", "error": "IP blocked cooldown active"}

    try:
        from youtube_transcript_api import YouTubeTranscriptApi
    except Exception as e:
        return {"ok": False, "text": "", "lang": "", "segments": [], "engine": "youtube-transcript-api", "error": f"youtube-transcript-api not installed ({e})"}

    langs = ["hi", "hi-IN", "en-IN", "en"]
    try:
        proxy_cfg = None
        if ws_user and ws_pass:
            try:
                from youtube_transcript_api.proxies import WebshareProxyConfig
                proxy_cfg = WebshareProxyConfig(proxy_username=ws_user, proxy_password=ws_pass)
            except Exception:
                proxy_cfg = None
        elif proxy_url:
            try:
                from youtube_transcript_api.proxies import GenericProxyConfig
                proxy_cfg = GenericProxyConfig(http_url=proxy_url, https_url=proxy_url)
            except Exception:
                proxy_cfg = None

        if hasattr(YouTubeTranscriptApi, "get_transcript") and proxy_cfg is None:
            kwargs: Dict[str, Any] = {"languages": langs}
            if proxy_url:
                kwargs["proxies"] = {"http": proxy_url, "https": proxy_url}
            raw_segs = YouTubeTranscriptApi.get_transcript(video_id, **kwargs)
            lang_used = "hi/en"
        else:
            api = YouTubeTranscriptApi(proxy_config=proxy_cfg) if proxy_cfg is not None else YouTubeTranscriptApi()
            fetched = api.fetch(video_id, languages=langs)
            lang_used = getattr(fetched, "language_code", "hi/en")
            raw_segs = [{"start": getattr(s, "start", 0), "text": getattr(s, "text", "")} for s in fetched]

        return _format_segments(raw_segs, lang_used, "YT Captions (Proxy)" if has_proxy else "YT Captions Direct")
    except Exception as e:
        err_s = str(e)
        low_e = err_s.lower()
        if (not has_proxy) and any(k in low_e for k in ("blocking requests from your ip", "ipblocked", "requestblocked", "cloud provider", "too many requests")):
            _YT_DIRECT_BLOCKED_UNTIL = time.time() + 1800  # 30-min fast bypass on Render IP
        return {"ok": False, "text": "", "lang": "", "segments": [], "engine": "youtube-transcript-api", "error": err_s[:180]}


def _parse_gemini_timestamped_text(raw_out: str) -> Tuple[str, List[Dict[str, Any]]]:
    lines = [ln.strip() for ln in (raw_out or "").splitlines() if ln.strip()]
    segs: List[Dict[str, Any]] = []
    clean_parts: List[str] = []
    ts_rx = re.compile(r"^(?:\*\*)?\[?(\d{1,2}):(\d{2})(?::(\d{2}))?\]?(?:\*\*)?\s*[-:–]?\s*(.+)$")
    for ln in lines:
        m = ts_rx.match(ln)
        if m:
            if m.group(3) is not None:
                st = int(m.group(1)) * 3600 + int(m.group(2)) * 60 + int(m.group(3))
            else:
                st = int(m.group(1)) * 60 + int(m.group(2))
            txt = re.sub(r"\s+", " ", m.group(4)).strip()
            if txt:
                mm, ss = divmod(st, 60)
                segs.append({"t": f"{mm:02d}:{ss:02d}", "start": st, "text": txt})
                clean_parts.append(f"[{mm:02d}:{ss:02d}] {txt}")
        else:
            clean_parts.append(ln)

    full_text = "\n".join(clean_parts)[:16000].strip()
    if not segs and full_text:
        segs = [{"t": "00:00", "start": 0, "text": full_text[:600]}]
    return full_text, segs[:180]


def _yt_gemini_quota_info() -> Tuple[int, int, str]:
    day_k = datetime.now(IST).strftime("%Y-%m-%d")
    used = int(_YT_GEMINI_DAILY_USAGE.get(day_k, 0))
    return used, YT_GEMINI_DAILY_CAP, day_k


async def _fetch_yt_free_caption_mirrors(video_id: str) -> Optional[Dict[str, Any]]:
    """
    0-Gemini-Cost Free Public Piped / Invidious Caption Mirrors.
    Runs BEFORE Gemini so captions are fetched without Render's IP AND without spending ANY Gemini quota!
    """
    piped_hosts = (
        "https://pipedapi.kavin.rocks",
        "https://pipedapi.adminforge.de",
        "https://api.piped.private.coffee",
    )
    inv_hosts = (
        "https://inv.nadeko.net",
        "https://invidious.nerdvpn.de",
    )
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(8.0, connect=4.0), follow_redirects=True) as cli:
            # A) Piped API streams -> subtitles list
            for host in piped_hosts:
                try:
                    r = await cli.get(f"{host}/streams/{video_id}", headers={"Accept": "application/json", "User-Agent": _TG_HEADERS["User-Agent"]})
                    if r.status_code != 200:
                        continue
                    data = r.json()
                    subs = data.get("subtitles") or []
                    if not isinstance(subs, list) or not subs:
                        continue
                    chosen = None
                    for pref in _YT_LANG_PREF:
                        for sb in subs:
                            code = str(sb.get("code") or "").lower()
                            if code == pref.lower() or code.startswith(pref.lower().split("-")[0]):
                                chosen = sb
                                break
                        if chosen:
                            break
                    if not chosen:
                        chosen = subs[0]
                    sub_url = str(chosen.get("url") or "").strip()
                    lang_code = str(chosen.get("code") or "hi/en")
                    if not sub_url:
                        continue
                    rs = await cli.get(sub_url, headers={"User-Agent": _TG_HEADERS["User-Agent"]})
                    if rs.status_code == 200 and rs.text.strip():
                        raw_body = rs.text
                        parsed = _parse_timedtext_payload(raw_body)
                        if not parsed and "-->" in raw_body:
                            # WebVTT / SRT parser
                            parsed = []
                            cur_s = 0.0
                            for ln in raw_body.splitlines():
                                ln_s = ln.strip()
                                m_vtt = re.match(r"(?:(\d{1,2}):)?(\d{2}):(\d{2})[.,]\d+\s*-->", ln_s)
                                if m_vtt:
                                    hh = int(m_vtt.group(1) or 0)
                                    cur_s = hh * 3600 + int(m_vtt.group(2)) * 60 + int(m_vtt.group(3))
                                elif ln_s and not ln_s.upper().startswith(("WEBVTT", "KIND:", "LANGUAGE:")) and not ln_s.isdigit():
                                    clean_l = re.sub(r"<[^>]+>", "", ln_s).strip()
                                    if clean_l:
                                        parsed.append({"start": cur_s, "text": clean_l})
                        if parsed:
                            res = _format_segments(parsed, lang_code, "Free YT Caption Mirror (0 AI)")
                            if res.get("ok"):
                                return res
                except Exception:
                    continue

            # B) Invidious captions endpoint
            for host in inv_hosts:
                try:
                    r = await cli.get(f"{host}/api/v1/captions/{video_id}", headers={"Accept": "application/json", "User-Agent": _TG_HEADERS["User-Agent"]})
                    if r.status_code != 200:
                        continue
                    caps = (r.json() or {}).get("captions") or []
                    if not caps:
                        continue
                    chosen = None
                    for pref in _YT_LANG_PREF:
                        for cp in caps:
                            lc = str(cp.get("language_code") or cp.get("languageCode") or "").lower()
                            if lc == pref.lower() or lc.startswith(pref.lower().split("-")[0]):
                                chosen = cp
                                break
                        if chosen:
                            break
                    if not chosen:
                        chosen = caps[0]
                    rel_u = str(chosen.get("url") or "").strip()
                    if not rel_u:
                        continue
                    full_u = rel_u if rel_u.startswith("http") else (host + rel_u)
                    rs = await cli.get(full_u, headers={"User-Agent": _TG_HEADERS["User-Agent"]})
                    if rs.status_code == 200 and rs.text.strip():
                        parsed = _parse_timedtext_payload(rs.text)
                        if not parsed and "-->" in rs.text:
                            parsed = []
                            cur_s = 0.0
                            for ln in rs.text.splitlines():
                                ln_s = ln.strip()
                                m_vtt = re.match(r"(?:(\d{1,2}):)?(\d{2}):(\d{2})[.,]\d+\s*-->", ln_s)
                                if m_vtt:
                                    hh = int(m_vtt.group(1) or 0)
                                    cur_s = hh * 3600 + int(m_vtt.group(2)) * 60 + int(m_vtt.group(3))
                                elif ln_s and not ln_s.upper().startswith(("WEBVTT", "KIND:", "LANGUAGE:")) and not ln_s.isdigit():
                                    clean_l = re.sub(r"<[^>]+>", "", ln_s).strip()
                                    if clean_l:
                                        parsed.append({"start": cur_s, "text": clean_l})
                        if parsed:
                            res = _format_segments(parsed, str(chosen.get("language_code") or "hi/en"), "Free YT Caption Mirror (0 AI)")
                            if res.get("ok"):
                                return res
                except Exception:
                    continue
    except Exception:
        pass
    return None


async def _fetch_yt_gemini_native(video_id: str) -> Tuple[Optional[Dict[str, Any]], str]:
    """
    Zero-IP-Block Native YouTube Speech Transcription using Google Gemini API (GEMINI_API_KEY).
    Google's own servers read the public YouTube video audio directly — works on Render even when
    datacenter IPs are blocked OR when captions are disabled on the video!
    """
    used_today, daily_cap, day_k = _yt_gemini_quota_info()
    if daily_cap <= 0 or used_today >= daily_cap:
        return None, f"Gemini YT daily safety cap reached ({used_today}/{daily_cap}) — main AI quota protected!"
    keys = _load_env_key_pool("GEMINI_API_KEY", 6)
    if not keys:
        return None, "GEMINI_API_KEY not configured"

    yt_url = f"https://www.youtube.com/watch?v={video_id}"
    env_m1 = os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip() or "gemini-2.5-flash"
    env_m2 = os.getenv("GEMINI_MODEL_FAST", "gemini-2.5-flash-lite").strip() or "gemini-2.5-flash-lite"
    models: List[str] = []
    for m_name in (env_m1, "gemini-2.5-flash", env_m2, "gemini-2.0-flash"):
        if m_name and m_name not in models:
            models.append(m_name)

    prompt = (
        "Listen carefully to the spoken speech/audio in this YouTube video and provide an accurate, clean speech transcript "
        "in the original spoken language (Hindi in Devanagari script if spoken in Hindi, or English if spoken in English). "
        "Format each spoken segment on a new line starting with its timestamp like [00:00] Speaker/Speech text. "
        "Include key names, quotes, political statements, places, and facts accurately. Do NOT add intro or outro commentary."
    )
    payload = {
        "contents": [{
            "role": "user",
            "parts": [
                {"file_data": {"file_uri": yt_url}},
                {"text": prompt},
            ],
        }],
        "generationConfig": {"temperature": 0.1, "maxOutputTokens": 4096},
    }

    last_err = ""
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(45.0, connect=8.0), follow_redirects=True) as cli:
            for key in keys[:3]:
                for model in models[:3]:
                    try:
                        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={urllib.parse.quote(key)}"
                        r = await cli.post(url, json=payload, headers={"Content-Type": "application/json"})
                        if r.status_code == 200:
                            data = r.json()
                            cands = data.get("candidates") or []
                            parts = ((cands[0].get("content") or {}).get("parts") or []) if cands else []
                            raw_txt = "".join(str(p.get("text") or "") for p in parts if isinstance(p, dict)).strip()
                            if len(raw_txt) >= 25:
                                full_text, segs = _parse_gemini_timestamped_text(raw_txt)
                                lang_det = "hi" if re.search(r"[\u0900-\u097F]", full_text) else "en"
                                _YT_GEMINI_DAILY_USAGE[day_k] = int(_YT_GEMINI_DAILY_USAGE.get(day_k, 0)) + 1
                                for old_d in list(_YT_GEMINI_DAILY_USAGE.keys()):
                                    if old_d != day_k:
                                        _YT_GEMINI_DAILY_USAGE.pop(old_d, None)
                                return {
                                    "ok": True,
                                    "text": full_text,
                                    "lang": lang_det,
                                    "segments": segs,
                                    "engine": f"Gemini Native Audio ({model})",
                                    "error": "",
                                }, ""
                            last_err = f"{model}: empty response"
                        else:
                            try:
                                err_msg = (r.json().get("error") or {}).get("message") or r.text[:120]
                            except Exception:
                                err_msg = r.text[:120]
                            last_err = f"HTTP {r.status_code} ({model}): {err_msg[:110]}"
                            if r.status_code in (401, 403, 429):
                                break  # try next API key
                    except Exception as e:
                        last_err = f"{model}: {str(e)[:90]}"
    except Exception as e:
        last_err = str(e)[:120]
    return None, last_err


async def get_youtube_transcript(video_id_or_url: str, force: bool = False, allow_ai_fallback: bool = True) -> Dict[str, Any]:
    vid = _extract_yt_id(video_id_or_url)
    if not vid:
        return {"ok": False, "video_id": "", "text": "", "lang": "", "segments": [], "engine": "", "error": "Invalid YouTube video ID or URL."}

    now = time.time()
    if not force:
        ent = _YT_TRANSCRIPT_CACHE.get(vid)
        if ent and ent.get("ok") and (now - float(ent.get("ts", 0))) < YT_TRANSCRIPT_TTL_S:
            u_t, c_t, _ = _yt_gemini_quota_info(); return {**ent, "cached": True, "gemini_yt_used": u_t, "gemini_yt_cap": c_t}

    errors: List[str] = []

    # Tier 1: ScrapeCreators YouTube Transcript API (if key configured — zero Render IP block)
    sc_res = await _fetch_yt_scrapecreators(vid)
    if sc_res and sc_res.get("ok"):
        rec = {"ts": time.time(), "video_id": vid, "cached": False, **sc_res}
        _YT_TRANSCRIPT_CACHE[vid] = rec
        return rec

    # Tier 2: Supadata YouTube Transcript API (if key configured — zero Render IP block)
    sd_res = await _fetch_yt_supadata(vid)
    if sd_res and sd_res.get("ok"):
        rec = {"ts": time.time(), "video_id": vid, "cached": False, **sd_res}
        _YT_TRANSCRIPT_CACHE[vid] = rec
        return rec

    # Tier 3: YouTube InnerTube mobile/embedded caption extractor (free, avoids web watch-page blocks)
    it_res = await _fetch_yt_innertube(vid)
    if it_res and it_res.get("ok"):
        rec = {"ts": time.time(), "video_id": vid, "cached": False, **it_res}
        _YT_TRANSCRIPT_CACHE[vid] = rec
        return rec

    # Tier 4: youtube-transcript-api (with optional YT_PROXY_URL / WEBSHARE_PROXY_* or direct if not blocked)
    try:
        yt_res = await asyncio.wait_for(asyncio.to_thread(_sync_fetch_yt_transcript, vid), timeout=12)
        if yt_res.get("ok"):
            rec = {"ts": time.time(), "video_id": vid, "cached": False, **yt_res}
            _YT_TRANSCRIPT_CACHE[vid] = rec
            return rec
        if yt_res.get("error"):
            errors.append(yt_res["error"])
    except Exception as e:
        errors.append(f"Direct timeout: {str(e)[:80]}")

    # Tier 4.5: 0-Gemini-Cost Free Public Piped / Invidious Caption Mirrors (saves Gemini quota!)
    mir_res = await _fetch_yt_free_caption_mirrors(vid)
    if mir_res and mir_res.get("ok"):
        u_t, c_t, _ = _yt_gemini_quota_info()
        rec = {"ts": time.time(), "video_id": vid, "cached": False, "gemini_yt_used": u_t, "gemini_yt_cap": c_t, **mir_res}
        _YT_TRANSCRIPT_CACHE[vid] = rec
        return rec

    # Tier 5: Native Google Gemini YouTube Audio/Video Transcription (strict daily cap protects main AI quota!)
    if allow_ai_fallback:
        gem_res, gem_err = await _fetch_yt_gemini_native(vid)
        if gem_res and gem_res.get("ok"):
            u_t, c_t, _ = _yt_gemini_quota_info()
            rec = {"ts": time.time(), "video_id": vid, "cached": False, "gemini_yt_used": u_t, "gemini_yt_cap": c_t, **gem_res}
            _YT_TRANSCRIPT_CACHE[vid] = rec
            if len(_YT_TRANSCRIPT_CACHE) > 150:
                for old_k in sorted(_YT_TRANSCRIPT_CACHE, key=lambda k: _YT_TRANSCRIPT_CACHE[k]["ts"])[:35]:
                    _YT_TRANSCRIPT_CACHE.pop(old_k, None)
            return rec
        if gem_err:
            errors.append(f"Gemini YT: {gem_err}")

    # Do NOT poison the 6-hour cache with failed attempts!
    hint = (
        "YouTube blocked Render's cloud IP for direct captions. "
        "Add/verify GEMINI_API_KEY (recommended — transcribes any YouTube video natively with 0 IP block) "
        "or SCRAPECREATORS_API_KEY / YT_PROXY_URL in Render Environment."
    )
    err_detail = f"{hint} ({' | '.join(errors[:2])})" if errors else hint
    return {
        "ok": False, "video_id": vid, "text": "", "lang": "", "segments": [],
        "engine": "failed", "cached": False, "error": err_detail[:360],
    }


async def get_top_yt_speech_snippets(yt_items: List[Dict[str, Any]], max_videos: int = 3) -> List[Dict[str, str]]:
    """Extracts short speech excerpts from latest Rajasthan YouTube videos for AI Daily Digest enrichment (zero AI cost)."""
    vids = [it for it in yt_items if it.get("video_id")][:max_videos]
    if not vids:
        return []
    out: List[Dict[str, str]] = []
    for it in vids:
        tr = await get_youtube_transcript(it["video_id"], allow_ai_fallback=False)
        if tr.get("ok") and tr.get("text"):
            out.append({
                "author": it.get("author", "YouTube"),
                "title": (it.get("text") or "")[:140],
                "video_id": it["video_id"],
                "excerpt": tr["text"][:500],
            })
    return out
