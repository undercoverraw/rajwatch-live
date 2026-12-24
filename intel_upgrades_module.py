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
import os
import re
import time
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
    {"username": "zeerajasthan", "name": "Zee Rajasthan TG", "category": "NEWS"},
    {"username": "firstindianews", "name": "First India TG", "category": "NEWS"},
    {"username": "rajasthan_patrika", "name": "Rajasthan Patrika TG", "category": "NEWS"},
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
YT_TRANSCRIPT_TTL_S: int = 6 * 3600  # 6 hours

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
        return False, "Valid Facebook page username/slug dijiye (e.g. RajCMO)."
    if any(p["slug"].lower() == s.lower() for p in FB_WATCH_PAGES_DB):
        return False, f"Page '{s}' pehle se watchlist me hai."
    if len(FB_WATCH_PAGES_DB) >= 35:
        return False, "Max 35 FB pages allowed."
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
        return False, "Valid public Telegram channel username dijiye (e.g. zeerajasthan)."
    if any(c["username"].lower() == u.lower() for c in TG_CHANNELS_DB):
        return False, f"Channel @{u} pehle se added hai."
    if len(TG_CHANNELS_DB) >= 35:
        return False, "Max 35 Telegram channels allowed."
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
_TG_MSG_SPLIT_RX = re.compile(r'<div class="tgme_widget_message_wrap[^"]*">', re.I)
_TG_TEXT_RX = re.compile(r'<div class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>', re.S | re.I)
_TG_DATE_RX = re.compile(r'<time[^>]+datetime="([^"]+)"', re.I)
_TG_POST_RX = re.compile(r'data-post="([^"]+)"', re.I)
_TG_VIEWS_RX = re.compile(r'<span class="tgme_widget_message_views">([^<]+)</span>', re.I)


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

    cutoff = now - 24 * 3600

    async def _scrape_one(ch: Dict[str, str]) -> List[Dict[str, Any]]:
        uname = ch["username"]
        label = ch.get("name") or f"@{uname}"
        url = f"https://t.me/s/{uname}"
        try:
            r = await sem_get(url, kind="http", headers=_TG_HEADERS, timeout=9)
            if r.status_code != 200 or not r.text or "tgme_widget_message_wrap" not in r.text:
                return []
            blocks = _TG_MSG_SPLIT_RX.split(r.text)[1:]
            out: List[Dict[str, Any]] = []
            for blk in blocks[-15:]:
                m_txt = _TG_TEXT_RX.search(blk)
                if not m_txt:
                    continue
                txt = _clean_tg_html(m_txt.group(1))
                if len(txt) < 18:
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

    merged.sort(key=lambda x: x.get("ts", 0), reverse=True)
    if merged:
        _TG_CACHE["ts"] = time.time()
        _TG_CACHE["items"] = merged
        if health_ok_fn:
            health_ok_fn("Telegram RJ Channels", len(merged))
    elif health_fail_fn and not _TG_CACHE["items"]:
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
        # Trigger if 2+ platforms (with >=3 total neg posts) OR 3+ platforms immediately!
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
# 4. YOUTUBE SPEECH & DEBATE TRANSCRIPTS (Hindi + English, 6h Cached)
# ============================================================================
def _extract_yt_id(raw: str) -> str:
    s = (raw or "").strip()
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", s):
        return s
    m = re.search(r"(?:v=|youtu\.be/|shorts/|live/)([A-Za-z0-9_-]{11})", s)
    return m.group(1) if m else ""


def _sync_fetch_yt_transcript(video_id: str) -> Dict[str, Any]:
    try:
        from youtube_transcript_api import YouTubeTranscriptApi
    except Exception as e:
        return {"ok": False, "text": "", "lang": "", "segments": [], "error": f"youtube-transcript-api not installed ({e})"}

    langs = ["hi", "hi-IN", "en-IN", "en"]
    try:
        # Support both youtube-transcript-api v1.x (instance .fetch) and v0.6.x (static .get_transcript)
        if hasattr(YouTubeTranscriptApi, "get_transcript"):
            raw_segs = YouTubeTranscriptApi.get_transcript(video_id, languages=langs)
            lang_used = "hi/en"
        else:
            api = YouTubeTranscriptApi()
            fetched = api.fetch(video_id, languages=langs)
            lang_used = getattr(fetched, "language_code", "hi/en")
            raw_segs = [{"start": getattr(s, "start", 0), "text": getattr(s, "text", "")} for s in fetched]

        segs: List[Dict[str, Any]] = []
        parts: List[str] = []
        for s in (raw_segs or []):
            t = re.sub(r"\s+", " ", str(s.get("text") or "")).strip()
            if not t:
                continue
            st = int(float(s.get("start") or 0))
            mm, ss = divmod(st, 60)
            segs.append({"t": f"{mm:02d}:{ss:02d}", "start": st, "text": t})
            parts.append(t)

        full_text = " ".join(parts)[:12000].strip()
        if not full_text:
            return {"ok": False, "text": "", "lang": lang_used, "segments": [], "error": "Is video par captions/transcript available nahi hain."}
        return {"ok": True, "text": full_text, "lang": lang_used, "segments": segs[:120], "error": ""}
    except Exception as e:
        return {"ok": False, "text": "", "lang": "", "segments": [], "error": str(e)[:180]}


async def get_youtube_transcript(video_id_or_url: str, force: bool = False) -> Dict[str, Any]:
    vid = _extract_yt_id(video_id_or_url)
    if not vid:
        return {"ok": False, "video_id": "", "text": "", "lang": "", "segments": [], "error": "Invalid YouTube video ID or URL."}

    now = time.time()
    if not force:
        ent = _YT_TRANSCRIPT_CACHE.get(vid)
        if ent and (now - float(ent.get("ts", 0))) < YT_TRANSCRIPT_TTL_S:
            return {**ent, "cached": True}

    res = await asyncio.wait_for(asyncio.to_thread(_sync_fetch_yt_transcript, vid), timeout=15)
    rec = {"ts": time.time(), "video_id": vid, "cached": False, **res}
    _YT_TRANSCRIPT_CACHE[vid] = rec
    if len(_YT_TRANSCRIPT_CACHE) > 150:
        for old_k in sorted(_YT_TRANSCRIPT_CACHE, key=lambda k: _YT_TRANSCRIPT_CACHE[k]["ts"])[:35]:
            _YT_TRANSCRIPT_CACHE.pop(old_k, None)
    return rec


async def get_top_yt_speech_snippets(yt_items: List[Dict[str, Any]], max_videos: int = 3) -> List[Dict[str, str]]:
    """Extracts short speech excerpts from latest Rajasthan YouTube videos for AI Daily Digest enrichment."""
    vids = [it for it in yt_items if it.get("video_id")][:max_videos]
    if not vids:
        return []
    out: List[Dict[str, str]] = []
    for it in vids:
        tr = await get_youtube_transcript(it["video_id"])
        if tr.get("ok") and tr.get("text"):
            out.append({
                "author": it.get("author", "YouTube"),
                "title": (it.get("text") or "")[:140],
                "video_id": it["video_id"],
                "excerpt": tr["text"][:500],
            })
    return out
