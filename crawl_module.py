"""
CIU Watch — Integrated Smart Search, FB Date-Verified Fallback & Visual Meta Crawler (crawl_module.py)
======================================================================================================
Works automatically across CIU Watch Search, FB Automatic Fallback, FB Visual Political Feed & AI Deep Insight:
  Tier 1: Direct httpx fetch + clean article/meta + og:image + true creation_time extractor (0 credits!)
  Tier 2: Crawl4AI Cloud API (CRAWL4AI_API_KEY — /scrape, /tools/scrape, /search)
  Tier 3: ScrapingAnt API (SCRAPINGANT_API_KEY — /v2/markdown JSON parser, 1 cr plain / 10 cr JS)
  FB Fallback Engine: Whenever FB GraphQL cookies timeout/fail/pause, automatically pulls date-verified
    public Rajasthan Facebook posts via Crawl4AI Search + Free DDG/Bing FB Discovery + ScrapingAnt Public FB Pages,
    strictly enforces 24h/7d/30d windows (NEVER stamps fake current time!), extracts real post photos (og:image),
    and records every crawl event in RECENT_CRAWL_LOG for live visibility in Admin -> FB Pool!
"""
import asyncio
import email.utils
import hashlib
import html
import json
import os
import re
import time
import urllib.parse
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

IST = timezone(timedelta(hours=5, minutes=30))

CRAWL4AI_API_KEY: str = (os.getenv("CRAWL4AI_API_KEY", "") or os.getenv("CRAWL4AI_KEY", "")).strip().strip('"').strip("'")
CRAWL4AI_API_URL: str = (os.getenv("CRAWL4AI_API_URL", "https://api.crawl4ai.com/scrape").strip() or "https://api.crawl4ai.com/scrape")
SCRAPINGANT_API_KEY: str = os.getenv("SCRAPINGANT_API_KEY", "").strip().strip('"').strip("'")

CRAWL_CACHE_TTL: int = 2 * 3600       # 2-hour shared URL cache
FB_CRAWL_CACHE_TTL: int = 10 * 60     # 10-min FB fallback query cache
MAX_CRAWL_CACHE: int = 320

_CRAWL_CACHE: Dict[str, Dict[str, Any]] = {}
_CRAWL_LOCKS: Dict[str, asyncio.Lock] = {}
_FB_META_CACHE: Dict[str, Dict[str, Any]] = {}  # url -> {ts, image_url, desc, post_ts, date_only}
RECENT_CRAWL_LOG: List[Dict[str, Any]] = []     # Live ring buffer (last 35 events) shown in Admin -> FB Pool!

CRAWL_STATS: Dict[str, Any] = {
    "cache_hits": 0,
    "direct_ok": 0,
    "crawl4ai_ok": 0,
    "crawl4ai_search_ok": 0,
    "crawl4ai_fail": 0,
    "scrapingant_ok": 0,
    "scrapingant_fail": 0,
    "scrapingant_est_credits": 0,
    "ddg_fb_ok": 0,
    "bing_fb_ok": 0,
    "fb_crawler_calls": 0,
    "fb_crawler_ok": 0,
    "fb_crawler_items": 0,
    "fb_crawler_dropped_old": 0,
    "fb_images_found": 0,
    "posts_expanded": 0,
    "last_engine": "",
    "last_err": "",
    "last_fb_run_ts": 0.0,
}

_BOT_BLOCK_HINTS = (
    "just a moment", "cf-browser-verification", "attention required", "access denied",
    "enable javascript", "captcha", "verify you are human", "robot check",
    "you must log in to continue", "log into facebook", "log in or sign up to view",
)

_BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "hi-IN,hi;q=0.9,en-IN;q=0.8,en;q=0.7",
}

_JUNK_LINE_RX = re.compile(
    r"^(?:log\s*in|sign\s*up|forgot\s*account|create\s*new\s*account|cookie|privacy\s*policy|"
    r"terms\s*of|advertise|subscribe|follow\s*us|download\s*app|home|menu|search|share|comment|like|"
    r"see\s*more\s*of|related\s*articles|trending\s*now|all\s*rights\s*reserved|\*+\s*$|#+\s*$)",
    re.I,
)

_FB_BIO_JUNK_RX = re.compile(
    r"(?:\d[\d,\.]*\s*(?:likes?|followers?|talking about this|were here)|"
    r"official\s+(?:facebook\s+)?page\s+of|"
    r"log\s*in\s*or\s*sign\s*up\s*to\s*view|"
    r"see\s+posts,\s+photos\s+and\s+more\s+on\s+facebook|"
    r"join\s+facebook\s+to\s+connect)",
    re.I,
)

DEFAULT_FB_PUBLIC_PAGES: List[Tuple[str, str]] = [
    ("RajCMO", "CMO Rajasthan"),
    ("BJP4Rajasthan", "BJP Rajasthan"),
    ("INCRajasthan", "Rajasthan Pradesh Congress"),
    ("ZeeRajasthanNews", "Zee Rajasthan"),
    ("FirstIndiaNewsRajasthan", "First India News"),
    ("dainikbhaskar", "Dainik Bhaskar"),
    ("rajasthanpatrika", "Rajasthan Patrika"),
]
_FB_CRAWL_PAGE_TURN: int = 0

_MONTHS_MAP = {
    "jan": 1, "january": 1, "जनवरी": 1,
    "feb": 2, "february": 2, "फरवरी": 2,
    "mar": 3, "march": 3, "मार्च": 3,
    "apr": 4, "april": 4, "अप्रैल": 4,
    "may": 5, "मई": 5,
    "jun": 6, "june": 6, "जून": 6,
    "jul": 7, "july": 7, "जुलाई": 7,
    "aug": 8, "august": 8, "अगस्त": 8,
    "sep": 9, "sept": 9, "september": 9, "सितंबर": 9, "सितम्बर": 9,
    "oct": 10, "october": 10, "अक्टूबर": 10, "अक्तूबर": 10,
    "nov": 11, "november": 11, "नवंबर": 11, "नवम्बर": 11,
    "dec": 12, "december": 12, "दिसंबर": 12, "दिसम्बर": 12,
}
_REL_EN_RX = re.compile(
    r"\b(\d+|a|an)\s*(sec|secs|second|seconds|min|mins|minute|minutes|hr|hrs|hour|hours|day|days|wk|wks|week|weeks|mo|mos|month|months|yr|yrs|year|years)\s+ago\b",
    re.I,
)
_FB_COMPACT_REL_RX = re.compile(
    r"(?:^|[\s·•,|\-—(])(\d{1,2})\s*(m|min|mins|h|hr|hrs|d|w)(?=[\s·•,|\-—).]|$|\s*(?:like|comment|share|reaction))",
    re.I,
)
_REL_HI_RX = re.compile(
    r"(\d+)\s*(सेकंड|मिनट|घंटे|घंटा|दिन|सप्ताह|हफ्ते|महीने|महीना|साल)\s*(?:पहले|पूर्व)",
    re.I,
)
_MONTH_PAT = "|".join(re.escape(k) for k in sorted(_MONTHS_MAP.keys(), key=len, reverse=True))
_ABS_DMY_RX = re.compile(rf"\b(\d{{1,2}})\s+({_MONTH_PAT})\.?,?\s*(202[0-9])\b", re.I)
_ABS_MDY_RX = re.compile(rf"\b({_MONTH_PAT})\.?\s+(\d{{1,2}}),?\s*(202[0-9])\b", re.I)
_ABS_ISO_RX = re.compile(r"\b(202[0-9])-(\d{2})-(\d{2})(?:[T\s](\d{2}):(\d{2})(?::(\d{2}))?)?")
_URL_YMD_RX = re.compile(r"(?:/|[-_])(202[0-9])[-_/](\d{1,2})(?:[-_/](\d{1,2}))?(?:/|[-_.]|$)")


def _log_crawl(engine: str, action: str, target: str, ok: bool, detail: str = "", error: str = ""):
    now = time.time()
    rec = {
        "ts": now,
        "time_ist": datetime.fromtimestamp(now, tz=IST).strftime("%I:%M:%S %p"),
        "engine": engine[:36],
        "action": action[:28],
        "target": re.sub(r"\s+", " ", str(target or ""))[:110],
        "ok": bool(ok),
        "detail": re.sub(r"\s+", " ", str(detail or ""))[:140],
        "error": re.sub(r"\s+", " ", str(error or ""))[:150],
    }
    RECENT_CRAWL_LOG.insert(0, rec)
    if len(RECENT_CRAWL_LOG) > 35:
        del RECENT_CRAWL_LOG[35:]
    if ok:
        CRAWL_STATS["last_engine"] = engine
    elif error:
        CRAWL_STATS["last_err"] = f"{engine}: {error}"[:160]


def normalize_url(url: str) -> str:
    u = (url or "").strip()
    if not u:
        return ""
    if not re.match(r"^https?://", u, re.I) and "." in u and " " not in u:
        u = "https://" + u
    return u if re.match(r"^https?://[^\s/$.?#].[^\s]*$", u, re.I) else ""


def _parse_text_date(raw: Any) -> Tuple[Optional[float], bool]:
    """Parses real timestamps (unix, ISO, RFC2822, relative EN/HI, explicit EN/HI dates). Returns (ts, date_only)."""
    now_ts = time.time()
    if raw is None or raw == "":
        return None, False
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        fv = float(raw)
        if fv > 1e12:
            fv = fv / 1000.0
        if 1_400_000_000 <= fv <= now_ts + 3600:
            return min(fv, now_ts), False
        return None, False

    s = re.sub(r"\s+", " ", str(raw or "")).strip()
    if not s:
        return None, False

    if re.fullmatch(r"\d{10,13}", s):
        fv = float(s)
        if fv > 1e12:
            fv = fv / 1000.0
        if 1_400_000_000 <= fv <= now_ts + 3600:
            return min(fv, now_ts), False

    # RFC 2822 (Bing RSS pubDate, etc.)
    try:
        dt_r = email.utils.parsedate_to_datetime(s)
        if dt_r is not None:
            ts_r = (dt_r if dt_r.tzinfo else dt_r.replace(tzinfo=timezone.utc)).timestamp()
            if 1_400_000_000 <= ts_r <= now_ts + 86400:
                return min(ts_r, now_ts), False
    except Exception:
        pass

    low = s.lower()
    if "yesterday" in low or "कल" in s:
        return now_ts - 86400.0, True

    m_en = _REL_EN_RX.search(s)
    if m_en:
        q_raw = m_en.group(1).lower()
        num = 1 if q_raw in ("a", "an") else int(q_raw)
        unit = m_en.group(2).lower()
        mult = 1
        if unit.startswith("min"):
            mult = 60
        elif unit.startswith(("hr", "hour")):
            mult = 3600
        elif unit.startswith("day"):
            mult = 86400
        elif unit.startswith(("wk", "week")):
            mult = 7 * 86400
        elif unit.startswith("mo"):
            mult = 30 * 86400
        elif unit.startswith(("yr", "year")):
            mult = 365 * 86400
        return max(1_400_000_000.0, now_ts - num * mult), (mult >= 86400)

    m_hi = _REL_HI_RX.search(s)
    if m_hi:
        num = int(m_hi.group(1))
        unit = m_hi.group(2)
        mult_map = {"सेकंड": 1, "मिनट": 60, "घंटे": 3600, "घंटा": 3600, "दिन": 86400, "सप्ताह": 7 * 86400, "हफ्ते": 7 * 86400, "महीने": 30 * 86400, "महीना": 30 * 86400, "साल": 365 * 86400}
        mult = mult_map.get(unit, 86400)
        return max(1_400_000_000.0, now_ts - num * mult), (mult >= 86400)

    m_cmp = _FB_COMPACT_REL_RX.search(s)
    if m_cmp:
        num = int(m_cmp.group(1))
        u = m_cmp.group(2).lower()
        if u in ("m", "min", "mins") and 1 <= num <= 59:
            return max(1_400_000_000.0, now_ts - num * 60), False
        if u in ("h", "hr", "hrs") and 1 <= num <= 48:
            return max(1_400_000_000.0, now_ts - num * 3600), False
        if u == "d" and 1 <= num <= 30:
            return max(1_400_000_000.0, now_ts - num * 86400), True
        if u == "w" and 1 <= num <= 8:
            return max(1_400_000_000.0, now_ts - num * 7 * 86400), True

    m_iso = _ABS_ISO_RX.search(s)
    if m_iso:
        try:
            y, mo, d = int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))
            has_t = m_iso.group(4) is not None
            hh = int(m_iso.group(4)) if has_t else 12
            mm = int(m_iso.group(5)) if has_t else 0
            ss = int(m_iso.group(6) or 0) if has_t else 0
            dt = datetime(y, mo, d, hh, mm, ss, tzinfo=IST)
            return min(dt.timestamp(), now_ts), (not has_t)
        except Exception:
            pass

    m_dmy = _ABS_DMY_RX.search(s)
    if m_dmy:
        try:
            d, mo, y = int(m_dmy.group(1)), _MONTHS_MAP.get(m_dmy.group(2).lower(), 0), int(m_dmy.group(3))
            if mo and 1 <= d <= 31:
                dt = datetime(y, mo, min(d, 28 if mo == 2 else 30 if mo in (4, 6, 9, 11) else 31), 12, 0, tzinfo=IST)
                return min(dt.timestamp(), now_ts), True
        except Exception:
            pass

    m_mdy = _ABS_MDY_RX.search(s)
    if m_mdy:
        try:
            mo, d, y = _MONTHS_MAP.get(m_mdy.group(1).lower(), 0), int(m_mdy.group(2)), int(m_mdy.group(3))
            if mo and 1 <= d <= 31:
                dt = datetime(y, mo, min(d, 28 if mo == 2 else 30 if mo in (4, 6, 9, 11) else 31), 12, 0, tzinfo=IST)
                return min(dt.timestamp(), now_ts), True
        except Exception:
            pass

    return None, False


def extract_true_fb_timestamp(
    pub_raw: Any = None,
    title: str = "",
    snippet: str = "",
    url: str = "",
    raw_html: str = "",
) -> Tuple[Optional[float], bool]:
    """
    Extracts the genuine publication date/time of a Facebook post from all available signals.
    If an older explicit date appears inside snippet/URL/HTML (e.g. a 2025 post re-indexed recently),
    prefers the OLDER true post date so stale posts NEVER sneak in as '2s ago'!
    """
    candidates: List[Tuple[float, bool]] = []
    t_pub, do_pub = _parse_text_date(pub_raw)
    if t_pub is not None:
        candidates.append((t_pub, do_pub))

    for chunk in ((snippet or "")[:360], (title or "")[:160]):
        t_c, do_c = _parse_text_date(chunk)
        if t_c is not None:
            candidates.append((t_c, do_c))

    m_u = _URL_YMD_RX.search(url or "")
    if m_u:
        try:
            y, mo = int(m_u.group(1)), int(m_u.group(2))
            d = int(m_u.group(3)) if m_u.group(3) else 15
            if 1 <= mo <= 12 and 1 <= d <= 31:
                candidates.append((datetime(y, mo, min(d, 28), 12, 0, tzinfo=IST).timestamp(), True))
        except Exception:
            pass

    if raw_html:
        for pat in (
            r'"creation_time"\s*:\s*(\d{10})',
            r'"publish_time"\s*:\s*(\d{10})',
            r'"datePublished"\s*:\s*"([^"]+)"',
            r'property=["\']article:published_time["\'][^>]+content=["\']([^"\']+)["\']',
            r'data-utime=["\'](\d{10})["\']',
        ):
            m_h = re.search(pat, raw_html[:120000], re.I)
            if m_h:
                t_h, do_h = _parse_text_date(m_h.group(1))
                if t_h is not None:
                    candidates.append((t_h, do_h))
                    break

    if not candidates:
        return None, False

    candidates.sort(key=lambda x: x[0])
    oldest_ts, oldest_do = candidates[0]
    if t_pub is not None and (t_pub - oldest_ts) > 12 * 3600:
        return oldest_ts, oldest_do
    if t_pub is not None:
        return t_pub, do_pub
    return oldest_ts, oldest_do


def _window_max_age_s(window: str) -> Optional[float]:
    w = (window or "7d").strip().lower()
    if w == "24h":
        return 26 * 3600.0
    if w == "7d":
        return 7.5 * 86400.0
    if w == "30d":
        return 31 * 86400.0
    return None


def _is_fb_non_post_url(link: str) -> bool:
    try:
        p = urllib.parse.urlparse(link or "")
    except Exception:
        return True
    path = (p.path or "").strip("/")
    qs = (p.query or "").lower()
    if not path:
        return True
    if any(k in qs for k in ("story_fbid=", "fbid=", "v=", "pfbid")):
        return False
    segs = [s for s in path.split("/") if s]
    low_segs = [s.lower() for s in segs]
    if low_segs[-1] in ("about", "followers", "following", "friends", "photos", "videos", "reels", "events", "mentions", "reviews", "community", "members", "media", "albums", "likes"):
        return True
    if len(segs) == 1:
        return True
    if len(segs) == 2 and low_segs[0] in ("groups", "people", "pages", "p", "public", "profile.php"):
        return True
    return False


def _clean_markdown_text(md: str, max_chars: int = 3000) -> str:
    """Converts noisy crawled Markdown into clean, readable news/post prose."""
    if not md:
        return ""
    s = html.unescape(md)
    s = re.sub(r"!\[[^\]]*\]\([^)]+\)", " ", s)
    s = re.sub(r"\[([^\]]{1,160})\]\([^)]+\)", r"\1", s)
    s = re.sub(r"https?://\S+", " ", s)
    s = re.sub(r"[#*_`>|]+", " ", s)
    lines: List[str] = []
    seen: Set[str] = set()
    for ln in s.splitlines():
        clean = re.sub(r"\s+", " ", ln).strip()
        if len(clean) < 25 or _JUNK_LINE_RX.match(clean):
            continue
        k = clean.lower()[:60]
        if k in seen:
            continue
        seen.add(k)
        lines.append(clean)
    return "\n".join(lines)[:max_chars].strip()


def _extract_meta_desc(raw_html: str) -> str:
    """Extracts og:description / twitter:description / meta description (very reliable on FB & Hindi news)."""
    if not raw_html:
        return ""
    candidates: List[str] = []
    for pat in (
        r'<meta[^>]+property=["\']og:description["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:description["\']',
        r'<meta[^>]+name=["\']description["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+name=["\']description["\']',
    ):
        for m in re.finditer(pat, raw_html[:50000], re.I):
            val = re.sub(r"\s+", " ", html.unescape(m.group(1))).strip()
            if len(val) >= 35 and not _looks_blocked(val):
                candidates.append(val)
    if not candidates:
        return ""
    return max(candidates, key=len)


def _extract_og_image(raw_html: str) -> str:
    """0-credit extraction of post photo (og:image / twitter:image / scontent), filtering generic FB icons."""
    if not raw_html:
        return ""
    bad_hints = (
        "rsrc.php", "static.xx.fbcdn", "fb_icon", "facebook_icon", "emoji.php",
        "/images/fb_icon", "default_avatar", "safe_image.php?d=",
    )
    for pat in (
        r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:image["\']',
        r'<meta[^>]+name=["\']twitter:image["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+name=["\']twitter:image["\']',
    ):
        for m in re.finditer(pat, raw_html[:65000], re.I):
            u = html.unescape(m.group(1)).strip()
            low = u.lower()
            if u.startswith("http") and not any(b in low for b in bad_hints):
                return u
    # Fallback: look for scontent photo URL in public FB HTML
    m_sc = re.search(r'(https://scontent[^\s"\'<>\\]+?\.(?:jpg|jpeg|png|webp)[^\s"\'<>\\]*)', raw_html[:120000], re.I)
    if m_sc:
        u = html.unescape(m_sc.group(1)).replace("\\/", "/")
        if not any(b in u.lower() for b in bad_hints):
            return u
    return ""


async def enrich_fb_visual_meta(url: str, sem_get: Callable[..., Any]) -> Dict[str, Any]:
    """
    Lightweight 0-credit Direct HTTP metadata fetcher for public Facebook posts (2h cached).
    Extracts real photo (image_url), clean og:description, and true post timestamp (post_ts, date_only).
    """
    u = normalize_url(url)
    if not u or ("facebook.com" not in u.lower() and "fb.com" not in u.lower()):
        return {}
    now = time.time()
    ent = _FB_META_CACHE.get(u)
    if ent and (now - float(ent.get("ts", 0))) < CRAWL_CACHE_TTL:
        return ent

    res: Dict[str, Any] = {"ts": now, "image_url": "", "desc": "", "post_ts": None, "date_only": False}
    try:
        hdrs = dict(_BROWSER_HEADERS)
        hdrs["User-Agent"] = "facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)"
        r = await sem_get(u, kind="http", headers=hdrs, timeout=6)
        raw = r.text if (r.status_code == 200 and r.text) else ""
        if not raw or len(raw) < 400:
            r2 = await sem_get(u, kind="http", headers=_BROWSER_HEADERS, timeout=6)
            if r2.status_code == 200 and r2.text:
                raw = r2.text
        if raw:
            img = _extract_og_image(raw)
            desc = _extract_meta_desc(raw)
            pts, pdo = extract_true_fb_timestamp(url=u, snippet=desc, raw_html=raw)
            res["image_url"] = img
            res["desc"] = desc
            res["post_ts"] = pts
            res["date_only"] = pdo
            if img:
                CRAWL_STATS["fb_images_found"] += 1
    except Exception:
        pass

    _FB_META_CACHE[u] = res
    if len(_FB_META_CACHE) > MAX_CRAWL_CACHE:
        for old_k in sorted(_FB_META_CACHE, key=lambda k: _FB_META_CACHE[k]["ts"])[:60]:
            _FB_META_CACHE.pop(old_k, None)
    return res


def _html_to_clean_text(raw_html: str, max_chars: int = 3000) -> str:
    if not raw_html:
        return ""
    meta_desc = _extract_meta_desc(raw_html)
    body = raw_html
    m_art = re.search(r"<article[^>]*>(.*?)</article>", body, re.S | re.I)
    if m_art and len(m_art.group(1)) > 200:
        body = m_art.group(1)
    else:
        m_main = re.search(r"<main[^>]*>(.*?)</main>", body, re.S | re.I)
        if m_main and len(m_main.group(1)) > 200:
            body = m_main.group(1)

    body = re.sub(r"<(script|style|noscript|svg|iframe|header|footer|nav|aside)[^>]*>.*?</\1>", " ", body, flags=re.S | re.I)
    body = re.sub(r"</(p|div|li|h1|h2|h3|h4|br|tr)>", "\n", body, flags=re.I)
    body = re.sub(r"<[^>]+>", " ", body)
    body = html.unescape(body)
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in body.splitlines()]
    lines = [ln for ln in lines if len(ln) >= 25 and not _JUNK_LINE_RX.match(ln)]
    text = "\n".join(lines)[:max_chars].strip()
    if len(meta_desc) > len(text):
        return meta_desc[:max_chars]
    return text


def _looks_blocked(raw: str) -> bool:
    low = (raw or "")[:4000].lower()
    return any(h in low for h in _BOT_BLOCK_HINTS)


def _get_crawl4ai_key() -> str:
    return (os.getenv("CRAWL4AI_API_KEY", "") or os.getenv("CRAWL4AI_KEY", "") or CRAWL4AI_API_KEY).strip().strip('"').strip("'")


def _get_scrapingant_key() -> str:
    return (os.getenv("SCRAPINGANT_API_KEY", "") or SCRAPINGANT_API_KEY).strip().strip('"').strip("'")


async def _try_direct_http(url: str, sem_get: Callable[..., Any]) -> Tuple[Optional[str], str, Optional[float]]:
    try:
        r = await sem_get(url, kind="http", headers=_BROWSER_HEADERS, timeout=7)
        if r.status_code == 200 and r.text:
            img = _extract_og_image(r.text)
            pts, _ = extract_true_fb_timestamp(url=url, raw_html=r.text)
            if not _looks_blocked(r.text):
                txt = _html_to_clean_text(r.text)
                if len(txt) >= 160:
                    CRAWL_STATS["direct_ok"] += 1
                    _log_crawl("Direct HTTP", "SCRAPE", url, True, f"{len(txt)} chars (0 cr)")
                    return txt, img, pts
            else:
                meta = _extract_meta_desc(r.text)
                if len(meta) >= 75:
                    CRAWL_STATS["direct_ok"] += 1
                    _log_crawl("Direct Meta", "SCRAPE", url, True, f"{len(meta)} chars og:desc (0 cr)")
                    return meta, img, pts
    except Exception:
        pass
    return None, "", None


async def _try_crawl4ai(url: str, sem_post: Callable[..., Any]) -> Tuple[Optional[str], str]:
    key = _get_crawl4ai_key()
    if not key:
        return None, ""
    primary = (os.getenv("CRAWL4AI_API_URL", "") or CRAWL4AI_API_URL).strip()
    endpoints = [primary]
    if "/tools/scrape" not in primary:
        endpoints.append("https://api.crawl4ai.com/tools/scrape")

    last_err = ""
    for ep in endpoints:
        try:
            r = await sem_post(
                ep,
                kind="http",
                headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                json={"url": url},
                timeout=14,
            )
            if r.status_code == 200:
                data = r.json()
                md = ""
                if isinstance(data, dict):
                    md = str(
                        data.get("markdown")
                        or (data.get("data") or {}).get("markdown")
                        or data.get("text")
                        or data.get("content")
                        or ""
                    ).strip()
                    if not md and isinstance(data.get("results"), list) and data["results"]:
                        first = data["results"][0] or {}
                        md = str(first.get("markdown") or first.get("text") or "").strip()
                cleaned = _clean_markdown_text(md)
                if len(cleaned) >= 85 and not _looks_blocked(cleaned):
                    CRAWL_STATS["crawl4ai_ok"] += 1
                    _log_crawl("Crawl4AI", "SCRAPE", url, True, f"{len(cleaned)} chars")
                    return cleaned, ""
                last_err = "Empty/login-walled content"
                continue
            last_err = f"HTTP {r.status_code}: {(r.text or '')[:90]}"
            if r.status_code in (401, 402, 403, 429):
                break
        except Exception as e:
            last_err = str(e)[:100]

    CRAWL_STATS["crawl4ai_fail"] += 1
    _log_crawl("Crawl4AI", "SCRAPE", url, False, "", last_err)
    return None, f"Crawl4AI: {last_err}"


async def _try_scrapingant(url: str, sem_get: Callable[..., Any], allow_js: bool = False) -> Tuple[Optional[str], str]:
    key = _get_scrapingant_key()
    if not key:
        return None, ""

    modes = [("false", 1)]
    if allow_js:
        modes.append(("true", 10))

    last_err = ""
    for br_flag, default_cost in modes:
        params: Dict[str, Any] = {
            "url": url,
            "browser": br_flag,
            "timeout": 20,
        }
        if br_flag == "true":
            params["block_resource"] = ["image", "media", "font"]
        try:
            r = await sem_get(
                "https://api.scrapingant.com/v2/markdown",
                kind="http",
                headers={"x-api-key": key, "Accept": "application/json"},
                params=params,
                timeout=24,
            )
            if r.status_code == 200 and r.text:
                raw_md = ""
                try:
                    j = r.json()
                    if isinstance(j, dict):
                        raw_md = str(j.get("markdown") or j.get("content") or j.get("text") or "").strip()
                except Exception:
                    raw_md = r.text.strip()

                cleaned = _clean_markdown_text(raw_md)
                if len(cleaned) >= 85 and not _looks_blocked(cleaned):
                    try:
                        real_cost = int(r.headers.get("Ant-credits-cost") or r.headers.get("ant-credits-cost") or default_cost)
                    except Exception:
                        real_cost = default_cost
                    CRAWL_STATS["scrapingant_ok"] += 1
                    CRAWL_STATS["scrapingant_est_credits"] += max(1, real_cost)
                    eng = f"ScrapingAnt ({'JS' if br_flag == 'true' else 'Plain'})"
                    _log_crawl(eng, "SCRAPE", url, True, f"{len(cleaned)} chars ({real_cost} cr)")
                    return cleaned, ""
                last_err = "Short/blocked markdown"
            else:
                last_err = f"HTTP {r.status_code}: {(r.text or '')[:90]}"
                if r.status_code in (401, 402, 403, 429):
                    break
        except Exception as e:
            last_err = str(e)[:100]

    CRAWL_STATS["scrapingant_fail"] += 1
    _log_crawl("ScrapingAnt", "SCRAPE", url, False, "", last_err)
    return None, f"ScrapingAnt: {last_err}"


async def read_article_text(
    url: str,
    sem_get: Callable[..., Any],
    sem_post: Callable[..., Any],
    allow_js: bool = False,
    force: bool = False,
    max_chars: int = 2400,
) -> Dict[str, Any]:
    """
    Fetches clean full article/post text + image_url + post_ts with 3-tier credit-saving fallback + 2h cache.
    Returns {"ok": bool, "engine": str, "text": str, "image_url": str, "post_ts": float|None, "cached": bool, "error": str}.
    """
    u = normalize_url(url)
    if not u:
        return {"ok": False, "engine": "", "text": "", "image_url": "", "post_ts": None, "cached": False, "error": "Invalid URL"}

    now = time.time()
    if not force:
        ent = _CRAWL_CACHE.get(u)
        if ent and (now - float(ent.get("ts", 0))) < CRAWL_CACHE_TTL:
            CRAWL_STATS["cache_hits"] += 1
            return {
                "ok": bool(ent.get("text")), "engine": ent.get("engine", ""), "text": str(ent.get("text") or "")[:max_chars],
                "image_url": ent.get("image_url", ""), "post_ts": ent.get("post_ts"), "cached": True, "error": "",
            }

    lock = _CRAWL_LOCKS.setdefault(u, asyncio.Lock())
    async with lock:
        if not force:
            ent2 = _CRAWL_CACHE.get(u)
            if ent2 and (time.time() - float(ent2.get("ts", 0))) < CRAWL_CACHE_TTL:
                CRAWL_STATS["cache_hits"] += 1
                return {
                    "ok": bool(ent2.get("text")), "engine": ent2.get("engine", ""), "text": str(ent2.get("text") or "")[:max_chars],
                    "image_url": ent2.get("image_url", ""), "post_ts": ent2.get("post_ts"), "cached": True, "error": "",
                }

        is_fb = "facebook.com" in u.lower() or "fb.com" in u.lower()
        txt: Optional[str] = None
        img_url = ""
        post_ts: Optional[float] = None
        engine_used = ""
        errs: List[str] = []

        txt, img_url, post_ts = await _try_direct_http(u, sem_get)
        if txt:
            engine_used = "Direct HTTP"

        if not txt:
            txt, e1 = await _try_crawl4ai(u, sem_post)
            if txt:
                engine_used = "Crawl4AI Cloud"
            elif e1:
                errs.append(e1)

        if not txt:
            txt, e2 = await _try_scrapingant(u, sem_get, allow_js=(allow_js or is_fb))
            if txt:
                engine_used = "ScrapingAnt"
            elif e2:
                errs.append(e2)

        final_txt = (txt or "")[:max_chars]
        if final_txt:
            _CRAWL_CACHE[u] = {"ts": time.time(), "engine": engine_used, "text": final_txt, "image_url": img_url, "post_ts": post_ts}
            if len(_CRAWL_CACHE) > MAX_CRAWL_CACHE:
                for old_u in sorted(_CRAWL_CACHE, key=lambda k: _CRAWL_CACHE[k]["ts"])[:50]:
                    _CRAWL_CACHE.pop(old_u, None)
            return {"ok": True, "engine": engine_used, "text": final_txt, "image_url": img_url, "post_ts": post_ts, "cached": False, "error": ""}

        return {"ok": False, "engine": "", "text": "", "image_url": img_url, "post_ts": post_ts, "cached": False, "error": " | ".join(errs)[:180] or "Unable to extract page text"}


async def search_web_crawl4ai(
    query: str,
    sem_post: Callable[..., Any],
    max_items: int = 8,
    force: bool = False,
) -> List[Dict[str, Any]]:
    """Uses Crawl4AI Cloud /search (CRAWL4AI_API_KEY) directly inside CIU Watch search & FB fallback."""
    key = _get_crawl4ai_key()
    q = re.sub(r"\s+", " ", (query or "").strip())[:160]
    if not key or len(q) < 2:
        return []
    cache_k = f"c4search:{q.lower()}"
    if not force:
        ent = _CRAWL_CACHE.get(cache_k)
        if ent and (time.time() - float(ent.get("ts", 0))) < 1800:
            CRAWL_STATS["cache_hits"] += 1
            return list(ent.get("rows") or [])[:max_items]

    last_err = ""
    for ep in ("https://api.crawl4ai.com/search", "https://api.crawl4ai.com/tools/search"):
        try:
            r = await sem_post(
                ep,
                kind="http",
                headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                json={"query": q, "limit": max_items},
                timeout=12,
            )
            if r.status_code != 200:
                last_err = f"HTTP {r.status_code}: {(r.text or '')[:80]}"
                if r.status_code in (401, 402, 403, 429):
                    break
                continue
            data = r.json()
            raw_list = []
            if isinstance(data, dict):
                raw_list = data.get("results") or data.get("rows") or (data.get("data") or {}).get("results") or []
            elif isinstance(data, list):
                raw_list = data
            rows: List[Dict[str, Any]] = []
            for row in raw_list[:max_items]:
                if not isinstance(row, dict):
                    continue
                u = normalize_url(str(row.get("url") or row.get("link") or ""))
                title = re.sub(r"\s+", " ", str(row.get("title") or "")).strip()
                snip = re.sub(r"\s+", " ", str(row.get("snippet") or row.get("description") or row.get("markdown") or "")).strip()
                text = f"{title} — {snip}" if (title and snip and title[:20].lower() not in snip.lower()) else (snip or title)
                pub_raw = row.get("published_date") or row.get("date") or row.get("published") or row.get("timestamp") or ""
                img = str(row.get("image") or row.get("thumbnail") or row.get("image_url") or "").strip()
                if len(text) >= 15 and u:
                    rows.append({
                        "title": title[:200], "snippet": text[:900], "url": u,
                        "author": str(row.get("source") or "Web Search")[:60],
                        "pub_raw": pub_raw, "image_url": img if img.startswith("http") else "",
                    })
            if rows:
                CRAWL_STATS["crawl4ai_search_ok"] += 1
                _log_crawl("Crawl4AI Search", "SEARCH", q, True, f"{len(rows)} results")
                _CRAWL_CACHE[cache_k] = {"ts": time.time(), "rows": rows, "text": "", "engine": "Crawl4AI Search"}
                return rows
            last_err = "0 results returned"
        except Exception as e:
            last_err = str(e)[:90]

    CRAWL_STATS["crawl4ai_fail"] += 1
    _log_crawl("Crawl4AI Search", "SEARCH", q, False, "", last_err or "No results")
    return []


# ==============================================================================
# AUTOMATIC DATE-VERIFIED FACEBOOK FALLBACK CRAWLER
# ==============================================================================
def _fb_author_from_url(url: str, title: str = "") -> str:
    try:
        p = urllib.parse.urlparse(url or "")
        parts = [seg for seg in (p.path or "").split("/") if seg]
        if parts:
            first = parts[0].lower()
            if first not in ("watch", "reel", "reels", "groups", "story.php", "permalink.php", "photo", "photo.php", "share", "p", "posts", "videos", "search"):
                return parts[0].replace(".", " ").strip()[:60]
    except Exception:
        pass
    if title:
        for sep in (" - ", " | ", " : "):
            if sep in title:
                cand = title.split(sep, 1)[0].strip()
                if 2 <= len(cand) <= 55:
                    return cand
    return "Facebook Rajasthan"


def _unwrap_ddg_url(href: str) -> str:
    raw = html.unescape((href or "").strip())
    if "uddg=" in raw:
        try:
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(raw).query)
            if qs.get("uddg"):
                return urllib.parse.unquote(qs["uddg"][0])
        except Exception:
            pass
    if raw.startswith("//"):
        return "https:" + raw
    return raw


async def _fb_discover_ddg_html(query: str, sem_get: Callable[..., Any], window: str = "7d", max_items: int = 12) -> List[Dict[str, Any]]:
    """0-Cost Free DuckDuckGo HTML Facebook Discovery with time-window df=d/w/m and true date parsing."""
    df_map = {"24h": "d", "7d": "w", "30d": "m"}
    df = df_map.get((window or "7d").lower(), "")
    url = f"https://html.duckduckgo.com/html/?q={urllib.parse.quote(query)}" + (f"&df={df}" if df else "")
    try:
        r = await sem_get(url, kind="http", headers=_BROWSER_HEADERS, timeout=10)
        if r.status_code != 200 or not r.text:
            _log_crawl("DDG FB Crawler", "FB_SEARCH", query, False, "", f"HTTP {r.status_code}")
            return []
        blocks = re.split(r'<div[^>]+class="[^"]*result\b[^"]*"', r.text, flags=re.I)[1:]
        rows: List[Dict[str, Any]] = []
        seen_u: Set[str] = set()
        for blk in blocks[:24]:
            m_a = re.search(r'<a[^>]+class="[^"]*result__a[^"]*"[^>]+href="([^"]+)"[^>]*>(.*?)</a>', blk, re.S | re.I)
            if not m_a:
                continue
            link = normalize_url(_unwrap_ddg_url(m_a.group(1)))
            if not link or "facebook.com" not in link.lower() or _is_fb_non_post_url(link):
                continue
            u_key = link.split("?")[0].lower()
            if u_key in seen_u:
                continue
            title = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_a.group(2)))).strip()
            m_s = re.search(r'class="[^"]*result__snippet[^"]*"[^>]*>(.*?)</(?:a|div|span)>', blk, re.S | re.I)
            snip = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_s.group(1)))).strip() if m_s else ""
            m_ts = re.search(r'class="[^"]*result__timestamp[^"]*"[^>]*>(.*?)</(?:span|div)>', blk, re.S | re.I)
            pub_raw = re.sub(r"<[^>]+>", " ", html.unescape(m_ts.group(1))).strip() if m_ts else ""
            txt = f"{title} — {snip}" if (title and snip and title[:20].lower() not in snip.lower()) else (snip or title)
            if len(txt) < 18:
                continue
            pts, pdo = extract_true_fb_timestamp(pub_raw=pub_raw, title=title, snippet=snip, url=link)
            seen_u.add(u_key)
            rows.append({
                "author": _fb_author_from_url(link, title), "text": txt[:1400], "url": link,
                "engine": "DDG FB Crawler", "post_ts": pts, "date_only": pdo, "image_url": "",
            })
            if len(rows) >= max_items:
                break
        if rows:
            CRAWL_STATS["ddg_fb_ok"] += 1
            _log_crawl("DDG FB Crawler", "FB_SEARCH", query, True, f"{len(rows)} FB candidates (0 cr)")
        else:
            _log_crawl("DDG FB Crawler", "FB_SEARCH", query, False, "", "0 FB matches on DDG")
        return rows
    except Exception as e:
        _log_crawl("DDG FB Crawler", "FB_SEARCH", query, False, "", str(e)[:100])
        return []


def _unwrap_bing_link(raw_url: str) -> str:
    u = html.unescape(raw_url or "").strip()
    if not u:
        return ""
    if "bing.com/news/apiclick" in u.lower():
        try:
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(u).query)
            if qs.get("url") and qs["url"][0].startswith("http"):
                return qs["url"][0]
        except Exception:
            pass
    if "bing.com/ck/a" in u.lower():
        try:
            import base64
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(u).query)
            u_param = (qs.get("u") or [""])[0]
            if u_param.startswith("a1"):
                b64 = u_param[2:]
                b64 += "=" * (-len(b64) % 4)
                dec = base64.urlsafe_b64decode(b64).decode("utf-8", errors="ignore")
                if dec.startswith("http"):
                    return dec
        except Exception:
            pass
    return u


async def _fb_discover_bing_rss(query: str, sem_get: Callable[..., Any], window: str = "7d", max_items: int = 12) -> List[Dict[str, Any]]:
    """0-Cost Free Bing Web + Bing News RSS Facebook Discovery (uses native Bing freshness filters instead of Google after:)."""
    q_clean = re.sub(r"\bafter:\d{4}-\d{2}-\d{2}\b", " ", query or "").strip()
    q_clean = re.sub(r"\s+", " ", q_clean)
    win = (window or "7d").lower()
    ez_map = {"24h": "ez1", "7d": "ez2", "30d": "ez3"}
    ez = ez_map.get(win, "")
    news_int = {"24h": "7", "7d": "8", "30d": "9"}.get(win, "")

    urls = [
        ("Bing FB Web", f"https://www.bing.com/search?q={urllib.parse.quote(q_clean)}&format=rss&cc=IN&setlang=en" + (f"&filters=ex1%3a%22{ez}%22" if ez else "")),
        ("Bing FB News", f"https://www.bing.com/news/search?q={urllib.parse.quote(q_clean)}&format=rss&mkt=en-IN&cc=IN" + (f"&qft=interval%3d%22{news_int}%22" if news_int else "")),
    ]
    rows: List[Dict[str, Any]] = []
    seen_u: Set[str] = set()
    for eng_lbl, url in urls:
        try:
            r = await sem_get(url, kind="http", headers=_BROWSER_HEADERS, timeout=10)
            if r.status_code != 200 or not r.text or "<item>" not in r.text:
                continue
            items_raw = re.findall(r"<item>(.*?)</item>", r.text, re.S | re.I)
            for blk in items_raw[:24]:
                m_t = re.search(r"<title>(.*?)</title>", blk, re.S | re.I)
                m_l = re.search(r"<link>(.*?)</link>", blk, re.S | re.I)
                m_d = re.search(r"<description>(.*?)</description>", blk, re.S | re.I)
                m_p = re.search(r"<pubDate>(.*?)</pubDate>", blk, re.S | re.I)
                link = normalize_url(_unwrap_bing_link(m_l.group(1))) if m_l else ""
                if not link or "facebook.com" not in link.lower() or _is_fb_non_post_url(link):
                    continue
                u_key = link.split("?")[0].lower()
                if u_key in seen_u:
                    continue
                title = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_t.group(1)))).strip() if m_t else ""
                desc = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_d.group(1)))).strip() if m_d else ""
                pub_raw = html.unescape(m_p.group(1)).strip() if m_p else ""
                txt = f"{title} — {desc}" if (title and desc and title[:20].lower() not in desc.lower()) else (desc or title)
                if len(txt) < 18 or _FB_BIO_JUNK_RX.search(txt):
                    continue
                pts, pdo = extract_true_fb_timestamp(pub_raw=pub_raw, title=title, snippet=desc, url=link)
                seen_u.add(u_key)
                rows.append({
                    "author": _fb_author_from_url(link, title), "text": txt[:1400], "url": link,
                    "engine": eng_lbl, "post_ts": pts, "date_only": pdo, "image_url": "",
                })
                if len(rows) >= max_items:
                    break
        except Exception as e:
            _log_crawl(eng_lbl, "FB_SEARCH", q_clean, False, "", str(e)[:100])
        if len(rows) >= max_items:
            break

    # Retry Bing Web RSS without freshness filter if strict ez1/ez2 returned 0 (dates are still strictly checked afterwards!)
    if not rows and ez:
        try:
            u_plain = f"https://www.bing.com/search?q={urllib.parse.quote(q_clean)}&format=rss&cc=IN&setlang=en"
            r = await sem_get(u_plain, kind="http", headers=_BROWSER_HEADERS, timeout=10)
            if r.status_code == 200 and r.text and "<item>" in r.text:
                for blk in re.findall(r"<item>(.*?)</item>", r.text, re.S | re.I)[:24]:
                    m_t = re.search(r"<title>(.*?)</title>", blk, re.S | re.I)
                    m_l = re.search(r"<link>(.*?)</link>", blk, re.S | re.I)
                    m_d = re.search(r"<description>(.*?)</description>", blk, re.S | re.I)
                    m_p = re.search(r"<pubDate>(.*?)</pubDate>", blk, re.S | re.I)
                    link = normalize_url(_unwrap_bing_link(m_l.group(1))) if m_l else ""
                    if not link or "facebook.com" not in link.lower() or _is_fb_non_post_url(link):
                        continue
                    u_key = link.split("?")[0].lower()
                    if u_key in seen_u:
                        continue
                    title = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_t.group(1)))).strip() if m_t else ""
                    desc = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_d.group(1)))).strip() if m_d else ""
                    pub_raw = html.unescape(m_p.group(1)).strip() if m_p else ""
                    txt = f"{title} — {desc}" if (title and desc and title[:20].lower() not in desc.lower()) else (desc or title)
                    if len(txt) < 18:
                        continue
                    pts, pdo = extract_true_fb_timestamp(pub_raw=pub_raw, title=title, snippet=desc, url=link)
                    seen_u.add(u_key)
                    rows.append({
                        "author": _fb_author_from_url(link, title), "text": txt[:1400], "url": link,
                        "engine": "Bing FB Crawler", "post_ts": pts, "date_only": pdo, "image_url": "",
                    })
                    if len(rows) >= max_items:
                        break
        except Exception:
            pass

    if rows:
        CRAWL_STATS["bing_fb_ok"] += 1
        _log_crawl("Bing FB Crawler", "FB_SEARCH", q_clean, True, f"{len(rows)} FB candidates (0 cr)")
    return rows


async def _fb_discover_gnews_rss(query: str, sem_get: Callable[..., Any], window: str = "7d", max_items: int = 10) -> List[Dict[str, Any]]:
    """0-Cost Google News RSS site:facebook.com backup (always includes verified <pubDate>)."""
    q_clean = re.sub(r"\bafter:\d{4}-\d{2}-\d{2}\b", " ", query or "").strip()
    when_tok = {"24h": "when:1d", "7d": "when:7d", "30d": "when:30d"}.get((window or "7d").lower(), "when:7d")
    url = f"https://news.google.com/rss/search?q={urllib.parse.quote(q_clean + ' ' + when_tok)}&hl=en-IN&gl=IN&ceid=IN:en"
    try:
        r = await sem_get(url, kind="http", headers=_BROWSER_HEADERS, timeout=8)
        if r.status_code != 200 or not r.text or "<item>" not in r.text:
            return []
        rows: List[Dict[str, Any]] = []
        seen_u: Set[str] = set()
        for blk in re.findall(r"<item>(.*?)</item>", r.text, re.S | re.I)[:18]:
            m_t = re.search(r"<title>(.*?)</title>", blk, re.S | re.I)
            m_l = re.search(r"<link>(.*?)</link>", blk, re.S | re.I)
            m_p = re.search(r"<pubDate>(.*?)</pubDate>", blk, re.S | re.I)
            link = normalize_url(html.unescape(m_l.group(1)).strip()) if m_l else ""
            title = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_t.group(1)))).strip() if m_t else ""
            pub_raw = html.unescape(m_p.group(1)).strip() if m_p else ""
            if not link or len(title) < 15:
                continue
            # Keep only Facebook-referenced items
            if "facebook.com" not in link.lower() and "facebook" not in title.lower():
                continue
            u_key = link.split("?")[0].lower()
            if u_key in seen_u:
                continue
            pts, pdo = extract_true_fb_timestamp(pub_raw=pub_raw, title=title, snippet="", url=link)
            seen_u.add(u_key)
            rows.append({
                "author": _fb_author_from_url(link, title), "text": title[:1400], "url": link,
                "engine": "GN FB Index", "post_ts": pts, "date_only": pdo, "image_url": "",
            })
            if len(rows) >= max_items:
                break
        return rows
    except Exception:
        return []





async def search_fb_via_crawler(
    query: str,
    sem_get: Callable[..., Any],
    sem_post: Callable[..., Any],
    scope: str = "all",
    rajasthan_only: bool = True,
    max_items: int = 12,
    force: bool = False,
    window: str = "7d",
    build_item_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    enrich_fn: Optional[Callable[[Dict[str, Any]], Any]] = None,
    health_ok_fn: Optional[Callable[[str, int], None]] = None,
    health_fail_fn: Optional[Callable[[str, Any], None]] = None,
) -> Tuple[List[Dict[str, Any]], str]:
    """
    Automatic Date-Verified FB Fallback Crawler:
      - Runs whenever FB GraphQL fails / times out / is paused / returns sparse results!
      - Strictly parses REAL post timestamps (from Bing pubDate, DDG/snippet dates, Crawl4AI dates, and Direct FB HTML creation_time).
      - NEVER fabricates time.time() for old posts! Drops stale/undated items outside `window`.
      - Extracts real post photos (og:image) via 0-credit direct meta check.
    """
    q_clean = re.sub(r"\s+", " ", (query or "").strip())[:90]
    if len(q_clean) < 2:
        q_clean = "Rajasthan BJP Congress CM"
    q_geo = f"{q_clean} Rajasthan" if (rajasthan_only and "rajasthan" not in q_clean.lower() and "राजस्थान" not in q_clean) else q_clean

    win = (window or "7d").strip().lower()
    if win not in ("24h", "7d", "30d", "any"):
        win = "7d"
    max_age = _window_max_age_s(win)

    now_ist = datetime.now(IST)
    after_tok = ""
    if win == "24h":
        after_tok = f" after:{(now_ist - timedelta(days=1)).strftime('%Y-%m-%d')}"
    elif win == "7d":
        after_tok = f" after:{(now_ist - timedelta(days=7)).strftime('%Y-%m-%d')}"
    elif win == "30d":
        after_tok = f" after:{(now_ist - timedelta(days=30)).strftime('%Y-%m-%d')}"

    site_prefix = "site:facebook.com/groups" if scope == "groups" else ("site:facebook.com/reel OR site:facebook.com/watch" if scope == "reels" else "site:facebook.com")
    search_q_ddg = f"{site_prefix} {q_geo}"
    search_q_dated = f"{site_prefix} {q_geo}{after_tok}"

    cache_k = f"fbcrawl_v2:{scope}:{win}:{q_geo.lower()}"
    now = time.time()
    if not force:
        ent = _CRAWL_CACHE.get(cache_k)
        if ent and (now - float(ent.get("ts", 0))) < FB_CRAWL_CACHE_TTL:
            CRAWL_STATS["cache_hits"] += 1
            return list(ent.get("items") or [])[:max_items], ""

    CRAWL_STATS["fb_crawler_calls"] += 1
    CRAWL_STATS["last_fb_run_ts"] = now

    tasks: List[Any] = [
        _fb_discover_bing_rss(search_q_ddg, sem_get, window=win, max_items=max_items + 4),
        _fb_discover_ddg_html(search_q_ddg, sem_get, window=win, max_items=max_items + 4),
        _fb_discover_gnews_rss(search_q_ddg, sem_get, window=win, max_items=max_items),
    ]
    if _get_crawl4ai_key():
        tasks.append(search_web_crawl4ai(search_q_dated, sem_post, max_items=max_items, force=force))

    res_list = await asyncio.gather(*tasks, return_exceptions=True)
    raw_rows: List[Dict[str, Any]] = []
    for r in res_list:
        if isinstance(r, list):
            for row in r:
                if not isinstance(row, dict):
                    continue
                u = normalize_url(str(row.get("url") or ""))
                if not u or ("facebook.com" not in u.lower() and "news.google.com" not in u.lower()) or _is_fb_non_post_url(u):
                    continue
                txt = str(row.get("text") or row.get("snippet") or "").strip()
                if len(txt) < 18 or _FB_BIO_JUNK_RX.search(txt):
                    continue
                pts = row.get("post_ts")
                pdo = bool(row.get("date_only", False))
                if pts is None:
                    pts, pdo = extract_true_fb_timestamp(
                        pub_raw=row.get("pub_raw"), title=str(row.get("title") or ""), snippet=txt, url=u
                    )
                raw_rows.append({
                    "author": str(row.get("author") or _fb_author_from_url(u, str(row.get("title") or "")))[:70],
                    "text": txt[:1600],
                    "url": u,
                    "engine": str(row.get("engine") or "Crawl4AI FB Search"),
                    "post_ts": pts,
                    "date_only": pdo,
                    "image_url": str(row.get("image_url") or ""),
                })

    # Deduplicate raw candidates first
    dedup_raw: List[Dict[str, Any]] = []
    seen_u: Set[str] = set()
    for row in raw_rows:
        u_key = row["url"].split("?")[0].lower()
        if u_key in seen_u:
            continue
        seen_u.add(u_key)
        dedup_raw.append(row)

    # Lightweight 0-credit direct meta check on top 6 candidates to recover true creation_time + og:image!
    if dedup_raw:
        meta_targets = dedup_raw[:6]
        metas = await asyncio.gather(*(enrich_fb_visual_meta(rw["url"], sem_get) for rw in meta_targets), return_exceptions=True)
        for rw, mt in zip(meta_targets, metas):
            if isinstance(mt, dict):
                if mt.get("image_url") and not rw.get("image_url"):
                    rw["image_url"] = mt["image_url"]
                if mt.get("desc") and len(mt["desc"]) > len(rw["text"]) + 25:
                    rw["text"] = mt["desc"][:1600]
                if mt.get("post_ts") is not None:
                    # Trust real FB HTML creation_time if missing or older than search engine index date
                    if rw["post_ts"] is None or (float(rw["post_ts"]) - float(mt["post_ts"])) > 6 * 3600:
                        rw["post_ts"] = float(mt["post_ts"])
                        rw["date_only"] = bool(mt.get("date_only", False))

    now_chk = time.time()
    items: List[Dict[str, Any]] = []
    dropped_old = 0
    for row in dedup_raw:
        pts = row.get("post_ts")
        # STRICT DATE VERIFICATION: NEVER show undated ('Date unverified') Facebook posts!
        if pts is None:
            dropped_old += 1
            continue
        if max_age is not None and (now_chk - float(pts)) > max_age:
            dropped_old += 1
            continue
        u_key = row["url"].split("?")[0].lower()
        pid = hashlib.md5(u_key.encode("utf-8")).hexdigest()[:16]
        if build_item_fn:
            it = build_item_fn(
                id_=f"fbcrawl_{pid}",
                source="FACEBOOK",
                author=row["author"],
                text=row["text"],
                url=row["url"],
                ts=pts,  # Real timestamp ONLY (or None in 'any' window -> ts_approx=True, NEVER fake '2s ago'!)
                likes=0,
                retweets=0,
            )
            it["fb_kind"] = "crawler"
            it["crawler_engine"] = row["engine"]
            it["date_only"] = bool(row.get("date_only", False))
            if row.get("image_url"):
                it["image_url"] = row["image_url"]
            if "/groups/" in u_key:
                it["fb_sub"] = "group"
            elif any(x in u_key for x in ("/reel/", "/watch", "/videos/")):
                it["fb_sub"] = "reel"
            else:
                it["fb_sub"] = "post"
            items.append(it)
        else:
            items.append(row)
        if len(items) >= max_items:
            break

    CRAWL_STATS["fb_crawler_dropped_old"] += dropped_old

    # Auto-expand top 2 truncated FB posts via Crawl4AI / ScrapingAnt / Direct Meta
    if items and build_item_fn:
        try:
            await asyncio.wait_for(
                expand_truncated_posts(items, sem_get, sem_post, max_expand=2, enrich_fn=enrich_fn),
                timeout=8.5,
            )
        except Exception:
            pass

    if items:
        items.sort(key=lambda x: float(x.get("ts", 0) if isinstance(x, dict) else 0), reverse=True)
        CRAWL_STATS["fb_crawler_ok"] += 1
        CRAWL_STATS["fb_crawler_items"] += len(items)
        _CRAWL_CACHE[cache_k] = {"ts": time.time(), "items": items, "text": "", "engine": "FB Fallback Crawler"}
        _log_crawl("FB Fallback Crawler", f"FB_{win.upper()}", q_geo, True, f"{len(items)} verified FB posts ({dropped_old} stale dropped)")
        if health_ok_fn:
            health_ok_fn("FB Crawler Fallback", len(items))
        return items, ""

    # Fallback to last-good cached items for this query if search engines rate-limited cloud IP this tick
    prev_ent = _CRAWL_CACHE.get(cache_k)
    if prev_ent and prev_ent.get("items"):
        cached_old = list(prev_ent["items"])[:max_items]
        if health_ok_fn:
            health_ok_fn("FB Crawler Fallback", len(cached_old))
        return cached_old, ""

    err_msg = f"0 verified FB posts in {win} window ({dropped_old} old/undated filtered out)"
    _log_crawl("FB Fallback Crawler", f"FB_{win.upper()}", q_geo, False, "", err_msg)
    # Only surface health_fail when crawler was forced manually (prevents false red alarms on niche queries)
    if health_fail_fn and force:
        health_fail_fn("FB Crawler Fallback", err_msg)
    return [], err_msg


async def expand_truncated_posts(
    items: List[Dict[str, Any]],
    sem_get: Callable[..., Any],
    sem_post: Callable[..., Any],
    max_expand: int = 3,
    enrich_fn: Optional[Callable[[Dict[str, Any]], Any]] = None,
) -> int:
    """
    Automatically replaces truncated '...' snippets on FB/News items with full crawled post text + photo.
    Bounded to max_expand items per call and backed by 2h URL cache to save credits.
    """
    candidates: List[Dict[str, Any]] = []
    for it in items:
        if len(candidates) >= max_expand:
            break
        u = normalize_url(it.get("url", ""))
        txt = (it.get("text") or "").strip()
        if not u or it.get("_expanded"):
            continue
        if any(d in u.lower() for d in ("x.com/", "twitter.com/", "youtube.com/", "youtu.be/")):
            continue
        if txt.endswith(("...", "…")) or " ... " in txt or len(txt) < 220:
            candidates.append(it)

    if not candidates:
        return 0

    async def _one(it: Dict[str, Any]) -> bool:
        try:
            cr = await asyncio.wait_for(
                read_article_text(it["url"], sem_get, sem_post, allow_js=False, max_chars=1800),
                timeout=9.0,
            )
            changed = False
            if cr.get("image_url") and not it.get("image_url"):
                it["image_url"] = cr["image_url"]
            if cr.get("post_ts") and it.get("ts_approx"):
                it["ts"] = float(cr["post_ts"])
                it["ts_approx"] = False
                changed = True
            if cr.get("ok") and cr.get("text") and len(cr["text"]) > len(it.get("text") or "") + 35:
                it["text"] = cr["text"]
                it["_expanded"] = True
                it["_expand_engine"] = cr.get("engine", "")
                changed = True
            if changed:
                if enrich_fn:
                    enrich_fn(it)
                CRAWL_STATS["posts_expanded"] += 1
                return True
        except Exception:
            pass
        return False

    res = await asyncio.gather(*(_one(c) for c in candidates), return_exceptions=True)
    return sum(1 for r in res if r is True)


def get_crawl_status() -> Dict[str, Any]:
    l_ts = float(CRAWL_STATS.get("last_fb_run_ts") or 0.0)
    return {
        "crawl4ai_configured": bool(_get_crawl4ai_key()),
        "scrapingant_configured": bool(_get_scrapingant_key()),
        "cache_entries": len(_CRAWL_CACHE),
        "last_fb_run_ist": datetime.fromtimestamp(l_ts, tz=IST).strftime("%d %b %Y, %I:%M %p") if l_ts else "Not run yet",
        "recent_logs": list(RECENT_CRAWL_LOG[:20]),
        **CRAWL_STATS,
    }


# ============================================================================
# RAJASTHAN NEWSPAPERS & INSTANT DIVISION LIVE INTERNET CRAWLER (v9.1)
# ============================================================================
RAJASTHAN_PAPER_SECTIONS: List[Tuple[str, str, str]] = [
    ("Dainik Bhaskar", "bhaskar.com", "https://www.bhaskar.com/local/rajasthan/"),
    ("Rajasthan Patrika", "patrika.com", "https://www.patrika.com/rajasthan-news/"),
    ("Amar Ujala", "amarujala.com", "https://www.amarujala.com/rajasthan"),
    ("Live Hindustan", "livehindustan.com", "https://www.livehindustan.com/rajasthan/"),
    ("Zee News Rajasthan", "zeenews.india.com", "https://zeenews.india.com/hindi/india/rajasthan"),
    ("First India News", "firstindianews.com", "https://firstindianews.com/news/rajasthan"),
    ("Dainik Navajyoti", "dainiknavajyoti.com", "https://www.dainiknavajyoti.com/rajasthan"),
]

DIVISION_PAPER_URLS: Dict[str, List[Tuple[str, str]]] = {
    "Jaipur": [
        ("Dainik Bhaskar", "https://www.bhaskar.com/local/rajasthan/jaipur/"),
        ("Rajasthan Patrika", "https://www.patrika.com/jaipur-news/"),
        ("Amar Ujala", "https://www.amarujala.com/rajasthan/jaipur"),
        ("Live Hindustan", "https://www.livehindustan.com/rajasthan/jaipur/news"),
    ],
    "Jodhpur": [
        ("Dainik Bhaskar", "https://www.bhaskar.com/local/rajasthan/jodhpur/"),
        ("Rajasthan Patrika", "https://www.patrika.com/jodhpur-news/"),
        ("Amar Ujala", "https://www.amarujala.com/rajasthan/jodhpur"),
        ("Live Hindustan", "https://www.livehindustan.com/rajasthan/jodhpur/news"),
    ],
    "Udaipur": [
        ("Dainik Bhaskar", "https://www.bhaskar.com/local/rajasthan/udaipur/"),
        ("Rajasthan Patrika", "https://www.patrika.com/udaipur-news/"),
        ("Amar Ujala", "https://www.amarujala.com/rajasthan/udaipur"),
        ("Live Hindustan", "https://www.livehindustan.com/rajasthan/udaipur/news"),
    ],
    "Kota": [
        ("Dainik Bhaskar", "https://www.bhaskar.com/local/rajasthan/kota/"),
        ("Rajasthan Patrika", "https://www.patrika.com/kota-news/"),
        ("Amar Ujala", "https://www.amarujala.com/rajasthan/kota"),
        ("Live Hindustan", "https://www.livehindustan.com/rajasthan/kota/news"),
    ],
    "Ajmer": [
        ("Dainik Bhaskar", "https://www.bhaskar.com/local/rajasthan/ajmer/"),
        ("Rajasthan Patrika", "https://www.patrika.com/ajmer-news/"),
        ("Amar Ujala", "https://www.amarujala.com/rajasthan/ajmer"),
        ("Live Hindustan", "https://www.livehindustan.com/rajasthan/ajmer/news"),
    ],
    "Bikaner": [
        ("Dainik Bhaskar", "https://www.bhaskar.com/local/rajasthan/bikaner/"),
        ("Rajasthan Patrika", "https://www.patrika.com/bikaner-news/"),
        ("Amar Ujala", "https://www.amarujala.com/rajasthan/bikaner"),
        ("Live Hindustan", "https://www.livehindustan.com/rajasthan/bikaner/news"),
    ],
    "Bharatpur": [
        ("Dainik Bhaskar", "https://www.bhaskar.com/local/rajasthan/bharatpur/"),
        ("Rajasthan Patrika", "https://www.patrika.com/bharatpur-news/"),
        ("Amar Ujala", "https://www.amarujala.com/rajasthan/bharatpur"),
        ("Live Hindustan", "https://www.livehindustan.com/rajasthan/bharatpur/news"),
    ],
}


def _extract_jsonld_news_items(raw_html: str, base_url: str, publisher: str) -> List[Dict[str, Any]]:
    """Extracts structured NewsArticle / ItemList headlines + dates from JSON-LD in newspaper HTML."""
    out: List[Dict[str, Any]] = []
    seen_u: Set[str] = set()
    now_ts = time.time()
    for m in re.finditer(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', raw_html or "", re.S | re.I):
        blob = (m.group(1) or "").strip()
        if not blob or len(blob) > 250000:
            continue
        try:
            obj = json.loads(blob)
        except Exception:
            continue

        def _walk_ld(node: Any):
            if isinstance(node, list):
                for x in node:
                    _walk_ld(x)
            elif isinstance(node, dict):
                t_val = str(node.get("@type") or "").lower()
                if "itemlist" in t_val and isinstance(node.get("itemListElement"), list):
                    for el in node["itemListElement"]:
                        if isinstance(el, dict):
                            item_obj = el.get("item") if isinstance(el.get("item"), dict) else el
                            u = normalize_url(str(item_obj.get("url") or el.get("url") or ""))
                            ttl = re.sub(r"\s+", " ", html.unescape(str(item_obj.get("name") or item_obj.get("headline") or el.get("name") or ""))).strip()
                            dt_raw = item_obj.get("datePublished") or item_obj.get("dateModified") or ""
                            ts_v, _ = _parse_text_date(dt_raw) if dt_raw else (None, False)
                            if u and len(ttl) >= 16 and u not in seen_u:
                                seen_u.add(u)
                                out.append({"url": u, "title": ttl[:360], "author": publisher, "ts": ts_v})
                elif any(k in t_val for k in ("newsarticle", "article", "reportage")):
                    u = normalize_url(str(node.get("url") or node.get("mainEntityOfPage") or ""))
                    ttl = re.sub(r"\s+", " ", html.unescape(str(node.get("headline") or node.get("name") or ""))).strip()
                    dt_raw = node.get("datePublished") or node.get("dateModified") or ""
                    ts_v, _ = _parse_text_date(dt_raw) if dt_raw else (None, False)
                    if u and len(ttl) >= 16 and u not in seen_u:
                        seen_u.add(u)
                        out.append({"url": u, "title": ttl[:360], "author": publisher, "ts": ts_v})
                for v in node.values():
                    if isinstance(v, (dict, list)):
                        _walk_ld(v)

        _walk_ld(obj)
    return [x for x in out if x.get("ts") is None or (now_ts - float(x["ts"])) <= 3 * 86400][:18]


def _extract_html_paper_links(raw_html: str, base_url: str, publisher: str) -> List[Dict[str, Any]]:
    """Extracts fresh headline links from newspaper section pages (JSON-LD + headline anchors)."""
    out = _extract_jsonld_news_items(raw_html, base_url, publisher)
    seen_u: Set[str] = {x["url"] for x in out}
    parsed_base = urllib.parse.urlparse(base_url)
    origin = f"{parsed_base.scheme}://{parsed_base.netloc}"
    dom_host = (parsed_base.netloc or "").lower().lstrip("www.")

    for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', raw_html or "", re.S | re.I):
        href = html.unescape(m.group(1) or "").strip()
        inner = re.sub(r"<[^>]+>", " ", m.group(2) or "")
        title = re.sub(r"\s+", " ", html.unescape(inner)).strip()
        if len(title) < 24 or len(title) > 260:
            continue
        if href.startswith("/"):
            href = origin + href
        u = normalize_url(href)
        if not u or u in seen_u:
            continue
        uh = (urllib.parse.urlparse(u).netloc or "").lower().lstrip("www.")
        if dom_host and dom_host not in uh:
            continue
        path_l = (urllib.parse.urlparse(u).path or "").lower()
        if len(path_l) < 18 or any(bad in path_l for bad in ("/login", "/signup", "/epaper", "/about", "/contact", "/privacy", "/terms", "/podcasts")):
            continue
        if not (re.search(r"\d{5,}", path_l) or path_l.count("-") >= 3 or ".html" in path_l or ".cms" in path_l):
            continue
        ts_v = None
        md = re.search(r"(202\d)[/-](0[1-9]|1[0-2])[/-](0[1-9]|[12]\d|3[01])", u)
        if md:
            ts_v, _ = _parse_text_date(f"{md.group(1)}-{md.group(2)}-{md.group(3)}")
        seen_u.add(u)
        out.append({"url": u, "title": title[:340], "author": publisher, "ts": ts_v})
        if len(out) >= 16:
            break
    return out


async def _scrape_one_paper_section(
    publisher: str,
    section_url: str,
    sem_get: Callable[..., Any],
    sem_post: Callable[..., Any],
    max_items: int = 8,
) -> List[Dict[str, Any]]:
    """Scrapes a single newspaper section page via Direct HTTP (or Crawl4AI fallback if blocked)."""
    cache_k = f"paper_sec:{section_url}"
    ent = _CRAWL_CACHE.get(cache_k)
    if ent and (time.time() - float(ent.get("ts", 0))) < 420:
        CRAWL_STATS["cache_hits"] += 1
        return list(ent.get("rows") or [])[:max_items]

    raw_html = ""
    engine = "direct_http"
    try:
        r = await sem_get(section_url, kind="news", headers=_BROWSER_HEADERS, timeout=7)
        if r.status_code == 200 and r.text and not _looks_blocked(r.text):
            raw_html = r.text
            CRAWL_STATS["direct_ok"] += 1
    except Exception:
        pass

    rows: List[Dict[str, Any]] = []
    if raw_html:
        rows = _extract_html_paper_links(raw_html, section_url, publisher)
    elif _get_crawl4ai_key():
        md, _err = await _try_crawl4ai(section_url, sem_post)
        engine = "crawl4ai"
        if md:
            for lm in re.finditer(r"\[([^\]]{24,220})\]\((https?://[^)\s]+)\)", md):
                ttl = re.sub(r"\s+", " ", lm.group(1)).strip()
                u = normalize_url(lm.group(2))
                if u and ttl:
                    rows.append({"url": u, "title": ttl[:340], "author": publisher, "ts": None})
                    if len(rows) >= max_items:
                        break

    now_ts = time.time()
    verified: List[Dict[str, Any]] = []
    undated = [x for x in rows if x.get("ts") is None][:3]
    for x in rows:
        if x.get("ts") is not None and (now_ts - float(x["ts"])) <= 3 * 86400:
            verified.append(x)

    if undated and len(verified) < max_items:
        async def _check_art(cand: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            try:
                art = await asyncio.wait_for(
                    read_article_text(cand["url"], sem_get, sem_post, allow_js=False, max_chars=420),
                    timeout=5.0,
                )
                ts_a = art.get("post_ts")
                if ts_a and (now_ts - float(ts_a)) <= 3 * 86400:
                    cand = dict(cand)
                    cand["ts"] = float(ts_a)
                    if art.get("image_url"):
                        cand["image_url"] = art["image_url"]
                    return cand
            except Exception:
                pass
            return None

        art_res = await asyncio.gather(*(_check_art(c) for c in undated), return_exceptions=True)
        for ar in art_res:
            if isinstance(ar, dict) and ar.get("ts"):
                verified.append(ar)

    if verified:
        _CRAWL_CACHE[cache_k] = {"ts": now_ts, "rows": verified[:max_items]}
        _log_crawl(engine, "paper_scrape", publisher, True, f"{len(verified)} dated headlines")
    return verified[:max_items]


async def scrape_rajasthan_papers_via_crawler(
    sem_get: Callable[..., Any],
    sem_post: Callable[..., Any],
    *,
    division: str = "",
    hi_terms: Optional[List[str]] = None,
    en_terms: Optional[List[str]] = None,
    force: bool = False,
    build_item_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    health_ok_fn: Optional[Callable[[str, int], None]] = None,
) -> List[Dict[str, Any]]:
    """
    Scrapes Rajasthan Newspapers (Bhaskar, Patrika, Amar Ujala, Hindustan, Zee RJ, First India, Navajyoti)
    via direct section crawling + Crawl4AI search. Works for BOTH statewide Papers tab and Division Papers!
    """
    div = (division or "").strip()
    cache_k = f"papers_crawler:{div.lower() or 'statewide'}"
    if not force:
        ent = _CRAWL_CACHE.get(cache_k)
        if ent and (time.time() - float(ent.get("ts", 0))) < 360:
            CRAWL_STATS["cache_hits"] += 1
            return list(ent.get("items") or [])

    targets = DIVISION_PAPER_URLS.get(div, [(n, u) for n, _d, u in RAJASTHAN_PAPER_SECTIONS])
    tasks: List[Any] = [
        asyncio.wait_for(_scrape_one_paper_section(pub, url, sem_get, sem_post, max_items=6), timeout=8.0)
        for pub, url in targets
    ]

    if _get_crawl4ai_key():
        q_c4 = (
            f"({div} Rajasthan) (site:bhaskar.com OR site:patrika.com OR site:amarujala.com OR site:livehindustan.com) news"
            if div else
            "Rajasthan latest news (site:bhaskar.com OR site:patrika.com OR site:amarujala.com OR site:livehindustan.com)"
        )
        tasks.append(asyncio.wait_for(search_web_crawl4ai(q_c4, sem_post, max_items=10, force=force), timeout=9.0))

    results = await asyncio.gather(*tasks, return_exceptions=True)
    raw_rows: List[Dict[str, Any]] = []
    for res in results:
        if isinstance(res, list):
            for row in res:
                if isinstance(row, dict) and row.get("url") and (row.get("title") or row.get("text")):
                    raw_rows.append(row)

    now_ts = time.time()
    items: List[Dict[str, Any]] = []
    seen: Set[str] = set()
    for row in raw_rows:
        u = normalize_url(str(row.get("url") or ""))
        if not u or u in seen:
            continue
        txt = re.sub(r"\s+", " ", str(row.get("title") or row.get("text") or "")).strip()
        if len(txt) < 16:
            continue
        ts_v = row.get("ts")
        if ts_v is None and row.get("date_raw"):
            ts_v, _ = _parse_text_date(row.get("date_raw"))
        if ts_v is None or (now_ts - float(ts_v)) > 3 * 86400:
            continue
        seen.add(u)
        pub = str(row.get("author") or "").strip()
        if not pub:
            ul = u.lower()
            pub = (
                "Dainik Bhaskar" if "bhaskar.com" in ul else
                ("Rajasthan Patrika" if "patrika.com" in ul else
                ("Amar Ujala" if "amarujala.com" in ul else
                ("Live Hindustan" if "livehindustan.com" in ul else
                ("Zee News Rajasthan" if "zeenews" in ul else
                ("First India News" if "firstindianews" in ul else "Rajasthan Paper")))))
            )
        iid = "newspaper_" + hashlib.md5(u.encode("utf-8")).hexdigest()[:16]
        if build_item_fn:
            it = build_item_fn(id_=iid, source="NEWSPAPER", author=pub[:80], text=txt[:420], url=u, ts=float(ts_v))
        else:
            it = {"id": iid, "source": "NEWSPAPER", "author": pub[:80], "text": txt[:420], "url": u, "ts": float(ts_v)}
        if row.get("image_url"):
            it["image_url"] = row["image_url"]
        it["_crawled"] = True
        items.append(it)

    items.sort(key=lambda x: float(x.get("ts", 0)), reverse=True)
    if items:
        _CRAWL_CACHE[cache_k] = {"ts": now_ts, "items": items[:35]}
        if health_ok_fn:
            health_ok_fn(f"Papers Crawler{(' · ' + div) if div else ''}", len(items))
    return items[:35]


async def scrape_division_live_internet_news(
    div_key: str,
    en_terms: List[str],
    hi_terms: List[str],
    sem_get: Callable[..., Any],
    sem_post: Callable[..., Any],
    *,
    force: bool = False,
    build_item_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    health_ok_fn: Optional[Callable[[str, int], None]] = None,
) -> List[Dict[str, Any]]:
    """
    Fires the INSTANT a user selects a Rajasthan Division:
    Scrapes fresh internet news across Rajasthan newspaper city pages + Crawl4AI search + DDG HTML latest news.
    """
    div = (div_key or "").strip()
    if not div:
        return []
    cache_k = f"div_live_crawler:{div.lower()}"
    if not force:
        ent = _CRAWL_CACHE.get(cache_k)
        if ent and (time.time() - float(ent.get("ts", 0))) < 180:
            CRAWL_STATS["cache_hits"] += 1
            return list(ent.get("items") or [])

    tasks: List[Any] = [
        asyncio.wait_for(
            scrape_rajasthan_papers_via_crawler(
                sem_get, sem_post, division=div, hi_terms=hi_terms, en_terms=en_terms,
                force=force, build_item_fn=build_item_fn, health_ok_fn=health_ok_fn,
            ),
            timeout=7.5,
        )
    ]

    if _get_crawl4ai_key():
        hi_q = f"{(hi_terms[0] if hi_terms else div)} राजस्थान ताजा खबर समाचार आज"
        en_q = f"{div} Rajasthan latest news today"
        tasks.append(asyncio.wait_for(search_web_crawl4ai(hi_q, sem_post, max_items=10, force=force), timeout=7.5))
        tasks.append(asyncio.wait_for(search_web_crawl4ai(en_q, sem_post, max_items=8, force=force), timeout=7.5))

    async def _ddg_div_news(q_str: str) -> List[Dict[str, Any]]:
        try:
            r = await sem_get(
                "https://html.duckduckgo.com/html/",
                kind="news",
                params={"q": q_str, "df": "d"},
                headers=_BROWSER_HEADERS,
                timeout=6.5,
            )
            if r.status_code != 200 or not r.text:
                return []
            out_d: List[Dict[str, Any]] = []
            for blk in re.findall(r'<div[^>]+class="[^"]*result[^"]*results_links[^"]*"[^>]*>(.*?)</div>\s*</div>', r.text, re.S | re.I)[:10]:
                ma = re.search(r'<a[^>]+class="[^"]*result__a[^"]*"[^>]+href="([^"]+)"[^>]*>(.*?)</a>', blk, re.S | re.I)
                if not ma:
                    continue
                u = normalize_url(_unwrap_ddg_url(ma.group(1)))
                ttl = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", ma.group(2)))).strip()
                ms = re.search(r'class="[^"]*result__snippet[^"]*"[^>]*>(.*?)</(?:a|div)>', blk, re.S | re.I)
                snip = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", ms.group(1)))).strip() if ms else ""
                ts_v, _ = _parse_text_date(snip)
                if u and len(ttl) >= 16 and ts_v is not None:
                    out_d.append({"url": u, "title": ttl, "text": f"{ttl} — {snip}" if snip else ttl, "ts": ts_v})
            return out_d
        except Exception:
            return []

    tasks.append(asyncio.wait_for(_ddg_div_news(f"{div} Rajasthan news today"), timeout=6.5))
    if hi_terms:
        tasks.append(asyncio.wait_for(_ddg_div_news(f"{hi_terms[0]} राजस्थान खबर आज"), timeout=6.5))

    res_all = await asyncio.gather(*tasks, return_exceptions=True)
    now_ts = time.time()
    out_items: List[Dict[str, Any]] = []
    seen_u: Set[str] = set()

    for res in res_all:
        if not isinstance(res, list):
            continue
        for row in res:
            if not isinstance(row, dict):
                continue
            if row.get("id") and row.get("source") and row.get("ts"):
                u = normalize_url(str(row.get("url") or ""))
                if u and u not in seen_u:
                    seen_u.add(u)
                    out_items.append(row)
                continue
            u = normalize_url(str(row.get("url") or ""))
            if not u or u in seen_u:
                continue
            txt = re.sub(r"\s+", " ", str(row.get("text") or row.get("title") or "")).strip()
            if len(txt) < 16:
                continue
            ts_v = row.get("ts")
            if ts_v is None and row.get("date_raw"):
                ts_v, _ = _parse_text_date(row.get("date_raw"))
            if ts_v is None or (now_ts - float(ts_v)) > 2 * 86400:
                continue
            seen_u.add(u)
            host = (urllib.parse.urlparse(u).netloc or "Web News").lower().lstrip("www.")
            is_paper = any(d in host for d in ("bhaskar.com", "patrika.com", "dainiknavajyoti.com", "zeenews.india.com"))
            src = "NEWSPAPER" if is_paper else "NEWS"
            pub = (
                "Dainik Bhaskar" if "bhaskar.com" in host else
                ("Rajasthan Patrika" if "patrika.com" in host else
                ("Amar Ujala" if "amarujala.com" in host else
                ("Live Hindustan" if "livehindustan.com" in host else
                ("News18 Rajasthan" if "news18.com" in host else
                ("First India News" if "firstindianews.com" in host else host.split(".")[0].title())))))
            )
            iid = f"{'newspaper' if is_paper else 'gn'}_{hashlib.md5(u.encode('utf-8')).hexdigest()[:16]}"
            if build_item_fn:
                it = build_item_fn(id_=iid, source=src, author=pub[:80], text=txt[:420], url=u, ts=float(ts_v))
            else:
                it = {"id": iid, "source": src, "author": pub[:80], "text": txt[:420], "url": u, "ts": float(ts_v)}
            it["division"] = div
            it["_crawled"] = True
            out_items.append(it)

    out_items.sort(key=lambda x: float(x.get("ts", 0)), reverse=True)
    if out_items:
        _CRAWL_CACHE[cache_k] = {"ts": now_ts, "items": out_items[:40]}
        _log_crawl("crawler", "div_live_scrape", div, True, f"{len(out_items)} live web+paper items")
        if health_ok_fn:
            health_ok_fn(f"Div Live Crawler ({div})", len(out_items))
    return out_items[:40]

