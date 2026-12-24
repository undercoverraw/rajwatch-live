"""
CIU Watch — Integrated Smart Search, FB Fallback & Full-Text Crawler (crawl_module.py)
======================================================================================
Works automatically across CIU Watch Search, FB Automatic Fallback, AI Deep Insight & News Expansion:
  Tier 1: Direct httpx fetch + clean article/meta extractor (0 credits!)
  Tier 2: Crawl4AI Cloud API (CRAWL4AI_API_KEY — /scrape, /tools/scrape, /search)
  Tier 3: ScrapingAnt API (SCRAPINGANT_API_KEY — /v2/markdown JSON parser, 1 cr plain / 10 cr JS)
  FB Fallback Engine: Whenever FB GraphQL cookies timeout/fail/pause, automatically pulls public
    Rajasthan Facebook posts via Crawl4AI Search + Free DDG/Bing FB Discovery + ScrapingAnt Public FB Pages,
    and records every crawl operation in RECENT_CRAWL_LOG for live visibility in Admin -> FB Pool!
"""
import asyncio
import hashlib
import html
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
MAX_CRAWL_CACHE: int = 280

_CRAWL_CACHE: Dict[str, Dict[str, Any]] = {}
_CRAWL_LOCKS: Dict[str, asyncio.Lock] = {}
RECENT_CRAWL_LOG: List[Dict[str, Any]] = []  # Live ring buffer (last 35 events) shown in Admin -> FB Pool!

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


async def _try_direct_http(url: str, sem_get: Callable[..., Any]) -> Optional[str]:
    try:
        r = await sem_get(url, kind="http", headers=_BROWSER_HEADERS, timeout=7)
        if r.status_code == 200 and r.text:
            if not _looks_blocked(r.text):
                txt = _html_to_clean_text(r.text)
                if len(txt) >= 160:
                    CRAWL_STATS["direct_ok"] += 1
                    _log_crawl("Direct HTTP", "SCRAPE", url, True, f"{len(txt)} chars (0 cr)")
                    return txt
            else:
                meta = _extract_meta_desc(r.text)
                if len(meta) >= 75:
                    CRAWL_STATS["direct_ok"] += 1
                    _log_crawl("Direct Meta", "SCRAPE", url, True, f"{len(meta)} chars og:desc (0 cr)")
                    return meta
    except Exception:
        pass
    return None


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
    Fetches clean full article/post text with 3-tier credit-saving fallback + 2h cache.
    Returns {"ok": bool, "engine": str, "text": str, "cached": bool, "error": str}.
    """
    u = normalize_url(url)
    if not u:
        return {"ok": False, "engine": "", "text": "", "cached": False, "error": "Invalid URL"}

    now = time.time()
    if not force:
        ent = _CRAWL_CACHE.get(u)
        if ent and (now - float(ent.get("ts", 0))) < CRAWL_CACHE_TTL:
            CRAWL_STATS["cache_hits"] += 1
            return {"ok": bool(ent["text"]), "engine": ent["engine"], "text": ent["text"][:max_chars], "cached": True, "error": ""}

    lock = _CRAWL_LOCKS.setdefault(u, asyncio.Lock())
    async with lock:
        if not force:
            ent2 = _CRAWL_CACHE.get(u)
            if ent2 and (time.time() - float(ent2.get("ts", 0))) < CRAWL_CACHE_TTL:
                CRAWL_STATS["cache_hits"] += 1
                return {"ok": bool(ent2["text"]), "engine": ent2["engine"], "text": ent2["text"][:max_chars], "cached": True, "error": ""}

        is_fb = "facebook.com" in u.lower() or "fb.com" in u.lower()
        txt: Optional[str] = None
        engine_used = ""
        errs: List[str] = []

        txt = await _try_direct_http(u, sem_get)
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
            _CRAWL_CACHE[u] = {"ts": time.time(), "engine": engine_used, "text": final_txt}
            if len(_CRAWL_CACHE) > MAX_CRAWL_CACHE:
                for old_u in sorted(_CRAWL_CACHE, key=lambda k: _CRAWL_CACHE[k]["ts"])[:50]:
                    _CRAWL_CACHE.pop(old_u, None)
            return {"ok": True, "engine": engine_used, "text": final_txt, "cached": False, "error": ""}

        return {"ok": False, "engine": "", "text": "", "cached": False, "error": " | ".join(errs)[:180] or "Unable to extract page text"}


async def search_web_crawl4ai(
    query: str,
    sem_post: Callable[..., Any],
    max_items: int = 8,
    force: bool = False,
) -> List[Dict[str, str]]:
    """Uses Crawl4AI Cloud /search (CRAWL4AI_API_KEY) directly inside CIU Watch search & FB fallback."""
    key = _get_crawl4ai_key()
    q = re.sub(r"\s+", " ", (query or "").strip())[:140]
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
            rows: List[Dict[str, str]] = []
            for row in raw_list[:max_items]:
                if not isinstance(row, dict):
                    continue
                u = normalize_url(str(row.get("url") or row.get("link") or ""))
                title = re.sub(r"\s+", " ", str(row.get("title") or "")).strip()
                snip = re.sub(r"\s+", " ", str(row.get("snippet") or row.get("description") or row.get("markdown") or "")).strip()
                text = f"{title} — {snip}" if (title and snip and title[:20].lower() not in snip.lower()) else (snip or title)
                if len(text) >= 15 and u:
                    rows.append({"title": title[:200], "snippet": text[:900], "url": u, "author": str(row.get("source") or "Web Search")[:60]})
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
# AUTOMATIC FACEBOOK FALLBACK CRAWLER (Runs whenever FB GraphQL fails/timeouts!)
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


async def _fb_discover_ddg_html(query: str, sem_get: Callable[..., Any], max_items: int = 10) -> List[Dict[str, str]]:
    """0-Cost Free DuckDuckGo HTML Facebook Discovery (site:facebook.com)."""
    url = f"https://html.duckduckgo.com/html/?q={urllib.parse.quote(query)}"
    try:
        r = await sem_get(url, kind="http", headers=_BROWSER_HEADERS, timeout=10)
        if r.status_code != 200 or not r.text:
            _log_crawl("DDG FB Crawler", "FB_SEARCH", query, False, "", f"HTTP {r.status_code}")
            return []
        blocks = re.split(r'<div[^>]+class="[^"]*result\b[^"]*"', r.text, flags=re.I)[1:]
        rows: List[Dict[str, str]] = []
        seen_u: Set[str] = set()
        for blk in blocks[:20]:
            m_a = re.search(r'<a[^>]+class="[^"]*result__a[^"]*"[^>]+href="([^"]+)"[^>]*>(.*?)</a>', blk, re.S | re.I)
            if not m_a:
                continue
            link = normalize_url(_unwrap_ddg_url(m_a.group(1)))
            if not link or "facebook.com" not in link.lower():
                continue
            u_key = link.split("?")[0].lower()
            if u_key in seen_u:
                continue
            title = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_a.group(2)))).strip()
            m_s = re.search(r'class="[^"]*result__snippet[^"]*"[^>]*>(.*?)</(?:a|div|span)>', blk, re.S | re.I)
            snip = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_s.group(1)))).strip() if m_s else ""
            txt = f"{title} — {snip}" if (title and snip and title[:20].lower() not in snip.lower()) else (snip or title)
            if len(txt) < 18:
                continue
            seen_u.add(u_key)
            rows.append({"author": _fb_author_from_url(link, title), "text": txt[:1400], "url": link, "engine": "DDG FB Crawler"})
            if len(rows) >= max_items:
                break
        if rows:
            CRAWL_STATS["ddg_fb_ok"] += 1
            _log_crawl("DDG FB Crawler", "FB_SEARCH", query, True, f"{len(rows)} FB posts (0 cr)")
        else:
            _log_crawl("DDG FB Crawler", "FB_SEARCH", query, False, "", "0 FB matches on DDG")
        return rows
    except Exception as e:
        _log_crawl("DDG FB Crawler", "FB_SEARCH", query, False, "", str(e)[:100])
        return []


async def _fb_discover_bing_rss(query: str, sem_get: Callable[..., Any], max_items: int = 10) -> List[Dict[str, str]]:
    """0-Cost Free Bing Web/News RSS Facebook Discovery."""
    url = f"https://www.bing.com/search?q={urllib.parse.quote(query)}&format=rss&cc=IN&setlang=en"
    try:
        r = await sem_get(url, kind="http", headers=_BROWSER_HEADERS, timeout=10)
        if r.status_code != 200 or not r.text or "<item>" not in r.text:
            return []
        items_raw = re.findall(r"<item>(.*?)</item>", r.text, re.S | re.I)
        rows: List[Dict[str, str]] = []
        seen_u: Set[str] = set()
        for blk in items_raw[:20]:
            m_t = re.search(r"<title>(.*?)</title>", blk, re.S | re.I)
            m_l = re.search(r"<link>(.*?)</link>", blk, re.S | re.I)
            m_d = re.search(r"<description>(.*?)</description>", blk, re.S | re.I)
            link = normalize_url(html.unescape(m_l.group(1)).strip()) if m_l else ""
            if not link or "facebook.com" not in link.lower():
                continue
            u_key = link.split("?")[0].lower()
            if u_key in seen_u:
                continue
            title = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_t.group(1)))).strip() if m_t else ""
            desc = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(m_d.group(1)))).strip() if m_d else ""
            txt = f"{title} — {desc}" if (title and desc and title[:20].lower() not in desc.lower()) else (desc or title)
            if len(txt) < 18:
                continue
            seen_u.add(u_key)
            rows.append({"author": _fb_author_from_url(link, title), "text": txt[:1400], "url": link, "engine": "Bing FB Crawler"})
            if len(rows) >= max_items:
                break
        if rows:
            CRAWL_STATS["bing_fb_ok"] += 1
            _log_crawl("Bing FB Crawler", "FB_SEARCH", query, True, f"{len(rows)} FB posts (0 cr)")
        return rows
    except Exception as e:
        _log_crawl("Bing FB Crawler", "FB_SEARCH", query, False, "", str(e)[:100])
        return []


async def _fb_crawl_public_pages_via_crawler(
    sem_get: Callable[..., Any],
    sem_post: Callable[..., Any],
    max_pages: int = 2,
) -> List[Dict[str, str]]:
    """
    Crawls Rajasthan's official/political/media public FB pages via Crawl4AI / ScrapingAnt / Direct Meta
    when FB GraphQL cookies fail, extracting clean post paragraphs directly from page markdown!
    """
    global _FB_CRAWL_PAGE_TURN
    picked: List[Tuple[str, str]] = []
    for _ in range(min(max_pages, len(DEFAULT_FB_PUBLIC_PAGES))):
        picked.append(DEFAULT_FB_PUBLIC_PAGES[_FB_CRAWL_PAGE_TURN % len(DEFAULT_FB_PUBLIC_PAGES)])
        _FB_CRAWL_PAGE_TURN += 1

    out: List[Dict[str, str]] = []
    for slug, pname in picked:
        page_url = f"https://www.facebook.com/{slug}"
        res = await read_article_text(page_url, sem_get, sem_post, allow_js=False, force=False, max_chars=2600)
        if not res.get("ok") or not res.get("text"):
            continue
        chunks = [ln.strip() for ln in res["text"].splitlines() if len(ln.strip()) >= 45]
        for idx_c, chunk in enumerate(chunks[:4]):
            out.append({
                "author": pname,
                "text": chunk[:1500],
                "url": f"{page_url}#post_{idx_c + 1}",
                "engine": f"Page Crawler ({res.get('engine') or 'Crawler'})",
            })
    return out


async def search_fb_via_crawler(
    query: str,
    sem_get: Callable[..., Any],
    sem_post: Callable[..., Any],
    scope: str = "all",
    rajasthan_only: bool = True,
    max_items: int = 12,
    force: bool = False,
    build_item_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    enrich_fn: Optional[Callable[[Dict[str, Any]], Any]] = None,
    health_ok_fn: Optional[Callable[[str, int], None]] = None,
    health_fail_fn: Optional[Callable[[str, Any], None]] = None,
) -> Tuple[List[Dict[str, Any]], str]:
    """
    Primary Automatic FB Fallback Crawler:
      Runs whenever FB GraphQL fails / times out / is paused / returns sparse results!
      Combines Crawl4AI Search + Free DDG/Bing site:facebook.com + Public FB Page Crawl + Full-Text Expansion.
    """
    q_clean = re.sub(r"\s+", " ", (query or "").strip())[:90]
    if len(q_clean) < 2:
        q_clean = "Rajasthan BJP Congress CM"
    q_geo = f"{q_clean} Rajasthan" if (rajasthan_only and "rajasthan" not in q_clean.lower() and "राजस्थान" not in q_clean) else q_clean

    site_prefix = "site:facebook.com/groups" if scope == "groups" else ("site:facebook.com/reel OR site:facebook.com/watch" if scope == "reels" else "site:facebook.com")
    search_q = f"{site_prefix} {q_geo}"

    cache_k = f"fbcrawl:{scope}:{q_geo.lower()}"
    now = time.time()
    if not force:
        ent = _CRAWL_CACHE.get(cache_k)
        if ent and (now - float(ent.get("ts", 0))) < FB_CRAWL_CACHE_TTL:
            CRAWL_STATS["cache_hits"] += 1
            return list(ent.get("items") or [])[:max_items], ""

    CRAWL_STATS["fb_crawler_calls"] += 1
    CRAWL_STATS["last_fb_run_ts"] = now

    tasks = [
        _fb_discover_ddg_html(search_q, sem_get, max_items=max_items),
        _fb_discover_bing_rss(search_q, sem_get, max_items=max_items),
    ]
    if _get_crawl4ai_key():
        tasks.append(search_web_crawl4ai(search_q, sem_post, max_items=max_items, force=force))

    res_list = await asyncio.gather(*tasks, return_exceptions=True)
    raw_rows: List[Dict[str, str]] = []
    for r in res_list:
        if isinstance(r, list):
            for row in r:
                if not isinstance(row, dict):
                    continue
                u = normalize_url(str(row.get("url") or ""))
                if not u or "facebook.com" not in u.lower():
                    continue
                txt = str(row.get("text") or row.get("snippet") or "").strip()
                if len(txt) < 18:
                    continue
                raw_rows.append({
                    "author": str(row.get("author") or _fb_author_from_url(u, str(row.get("title") or "")))[:70],
                    "text": txt[:1600],
                    "url": u,
                    "engine": str(row.get("engine") or "Crawl4AI FB Search"),
                })

    # If search discovery returned few rows, crawl public Rajasthan official/media FB pages directly!
    if len(raw_rows) < 4 and (_get_crawl4ai_key() or _get_scrapingant_key()):
        page_rows = await _fb_crawl_public_pages_via_crawler(sem_get, sem_post, max_pages=2)
        raw_rows.extend(page_rows)

    seen_u: Set[str] = set()
    items: List[Dict[str, Any]] = []
    for row in raw_rows:
        u_key = row["url"].split("?")[0].lower()
        if u_key in seen_u:
            continue
        seen_u.add(u_key)
        pid = hashlib.md5(u_key.encode("utf-8")).hexdigest()[:16]
        if build_item_fn:
            it = build_item_fn(
                id_=f"fbcrawl_{pid}",
                source="FACEBOOK",
                author=row["author"],
                text=row["text"],
                url=row["url"],
                ts=time.time(),
                likes=0,
                retweets=0,
            )
            it["fb_kind"] = "crawler"
            it["crawler_engine"] = row["engine"]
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
        CRAWL_STATS["fb_crawler_ok"] += 1
        CRAWL_STATS["fb_crawler_items"] += len(items)
        _CRAWL_CACHE[cache_k] = {"ts": time.time(), "items": items, "text": "", "engine": "FB Fallback Crawler"}
        _log_crawl("FB Fallback Crawler", "FB_FALLBACK", q_geo, True, f"Extracted {len(items)} FB posts")
        if health_ok_fn:
            health_ok_fn("FB Crawler Fallback", len(items))
        return items, ""

    err_msg = "Crawler returned 0 FB posts for this query (check CRAWL4AI_API_KEY / SCRAPINGANT_API_KEY)"
    _log_crawl("FB Fallback Crawler", "FB_FALLBACK", q_geo, False, "", err_msg)
    if health_fail_fn:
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
    Automatically replaces truncated '...' snippets on FB/News items with full crawled post text.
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
            if cr.get("ok") and cr.get("text") and len(cr["text"]) > len(it.get("text") or "") + 35:
                it["text"] = cr["text"]
                it["_expanded"] = True
                it["_expand_engine"] = cr.get("engine", "")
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
