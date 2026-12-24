"""
CIU Watch — Integrated Smart Search & Full-Text Post Crawler (crawl_module.py)
==============================================================================
Works automatically inside CIU Watch Search, AI Deep Insight, and FB/News expansion:
  Tier 1: Direct httpx fetch + clean article/meta extractor (0 credits!)
  Tier 2: Crawl4AI Cloud API (CRAWL4AI_API_KEY — /scrape, /tools/scrape, /search)
  Tier 3: ScrapingAnt API (SCRAPINGANT_API_KEY — /v2/markdown JSON parser, 1 cr plain / 10 cr JS)

All responses are cached in shared memory (2h TTL) with single-flight locking so
credits are never wasted on duplicate URLs.
"""
import asyncio
import html
import os
import re
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

CRAWL4AI_API_KEY: str = (os.getenv("CRAWL4AI_API_KEY", "") or os.getenv("CRAWL4AI_KEY", "")).strip().strip('"').strip("'")
CRAWL4AI_API_URL: str = (os.getenv("CRAWL4AI_API_URL", "https://api.crawl4ai.com/scrape").strip() or "https://api.crawl4ai.com/scrape")
SCRAPINGANT_API_KEY: str = os.getenv("SCRAPINGANT_API_KEY", "").strip().strip('"').strip("'")

CRAWL_CACHE_TTL: int = 2 * 3600  # 2-hour shared URL cache
MAX_CRAWL_CACHE: int = 250

_CRAWL_CACHE: Dict[str, Dict[str, Any]] = {}
_CRAWL_LOCKS: Dict[str, asyncio.Lock] = {}

CRAWL_STATS: Dict[str, Any] = {
    "cache_hits": 0,
    "direct_ok": 0,
    "crawl4ai_ok": 0,
    "crawl4ai_search_ok": 0,
    "crawl4ai_fail": 0,
    "scrapingant_ok": 0,
    "scrapingant_fail": 0,
    "scrapingant_est_credits": 0,
    "posts_expanded": 0,
    "last_engine": "",
    "last_err": "",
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
    # Remove markdown images ![alt](url)
    s = re.sub(r"!\[[^\]]*\]\([^)]+\)", " ", s)
    # Replace markdown links [label](url) with just label
    s = re.sub(r"\[([^\]]{1,160})\]\([^)]+\)", r"\1", s)
    # Strip bare URLs and markdown symbols
    s = re.sub(r"https?://\S+", " ", s)
    s = re.sub(r"[#*_`>|]+", " ", s)
    lines: List[str] = []
    seen: set = set()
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
        r = await sem_get(url, kind="http", headers=_BROWSER_HEADERS, timeout=6)
        if r.status_code == 200 and r.text:
            if not _looks_blocked(r.text):
                txt = _html_to_clean_text(r.text)
                if len(txt) >= 180:
                    CRAWL_STATS["direct_ok"] += 1
                    CRAWL_STATS["last_engine"] = "Direct HTTP (0 Credits)"
                    return txt
            else:
                # Even on login-walled FB pages, og:description sometimes has full caption
                meta = _extract_meta_desc(r.text)
                if len(meta) >= 80:
                    CRAWL_STATS["direct_ok"] += 1
                    CRAWL_STATS["last_engine"] = "Direct Meta (0 Credits)"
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
                if len(cleaned) >= 90 and not _looks_blocked(cleaned):
                    CRAWL_STATS["crawl4ai_ok"] += 1
                    CRAWL_STATS["last_engine"] = "Crawl4AI Cloud"
                    return cleaned, ""
                last_err = "Crawl4AI returned empty/blocked content"
                continue
            last_err = f"Crawl4AI HTTP {r.status_code}: {(r.text or '')[:100]}"
            if r.status_code in (401, 402, 403, 429):
                break
        except Exception as e:
            last_err = f"Crawl4AI: {str(e)[:100]}"

    CRAWL_STATS["crawl4ai_fail"] += 1
    CRAWL_STATS["last_err"] = last_err
    return None, last_err


async def _try_scrapingant(url: str, sem_get: Callable[..., Any], allow_js: bool = False) -> Tuple[Optional[str], str]:
    key = _get_scrapingant_key()
    if not key:
        return None, ""

    # Step 1: Plain non-browser Markdown (ONLY 1 credit out of 10,000/month!)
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
                # Official ScrapingAnt /v2/markdown returns JSON: {"url": "...", "markdown": "..."}
                raw_md = ""
                try:
                    j = r.json()
                    if isinstance(j, dict):
                        raw_md = str(j.get("markdown") or j.get("content") or j.get("text") or "").strip()
                except Exception:
                    raw_md = r.text.strip()

                cleaned = _clean_markdown_text(raw_md)
                if len(cleaned) >= 90 and not _looks_blocked(cleaned):
                    try:
                        real_cost = int(r.headers.get("Ant-credits-cost") or r.headers.get("ant-credits-cost") or default_cost)
                    except Exception:
                        real_cost = default_cost
                    CRAWL_STATS["scrapingant_ok"] += 1
                    CRAWL_STATS["scrapingant_est_credits"] += max(1, real_cost)
                    CRAWL_STATS["last_engine"] = f"ScrapingAnt ({'JS' if br_flag == 'true' else 'Plain'})"
                    return cleaned, ""
                last_err = "ScrapingAnt returned short/blocked markdown"
            else:
                last_err = f"ScrapingAnt HTTP {r.status_code}: {(r.text or '')[:100]}"
                if r.status_code in (401, 402, 403, 429):
                    break
        except Exception as e:
            last_err = f"ScrapingAnt: {str(e)[:100]}"

    CRAWL_STATS["scrapingant_fail"] += 1
    CRAWL_STATS["last_err"] = last_err
    return None, last_err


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

        # Tier 1: Direct HTTP (0 credits) — also checks og:description on FB/news
        txt = await _try_direct_http(u, sem_get)
        if txt:
            engine_used = "Direct HTTP"

        # Tier 2: Crawl4AI Cloud
        if not txt:
            txt, e1 = await _try_crawl4ai(u, sem_post)
            if txt:
                engine_used = "Crawl4AI Cloud"
            elif e1:
                errs.append(e1)

        # Tier 3: ScrapingAnt (/v2/markdown JSON)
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
) -> List[Dict[str, str]]:
    """
    Uses Crawl4AI Cloud /search (same CRAWL4AI_API_KEY) directly inside CIU Watch search!
    Returns list of {"title", "snippet", "url", "author"} dicts.
    """
    key = _get_crawl4ai_key()
    q = re.sub(r"\s+", " ", (query or "").strip())[:140]
    if not key or len(q) < 2:
        return []
    cache_k = f"c4search:{q.lower()}"
    ent = _CRAWL_CACHE.get(cache_k)
    if ent and (time.time() - float(ent.get("ts", 0))) < 1800:
        CRAWL_STATS["cache_hits"] += 1
        return list(ent.get("rows") or [])[:max_items]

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
                CRAWL_STATS["last_engine"] = "Crawl4AI Search"
                _CRAWL_CACHE[cache_k] = {"ts": time.time(), "rows": rows, "text": "", "engine": "Crawl4AI Search"}
                return rows
        except Exception:
            continue
    return []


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
        # Only expand items that look truncated ('...' or '…') or very short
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
    return {
        "crawl4ai_configured": bool(_get_crawl4ai_key()),
        "scrapingant_configured": bool(_get_scrapingant_key()),
        "cache_entries": len(_CRAWL_CACHE),
        **CRAWL_STATS,
    }
