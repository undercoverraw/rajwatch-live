"""
CIU Watch — Plug-and-Play Smart Deep Reader & Crawler (crawl_module.py)
=======================================================================
3-Tier Zero-Waste Credit Architecture:
  Tier 1: Direct httpx fetch + clean article extractor (0 credits!)
  Tier 2: Crawl4AI Cloud API (CRAWL4AI_API_KEY — 1,000 free credits/mo, 0.1 credit/page)
  Tier 3: ScrapingAnt API (SCRAPINGANT_API_KEY — 10,000 free credits/mo, 1 credit plain / 10 credits JS)

Agar kabhi Crawl4AI ya ScrapingAnt ka endpoint/logic update karna ho,
to sirf is chhoti file ko replace karein — main.py chhedne ki zaroorat nahi!
"""
import asyncio
import html
import os
import re
import time
from typing import Any, Callable, Dict, Optional, Tuple

CRAWL4AI_API_KEY: str = (os.getenv("CRAWL4AI_API_KEY", "") or os.getenv("CRAWL4AI_KEY", "")).strip().strip('"').strip("'")
CRAWL4AI_API_URL: str = (os.getenv("CRAWL4AI_API_URL", "https://api.crawl4ai.com/scrape").strip() or "https://api.crawl4ai.com/scrape")
SCRAPINGANT_API_KEY: str = os.getenv("SCRAPINGANT_API_KEY", "").strip().strip('"').strip("'")

CRAWL_CACHE_TTL: int = 2 * 3600  # 2-hour shared URL cache
MAX_CRAWL_CACHE: int = 180

_CRAWL_CACHE: Dict[str, Dict[str, Any]] = {}
_CRAWL_LOCKS: Dict[str, asyncio.Lock] = {}

CRAWL_STATS: Dict[str, Any] = {
    "cache_hits": 0,
    "direct_ok": 0,
    "crawl4ai_ok": 0,
    "crawl4ai_fail": 0,
    "scrapingant_ok": 0,
    "scrapingant_fail": 0,
    "scrapingant_est_credits": 0,
    "last_engine": "",
    "last_err": "",
}

_BOT_BLOCK_HINTS = (
    "just a moment", "cf-browser-verification", "attention required", "access denied",
    "enable javascript", "captcha", "verify you are human", "robot check",
)

_BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "hi-IN,hi;q=0.9,en-IN;q=0.8,en;q=0.7",
}


def _html_to_clean_text(raw_html: str, max_chars: int = 2800) -> str:
    if not raw_html:
        return ""
    body = raw_html
    # Prefer <article> or <main> if present for cleaner news reading
    m_art = re.search(r"<article[^>]*>(.*?)</article>", body, re.S | re.I)
    if m_art and len(m_art.group(1)) > 250:
        body = m_art.group(1)
    else:
        m_main = re.search(r"<main[^>]*>(.*?)</main>", body, re.S | re.I)
        if m_main and len(m_main.group(1)) > 250:
            body = m_main.group(1)

    body = re.sub(r"<(script|style|noscript|svg|iframe|header|footer|nav|aside)[^>]*>.*?</\1>", " ", body, flags=re.S | re.I)
    body = re.sub(r"</(p|div|li|h1|h2|h3|h4|br|tr)>", "\n", body, flags=re.I)
    body = re.sub(r"<[^>]+>", " ", body)
    body = html.unescape(body)
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in body.splitlines()]
    lines = [ln for ln in lines if len(ln) >= 24]
    text = "\n".join(lines)
    return text[:max_chars].strip()


def _looks_blocked(raw: str) -> bool:
    low = (raw or "")[:4000].lower()
    return any(h in low for h in _BOT_BLOCK_HINTS)


async def _try_direct_http(url: str, sem_get: Callable[..., Any]) -> Optional[str]:
    try:
        r = await sem_get(url, kind="http", headers=_BROWSER_HEADERS, timeout=6)
        if r.status_code == 200 and r.text and not _looks_blocked(r.text):
            txt = _html_to_clean_text(r.text)
            if len(txt) >= 220:
                CRAWL_STATS["direct_ok"] += 1
                CRAWL_STATS["last_engine"] = "Direct HTTP (0 Credits)"
                return txt
    except Exception:
        pass
    return None


async def _try_crawl4ai(url: str, sem_post: Callable[..., Any]) -> Tuple[Optional[str], str]:
    key = (os.getenv("CRAWL4AI_API_KEY", "") or os.getenv("CRAWL4AI_KEY", "") or CRAWL4AI_API_KEY).strip().strip('"').strip("'")
    if not key:
        return None, ""
    endpoint = (os.getenv("CRAWL4AI_API_URL", "") or CRAWL4AI_API_URL).strip()
    try:
        r = await sem_post(
            endpoint,
            kind="http",
            headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
            json={"url": url},
            timeout=16,
        )
        if r.status_code == 200:
            data = r.json()
            md = ""
            if isinstance(data, dict):
                md = str(
                    data.get("markdown")
                    or (data.get("data") or {}).get("markdown")
                    or data.get("text")
                    or ""
                ).strip()
                if not md and isinstance(data.get("results"), list) and data["results"]:
                    md = str((data["results"][0] or {}).get("markdown") or "").strip()
            if len(md) >= 120:
                CRAWL_STATS["crawl4ai_ok"] += 1
                CRAWL_STATS["last_engine"] = "Crawl4AI Cloud"
                return md[:3000], ""
        err = f"Crawl4AI HTTP {r.status_code}: {(r.text or '')[:100]}"
        CRAWL_STATS["crawl4ai_fail"] += 1
        CRAWL_STATS["last_err"] = err
        return None, err
    except Exception as e:
        err = f"Crawl4AI: {str(e)[:100]}"
        CRAWL_STATS["crawl4ai_fail"] += 1
        CRAWL_STATS["last_err"] = err
        return None, err


async def _try_scrapingant(url: str, sem_get: Callable[..., Any], allow_js: bool = False) -> Tuple[Optional[str], str]:
    key = (os.getenv("SCRAPINGANT_API_KEY", "") or SCRAPINGANT_API_KEY).strip().strip('"').strip("'")
    if not key:
        return None, ""

    # Step 1: Plain non-browser Markdown (costs ONLY 1 credit out of 10,000/month!)
    modes = [("false", 1)]
    if allow_js:
        modes.append(("true", 10))

    last_err = ""
    for br_flag, credit_cost in modes:
        params: Dict[str, Any] = {
            "url": url,
            "x-api-key": key,
            "browser": br_flag,
            "timeout": 18,
        }
        if br_flag == "true":
            params["block_resource"] = ["image", "media", "font"]
        try:
            r = await sem_get(
                "https://api.scrapingant.com/v2/markdown",
                kind="http",
                params=params,
                timeout=22,
            )
            if r.status_code == 200 and r.text:
                md = r.text.strip()
                if len(md) >= 140 and not _looks_blocked(md):
                    CRAWL_STATS["scrapingant_ok"] += 1
                    CRAWL_STATS["scrapingant_est_credits"] += credit_cost
                    CRAWL_STATS["last_engine"] = f"ScrapingAnt ({'JS' if br_flag == 'true' else 'Plain'})"
                    return md[:3000], ""
            last_err = f"ScrapingAnt HTTP {r.status_code}: {(r.text or '')[:100]}"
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
    Fetches clean article/page text with 3-tier credit-saving fallback + 2h cache.
    Returns {"ok": bool, "engine": str, "text": str, "cached": bool, "error": str}.
    """
    u = (url or "").strip()
    if not u.startswith(("http://", "https://")):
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

        # Skip Direct HTTP for known heavy JS/login walls like facebook.com, go straight to paid-free APIs if allowed
        is_fb = "facebook.com" in u.lower() or "fb.com" in u.lower()
        txt: Optional[str] = None
        engine_used = ""
        errs = []

        if not is_fb:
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
                for old_u in sorted(_CRAWL_CACHE, key=lambda k: _CRAWL_CACHE[k]["ts"])[:40]:
                    _CRAWL_CACHE.pop(old_u, None)
            return {"ok": True, "engine": engine_used, "text": final_txt, "cached": False, "error": ""}

        return {"ok": False, "engine": "", "text": "", "cached": False, "error": " | ".join(errs)[:180] or "Unable to extract page text"}


def get_crawl_status() -> Dict[str, Any]:
    c4_key = (os.getenv("CRAWL4AI_API_KEY", "") or os.getenv("CRAWL4AI_KEY", "") or CRAWL4AI_API_KEY).strip()
    sa_key = (os.getenv("SCRAPINGANT_API_KEY", "") or SCRAPINGANT_API_KEY).strip()
    return {
        "crawl4ai_configured": bool(c4_key),
        "scrapingant_configured": bool(sa_key),
        "cache_entries": len(_CRAWL_CACHE),
        **CRAWL_STATS,
    }
