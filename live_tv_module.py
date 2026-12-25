"""
CIU Watch — Reliable Multi-Tier Rajasthan Live News TV Resolver (live_tv_module.py)
===================================================================================
Eliminates "This video is unavailable" on First India News, News18 Rajasthan,
NDTV Rajasthan, Zee Rajasthan & Rajasthan Tak by:
  1) Resolving real live videoId from /live (channel ID + @handle)
  2) Falling back to /streams tab ytInitialData (live now + recent broadcasts)
  3) Falling back to YouTube Live-Now search (sp=EgJAAQ%3D%3D)
  4) Falling back to channel /videos + cached yt_items
  5) Verifying EVERY videoId via youtube.com/oembed before returning embed_url & Alt Stream
"""
import asyncio
import json
import re
import urllib.parse
from typing import Any, Callable, Dict, List, Tuple

YT_LIVE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Cookie": "CONSENT=YES+cb; SOCS=CAI",
}

LIVE_TV_CHANNELS: List[Dict[str, str]] = [
    {"name": "First India News", "cid": "UC_cZYFovNQTsKw1ZLmO_AMA", "handle": "@FirstIndiaNews"},
    {"name": "Zee Rajasthan", "cid": "UCfnvGSUXKIuaCv-9E9a2UJg", "handle": "@ZeeRajasthanNews"},
    {"name": "News18 Rajasthan", "cid": "UC7FlLbNo66YsCEAPuJITiNg", "handle": "@News18Rajasthan"},
    {"name": "NDTV Rajasthan", "cid": "UC3Qk0GlU1Cnd4lkK6GFefRA", "handle": "@NDTVRajasthan"},
    {"name": "Rajasthan Tak", "cid": "UCb1ScGnYiuIlc8AT5if67hg", "handle": "@RajasthanTak"},
]


async def _verify_embeddable(vid: str, sem_get: Callable[..., Any]) -> bool:
    if not vid or not re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
        return False
    try:
        u = f"https://www.youtube.com/oembed?url=https://www.youtube.com/watch?v={vid}&format=json"
        r = await sem_get(u, kind="yt", headers=YT_LIVE_HEADERS, timeout=5)
        return r.status_code == 200
    except Exception:
        return False


def _extract_vids_from_initial_data(html_text: str) -> Tuple[List[str], List[str]]:
    """Returns (live_now_vids, recent_vids) from YouTube /streams, /videos, or /results HTML."""
    m = re.search(r"var ytInitialData\s*=\s*(\{.*?\});\s*</script>", html_text or "", re.S)
    if not m:
        m = re.search(r'ytInitialData"\s*\]\s*=\s*(\{.*?\});', html_text or "", re.S)
    if not m:
        return [], []
    try:
        data = json.loads(m.group(1))
    except Exception:
        return [], []

    live_vids: List[str] = []
    recent_vids: List[str] = []
    seen = set()

    def _walk(node: Any):
        if isinstance(node, dict):
            vr = node.get("videoRenderer") or node.get("gridVideoRenderer")
            if isinstance(vr, dict):
                vid = str(vr.get("videoId") or "").strip()
                if len(vid) == 11 and vid not in seen and not vr.get("upcomingEventData"):
                    seen.add(vid)
                    raw_s = json.dumps(vr)
                    is_live = (
                        ("BADGE_STYLE_TYPE_LIVE_NOW" in raw_s)
                        or ('"style":"LIVE"' in raw_s)
                        or ('"style": "LIVE"' in raw_s)
                        or ('"label":"LIVE"' in raw_s)
                        or ('"label": "LIVE"' in raw_s)
                    )
                    if is_live:
                        live_vids.append(vid)
                    else:
                        recent_vids.append(vid)
            for v in node.values():
                if isinstance(v, (dict, list)):
                    _walk(v)
        elif isinstance(node, list):
            for x in node:
                if isinstance(x, (dict, list)):
                    _walk(x)

    _walk(data)
    return live_vids, recent_vids


async def _resolve_channel(
    ch: Dict[str, str],
    sem_get: Callable[..., Any],
    yt_items: List[Dict[str, Any]],
    health_ok: Callable[[str, int], None],
    health_fail: Callable[[str, Any], None],
) -> Dict[str, Any]:
    name, cid, handle = ch["name"], ch["cid"], ch["handle"]
    live_candidates: List[str] = []
    fallback_candidates: List[str] = []

    def _add_live(v: str):
        if v and re.fullmatch(r"[A-Za-z0-9_-]{11}", v) and v not in live_candidates:
            live_candidates.append(v)

    def _add_fb(v: str):
        if v and re.fullmatch(r"[A-Za-z0-9_-]{11}", v) and v not in fallback_candidates:
            fallback_candidates.append(v)

    # Tier 1: Direct /live page (channel ID + @handle)
    for url in (f"https://www.youtube.com/channel/{cid}/live", f"https://www.youtube.com/{handle}/live"):
        try:
            r = await sem_get(url, kind="yt", headers=YT_LIVE_HEADERS, timeout=8)
            if r.status_code == 200 and r.text:
                body = r.text
                if '"playableInEmbed":false' not in body:
                    mc = re.search(
                        r'<link\s+rel="canonical"\s+href="https://www\.youtube\.com/watch\?v=([A-Za-z0-9_-]{11})"',
                        body,
                    )
                    mv = mc or re.search(r'"videoId"\s*:\s*"([A-Za-z0-9_-]{11})"', body)
                    if mv and ('"isLive":true' in body or '"isLiveNow":true' in body):
                        _add_live(mv.group(1))
                        break
        except Exception:
            pass

    # Tier 2: Channel /streams tab (catches 24x7 live broadcasts + recent streams)
    try:
        r2 = await sem_get(
            f"https://www.youtube.com/channel/{cid}/streams?hl=en&gl=IN",
            kind="yt",
            headers=YT_LIVE_HEADERS,
            timeout=8,
        )
        if r2.status_code == 200 and r2.text:
            lv, rv = _extract_vids_from_initial_data(r2.text)
            for v in lv[:4]:
                _add_live(v)
            for v in rv[:5]:
                _add_fb(v)
    except Exception:
        pass

    # Tier 3: YouTube Live-Now Search (sp=EgJAAQ%3D%3D)
    if not live_candidates:
        try:
            q = urllib.parse.quote(f"{name} live")
            r3 = await sem_get(
                f"https://www.youtube.com/results?search_query={q}&sp=EgJAAQ%3D%3D&hl=en&gl=IN",
                kind="yt",
                headers=YT_LIVE_HEADERS,
                timeout=8,
            )
            if r3.status_code == 200 and r3.text:
                lv, rv = _extract_vids_from_initial_data(r3.text)
                for v in lv[:3]:
                    _add_live(v)
                for v in rv[:3]:
                    _add_fb(v)
        except Exception:
            pass

    # Tier 4: Channel /videos tab + cached yt_items
    if not live_candidates and not fallback_candidates:
        try:
            r4 = await sem_get(
                f"https://www.youtube.com/channel/{cid}/videos?hl=en&gl=IN",
                kind="yt",
                headers=YT_LIVE_HEADERS,
                timeout=8,
            )
            if r4.status_code == 200 and r4.text:
                lv, rv = _extract_vids_from_initial_data(r4.text)
                for v in lv[:2]:
                    _add_live(v)
                for v in rv[:5]:
                    _add_fb(v)
        except Exception:
            pass

    for it in (yt_items or []):
        if (it.get("author") or "").lower() == name.lower() and it.get("video_id"):
            _add_fb(str(it["video_id"]).strip())

    # Verify via oEmbed so we NEVER return a dead or "This video is unavailable" embed!
    primary_vid, is_live = "", False
    for v in live_candidates:
        if await _verify_embeddable(v, sem_get):
            primary_vid, is_live = v, True
            break

    if not primary_vid:
        for v in fallback_candidates:
            if await _verify_embeddable(v, sem_get):
                primary_vid, is_live = v, False
                break

    alt_vid = ""
    for v in (live_candidates + fallback_candidates):
        if v != primary_vid and await _verify_embeddable(v, sem_get):
            alt_vid = v
            break

    watch_url = f"https://www.youtube.com/watch?v={primary_vid}" if primary_vid else f"https://www.youtube.com/{handle}/live"
    embed_url = f"https://www.youtube.com/embed/{primary_vid}?autoplay=1&rel=0" if primary_vid else ""
    fallback_embed = f"https://www.youtube.com/embed/{alt_vid}?autoplay=1&rel=0" if alt_vid else embed_url
    thumb = f"https://i.ytimg.com/vi/{primary_vid}/hqdefault.jpg" if primary_vid else ""

    if primary_vid:
        health_ok(f"TV {name}", 1)
    else:
        health_fail(f"TV {name}", "No embeddable live/latest stream found")

    return {
        "source": name,
        "channel_id": cid,
        "video_id": primary_vid,
        "is_live": is_live,
        "embed_url": embed_url,
        "fallback_embed_url": fallback_embed,
        "watch_url": watch_url,
        "thumb": thumb,
    }


async def fetch_all_live_tv(
    sem_get: Callable[..., Any],
    yt_items: List[Dict[str, Any]],
    health_ok: Callable[[str, int], None],
    health_fail: Callable[[str, Any], None],
) -> List[Dict[str, Any]]:
    res = await asyncio.gather(
        *(_resolve_channel(ch, sem_get, yt_items, health_ok, health_fail) for ch in LIVE_TV_CHANNELS),
        return_exceptions=True,
    )
    return [r for r in res if isinstance(r, dict)]
