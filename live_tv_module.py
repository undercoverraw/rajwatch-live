"""
CIU Watch — Plug-and-Play Live TV Module (live_tv_module.py)
============================================================
Agar kabhi Live TV me error aaye ya naya channel add/change karna ho,
to sirf is chhoti file ko replace karein — main.py chhedne ki zaroorat nahi!
"""
import asyncio
import re
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

# Active Rajasthan Live TV Channels: (Display Name, YouTube Channel ID)
LIVE_TV_CHANNELS: List[Tuple[str, str]] = [
    ("First India News", "UC_cZYFovNQTsKw1ZLmO_AMA"),
    ("Zee Rajasthan", "UCfnvGSUXKIuaCv-9E9a2UJg"),
    ("News18 Rajasthan", "UC7FlLbNo66YsCEAPuJITiNg"),
    ("NDTV Rajasthan", "UC3Qk0GlU1Cnd4lkK6GFefRA"),
    ("Rajasthan Tak", "UCb1ScGnYiuIlc8AT5if67hg"),
]

TV_LIVE_HEADERS: Dict[str, str] = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9,hi;q=0.8",
    "Cookie": "CONSENT=YES+cb; SOCS=CAI",
}


def _channel_live_embed(cid: str) -> str:
    """Official YouTube channel live_stream embed URL — works even when scraping is blocked!"""
    return f"https://www.youtube.com/embed/live_stream?channel={cid}&autoplay=1&mute=1&rel=0&playsinline=1"


def _video_embed(vid: str) -> str:
    return f"https://www.youtube.com/embed/{vid}?autoplay=1&mute=1&rel=0&playsinline=1"


async def resolve_single_channel(
    name: str,
    cid: str,
    sem_get: Callable[..., Any],
    yt_items: List[Dict[str, Any]],
    health_ok: Callable[[str, int], None],
    health_fail: Callable[[str, Any], None],
) -> Dict[str, Any]:
    vid: Optional[str] = None
    is_live = False
    mode = "channel_live_embed"
    fallback_embed = _channel_live_embed(cid)
    channel_live_url = f"https://www.youtube.com/channel/{cid}/live"

    # Strategy 1: Direct YouTube /channel/{cid}/live check
    try:
        r = await sem_get(channel_live_url, kind="yt", headers=TV_LIVE_HEADERS, timeout=6)
        if r.status_code == 200 and r.text:
            body = r.text
            # Verify it is an active live broadcast (not a random channel trailer)
            m_canon = re.search(
                r'<link rel="canonical" href="https://www\.youtube\.com/watch\?v=([A-Za-z0-9_-]{11})"',
                body,
            )
            m_live_flag = re.search(
                r'"videoId":"([A-Za-z0-9_-]{11})"[^}]{0,350}"isLive(?:Now)?":true',
                body,
            )
            if m_live_flag:
                vid, is_live, mode = m_live_flag.group(1), True, "live_flag"
            elif m_canon and ('"isLive":true' in body or '"isLiveNow":true' in body or '"isLiveContent":true' in body):
                vid, is_live, mode = m_canon.group(1), True, "canonical_live"
    except Exception:
        pass

    # Strategy 2: Check /channel/{cid}/streams tab for an active LIVE badge
    if not vid:
        try:
            r2 = await sem_get(
                f"https://www.youtube.com/channel/{cid}/streams",
                kind="yt",
                headers=TV_LIVE_HEADERS,
                timeout=6,
            )
            if r2.status_code == 200 and r2.text:
                m_live = re.search(
                    r'"videoId":"([A-Za-z0-9_-]{11})".{0,1800}?"(?:style|overlayStyle)":"LIVE"',
                    r2.text,
                )
                if m_live:
                    vid, is_live, mode = m_live.group(1), True, "streams_live"
        except Exception as e:
            health_fail(f"TV {name}", e)

    # Strategy 3: Check cached YouTube RSS items for a live video from this channel
    if not vid and yt_items:
        ch_vids = [
            it for it in sorted(yt_items, key=lambda x: x.get("ts", 0), reverse=True)
            if (it.get("author") or "").lower() == name.lower()
            and len(str(it.get("video_id") or "")) == 11
        ]
        for it in ch_vids:
            if re.search(r"\blive\b|लाइव", it.get("text", ""), re.I):
                vid, is_live, mode = it["video_id"], True, "rss_live"
                break

    # Strategy 4: Guaranteed Channel Live Stream Embed (never fails with empty embed_url!)
    health_ok(f"TV {name}", 1)
    if vid:
        return {
            "source": name,
            "channel_id": cid,
            "is_live": is_live,
            "mode": mode,
            "video_id": vid,
            "embed_url": _video_embed(vid),
            "fallback_embed_url": fallback_embed,
            "thumb": f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg",
            "watch_url": f"https://www.youtube.com/watch?v={vid}",
            "channel_live_url": channel_live_url,
            "updated_ts": time.time(),
        }

    return {
        "source": name,
        "channel_id": cid,
        "is_live": True,
        "mode": "channel_live_embed",
        "video_id": "",
        "embed_url": fallback_embed,
        "fallback_embed_url": fallback_embed,
        "thumb": "",
        "watch_url": channel_live_url,
        "channel_live_url": channel_live_url,
        "updated_ts": time.time(),
    }


async def fetch_all_live_tv(
    sem_get: Callable[..., Any],
    yt_items: List[Dict[str, Any]],
    health_ok: Callable[[str, int], None],
    health_fail: Callable[[str, Any], None],
) -> List[Dict[str, Any]]:
    tasks = [
        resolve_single_channel(name, cid, sem_get, yt_items, health_ok, health_fail)
        for name, cid in LIVE_TV_CHANNELS
    ]
    res = await asyncio.gather(*tasks, return_exceptions=True)
    out: List[Dict[str, Any]] = []
    for (name, cid), item in zip(LIVE_TV_CHANNELS, res):
        if isinstance(item, dict):
            out.append(item)
        else:
            out.append({
                "source": name,
                "channel_id": cid,
                "is_live": True,
                "mode": "channel_live_embed",
                "video_id": "",
                "embed_url": _channel_live_embed(cid),
                "fallback_embed_url": _channel_live_embed(cid),
                "thumb": "",
                "watch_url": f"https://www.youtube.com/channel/{cid}/live",
                "channel_live_url": f"https://www.youtube.com/channel/{cid}/live",
                "updated_ts": time.time(),
            })
    return out
