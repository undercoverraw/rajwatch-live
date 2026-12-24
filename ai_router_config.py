"""
CIU Watch — Plug-and-Play AI Speed & Provider Config (ai_router_config.py)
==========================================================================
Agar kisi AI provider ka model band ho jaye, timeout badalna ho, ya fast routing
tune karni ho — sirf is chhoti file ko edit/replace karein!
"""
from typing import Any, Dict, List

# Snappy HTTP timeouts (seconds) — prevents waiting 28s on a hung provider!
PROVIDER_TIMEOUTS: Dict[str, int] = {
    "groq": 12,
    "gemini": 14,
    "cloudflare": 14,
    "nvidia": 16,
    "openrouter": 14,
}

# Latency caps for external context fetch BEFORE calling AI (keeps total AI analyze < 4-5s!)
WEB_SEARCH_BUDGET_S: float = 4.2
GSHEET_SEARCH_BUDGET_S: float = 4.0
SKIP_WEB_IF_INTERNAL_MIN: int = 8  # If dashboard already has >= 8 posts on topic, skip slow DDG/Wiki!

# Expected baseline latency (ms) before live latency measurements are recorded
DEFAULT_PROVIDER_LATENCY_MS: Dict[str, int] = {
    "groq": 1400,
    "gemini": 3200,
    "cloudflare": 4200,
    "nvidia": 4800,
    "openrouter": 5800,
}

# Fast-first fallback model lists (non-reasoning chat/JSON models prioritized for speed & valid JSON!)
GROQ_FAST_MODELS: List[str] = [
    "llama-3.1-8b-instant",
    "llama-3.3-70b-versatile",
    "openai/gpt-oss-20b",
    "qwen/qwen3-32b",
]
GROQ_SMART_MODELS: List[str] = [
    "llama-3.3-70b-versatile",
    "llama-3.1-8b-instant",
    "openai/gpt-oss-120b",
    "qwen/qwen3-32b",
]

GEMINI_FAST_MODELS: List[str] = [
    "gemini-2.5-flash-lite",
    "gemini-2.5-flash",
    "gemini-2.0-flash",
]
GEMINI_SMART_MODELS: List[str] = [
    "gemini-2.5-flash",
    "gemini-2.5-flash-lite",
    "gemini-2.0-flash",
]

CLOUDFLARE_FAST_MODELS: List[str] = [
    "@cf/meta/llama-3.1-8b-instruct",
    "@cf/meta/llama-4-scout-17b-16e-instruct",
    "@cf/zai-org/glm-4.7-flash",
]
CLOUDFLARE_SMART_MODELS: List[str] = [
    "@cf/meta/llama-3.3-70b-instruct-fp8-fast",
    "@cf/meta/llama-4-scout-17b-16e-instruct",
    "@cf/meta/llama-3.1-8b-instruct",
]

OPENROUTER_MODELS: List[str] = [
    "openrouter/free",
    "google/gemma-4-26b-a4b-it:free",
    "google/gemma-4-31b-it:free",
]


def order_providers_by_speed(
    healthy: List[str],
    cooling: List[str],
    provider_stats: Dict[str, Dict[str, Any]],
    mode: str = "balanced",
    rr_turn: int = 0,
    prefer_fastest: bool = True,
) -> List[str]:
    """
    Latency-Aware Smart Routing:
      - Interactive UI calls (prefer_fastest=True) ALWAYS pick the fastest healthy AI first (e.g. Groq ~1.4s!)
        so users never wait 12-25s for slow models unless the fast AI is rate-limited.
      - Background/balanced calls distribute load across fast healthy providers.
    """
    if not healthy:
        return list(cooling)

    def _eff_ms(p: str) -> int:
        st = provider_stats.get(p) or {}
        measured = int(st.get("avg_ms") or 0)
        return measured if measured > 0 else DEFAULT_PROVIDER_LATENCY_MS.get(p, 5000)

    ranked = sorted(healthy, key=_eff_ms)
    if not prefer_fastest and mode == "balanced" and len(ranked) > 1:
        # Rotate only among reasonably fast providers (< 6s avg) so slow providers don't drag down UX
        fast_group = [p for p in ranked if _eff_ms(p) <= 6000] or ranked[:2]
        slow_group = [p for p in ranked if p not in fast_group]
        start = rr_turn % len(fast_group)
        ranked = fast_group[start:] + fast_group[:start] + slow_group

    return ranked + list(cooling)
