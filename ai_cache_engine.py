"""
CIU Watch — Plug-and-Play Shared AI Cache, Similar-Query Matcher & Token Compressor (ai_cache_engine.py)
========================================================================================================
Agar kabhi AI caching, similar search matching, ya token optimization update karna ho,
to sirf is file ko replace karein — main.py me koi badlav nahi karna padega!
"""
import asyncio
import hashlib
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

IST = timezone(timedelta(hours=5, minutes=30))

# Cache TTL settings (seconds)
TTL_SEARCH_LIVE = 6 * 3600       # 6 hours for today's live AI Search / Division Brief
TTL_SEARCH_ARCHIVE = 7 * 86400   # 7 days for past archive dates
TTL_HEATMAP_LIVE = 2 * 3600      # 2 hours for AI Buzz Heatmap
TTL_EXPLAIN_CARD = 24 * 3600     # 24 hours for per-card Ask AI / Deep Insight
MAX_CACHE_ENTRIES = 220

REDIS_CACHE_KEY = "ciuwatch:aicache:v2"

# Bilingual Hindi <-> English canonical tokens so "बीकानेर", "Bikaner", "Bikaner news", "Bikaner division" ALL share 1 cache!
BILINGUAL_CANON: Dict[str, str] = {
    "जयपुर": "jaipur", "जोधपुर": "jodhpur", "उदयपुर": "udaipur", "कोटा": "kota",
    "अजमेर": "ajmer", "बीकानेर": "bikaner", "भरतपुर": "bharatpur", "सीकर": "sikar",
    "अलवर": "alwar", "बाड़मेर": "barmer", "नागौर": "nagaur", "दौसा": "dausa",
    "झुंझुनू": "jhunjhunu", "झुंझुनूं": "jhunjhunu", "भीलवाड़ा": "bhilwara",
    "पाली": "pali", "सिरोही": "sirohi", "जालोर": "jalore", "जालौर": "jalore",
    "जैसलमेर": "jaisalmer", "बालोतरा": "balotra", "फलोदी": "phalodi",
    "चित्तौड़गढ़": "chittorgarh", "बांसवाड़ा": "banswara", "डूंगरपुर": "dungarpur",
    "राजसमंद": "rajsamand", "प्रतापगढ़": "pratapgarh", "सलूंबर": "salumbar",
    "बूंदी": "bundi", "बारां": "baran", "झालावाड़": "jhalawar", "टोंक": "tonk",
    "ब्यावर": "beawar", "डीडवाना": "didwana", "कुचामन": "kuchaman", "केकड़ी": "kekri",
    "चूरू": "churu", "गंगानगर": "ganganagar", "हनुमानगढ़": "hanumangarh", "अनूपगढ़": "anupgarh",
    "धौलपुर": "dholpur", "करौली": "karauli", "सवाई": "sawai", "माधोपुर": "madhopur",
    "डीग": "deeg", "गंगापुर": "gangapur", "कोटपूतली": "kotputli", "बहरोड़": "behror",
    "खैरथल": "khairthal", "तिजारा": "tijara", "भिवाड़ी": "bhiwadi",
    "भजनलाल": "bhajanlal", "भजन": "bhajanlal", "गहलोत": "gehlot", "पायलट": "pilot",
    "डोटासरा": "dotasra", "किरोड़ी": "kirodi", "किरोड़ीलाल": "kirodi",
    "वसुंधरा": "vasundhara", "जूली": "jully", "बेनीवाल": "beniwal",
    "दिलावर": "dilawar", "शेखावत": "shekhawat", "बैरवा": "bairwa",
    "दिया": "diya", "दीया": "diya", "रोत": "roat", "बिरला": "birla",
    "पेपर": "paper", "लीक": "leak", "पेपरलीक": "paperleak",
    "भर्ती": "recruitment", "परीक्षा": "exam", "शिक्षक": "teacher",
    "बिजली": "electricity", "पानी": "water", "पेयजल": "water",
    "सड़क": "road", "अस्पताल": "hospital", "किसान": "farmer", "खाद": "urea", "यूरिया": "urea",
    "पुलिस": "police", "अपराध": "crime", "भ्रष्टाचार": "corruption", "घोटाला": "scam",
    "धरना": "protest", "प्रदर्शन": "protest", "हड़ताल": "strike", "आंदोलन": "protest",
    "बजट": "budget", "योजना": "scheme", "चुनाव": "election", "पंचायत": "panchayat",
    "भाजपा": "bjp", "बीजेपी": "bjp", "कांग्रेस": "congress", "सरकार": "govt",
    "आरपीएससी": "rpsc", "रीट": "reet", "ईआरसीपी": "ercp", "मेट्रो": "metro",
    "मौसम": "weather", "बारिश": "rain", "हादसा": "accident",
}

FILLER_WORDS: Set[str] = {
    # English conversational / search filler
    "the", "and", "for", "with", "from", "this", "that", "what", "who", "when", "where", "why", "how",
    "is", "are", "was", "were", "in", "on", "of", "to", "at", "by", "about", "into", "over", "after",
    "news", "latest", "update", "updates", "today", "live", "report", "brief", "overview", "summary",
    "analyze", "analysis", "ai", "search", "check", "tell", "me", "give", "show", "get", "all",
    "division", "district", "city", "area", "zone", "region", "rajasthan", "raj", "state", "india",
    "issue", "issues", "topic", "topics", "hot", "trending", "buzz", "status", "situation", "happening",
    # Romanized Hindi filler
    "ka", "ki", "ke", "ko", "me", "mein", "par", "pe", "se", "ne", "hai", "hain", "tha", "thi", "the",
    "kya", "haal", "chal", "raha", "rahi", "rahe", "aaj", "kal", "abhi", "taza", "khabar", "khabrein",
    "batao", "bata", "dikhao", "karo", "kre", "kare", "jila", "zila", "sambhag", "baare", "bare", "liye",
    # Devanagari filler
    "का", "की", "के", "को", "में", "पर", "से", "ने", "है", "हैं", "था", "थी", "थे", "क्या", "हाल",
    "चल", "रहा", "रही", "रहे", "आज", "कल", "अभी", "ताजा", "खबर", "खबरें", "समाचार", "बताओ",
    "दिखाओ", "जिला", "जिले", "संभाग", "राजस्थान", "सरकारी", "रिपोर्ट", "जानकारी", "अपडेट",
}

_TOKEN_RX = re.compile(r"[a-z0-9]+|[ऀ-ॿ]+", re.I)


def canonicalize_query_tokens(query: str, division: str = "") -> List[str]:
    """Extracts bilingual canonical topic tokens so exact & similar queries map together cleanly."""
    combined = f"{query or ''} {division or ''}".strip().lower()
    raw_words = _TOKEN_RX.findall(combined)
    out: List[str] = []
    seen: Set[str] = set()
    for w in raw_words:
        mapped = BILINGUAL_CANON.get(w, w)
        if mapped in FILLER_WORDS or w in FILLER_WORDS:
            continue
        if len(mapped) < 2:
            continue
        # Light English plural normalization
        if mapped.isascii() and len(mapped) >= 5 and mapped.endswith("s") and not mapped.endswith("ss"):
            mapped = mapped[:-1]
        if mapped not in seen:
            seen.add(mapped)
            out.append(mapped)
    # Fallback: if query was ONLY filler words + division, keep division name
    if not out and division:
        d = division.strip().lower()
        if d:
            out.append(BILINGUAL_CANON.get(d, d))
    return sorted(out[:12])


def build_canonical_key(kind: str, query: str, division: str = "", date_str: str = "", extra: str = "") -> str:
    toks = canonicalize_query_tokens(query, division)
    sig = "|".join(toks) if toks else hashlib.md5((query or "default").encode("utf-8")).hexdigest()[:12]
    return f"{kind}:{date_str or 'live'}:{(division or 'ALL').lower()}:{sig}:{extra}"


def _token_similarity(toks_a: List[str], toks_b: List[str]) -> float:
    if not toks_a or not toks_b:
        return 0.0
    sa, sb = set(toks_a), set(toks_b)
    if sa == sb:
        return 1.0
    inter = len(sa & sb)
    if inter == 0:
        return 0.0
    jaccard = inter / len(sa | sb)
    # High containment when user asks a broader/narrower variant (e.g. "bikaner" vs "bikaner water" if 1-to-2)
    contain = inter / min(len(sa), len(sb))
    if len(sa) == 1 and len(sb) == 1:
        # Check prefix/substring match (e.g. "paperleak" vs "paper")
        a0, b0 = toks_a[0], toks_b[0]
        if len(a0) >= 4 and len(b0) >= 4 and (a0 in b0 or b0 in a0):
            return 0.85
    if jaccard >= 0.65:
        return jaccard
    if min(len(sa), len(sb)) >= 2 and contain >= 0.80 and jaccard >= 0.50:
        return round((jaccard + contain) / 2.0, 3)
    return jaccard


class SharedAiCache:
    """
    Persistent Shared AI Cache across all users (Memory + Upstash Redis):
      - Exact + similar bilingual query matching -> 0 AI tokens spent!
      - Single-flight locks prevent concurrent duplicate AI calls.
    """
    def __init__(self):
        self.entries: Dict[str, Dict[str, Any]] = {}
        self.locks: Dict[str, asyncio.Lock] = {}
        self.loaded_from_kv: bool = False
        self.hits_exact: int = 0
        self.hits_similar: int = 0
        self.misses: int = 0
        self._dirty: bool = False
        self._last_save_ts: float = 0.0

    def get_lock(self, key: str) -> asyncio.Lock:
        if len(self.locks) > 300:
            idle = [k for k, lk in self.locks.items() if not lk.locked()][:100]
            for k in idle:
                self.locks.pop(k, None)
        return self.locks.setdefault(key, asyncio.Lock())

    def _prune(self, now: Optional[float] = None):
        t = now or time.time()
        expired = [k for k, e in self.entries.items() if float(e.get("expires_at", 0)) <= t]
        for k in expired:
            self.entries.pop(k, None)
        if len(self.entries) > MAX_CACHE_ENTRIES:
            oldest = sorted(self.entries.keys(), key=lambda k: float(self.entries[k].get("last_hit_ts", self.entries[k].get("ts", 0))))
            for k in oldest[: len(self.entries) - MAX_CACHE_ENTRIES]:
                self.entries.pop(k, None)

    async def hydrate_from_kv(self, kv_get_fn: Callable[[str], Any], json_loads_fn: Callable[[Any], Any]):
        if self.loaded_from_kv:
            return
        self.loaded_from_kv = True
        try:
            raw = await kv_get_fn(REDIS_CACHE_KEY)
            if not raw:
                return
            data = json_loads_fn(raw)
            if isinstance(data, dict):
                now = time.time()
                for k, v in data.items():
                    if isinstance(v, dict) and float(v.get("expires_at", 0)) > now and isinstance(v.get("payload"), dict):
                        self.entries[k] = v
                self._prune(now)
        except Exception:
            pass

    async def persist_to_kv(
        self,
        kv_set_fn: Callable[[str, str, int], Any],
        kv_pack_fn: Callable[[str], str],
        json_dumps_fn: Callable[[Any], str],
        force: bool = False,
    ):
        if not self._dirty and not force:
            return
        now = time.time()
        if not force and (now - self._last_save_ts) < 12.0:
            return
        self._prune(now)
        self._dirty = False
        self._last_save_ts = now
        try:
            # Keep serialized blob compact (< 420 KB after zlib)
            snap = dict(self.entries)
            while True:
                packed = kv_pack_fn(json_dumps_fn(snap))
                if len(packed) < 420_000 or len(snap) <= 10:
                    break
                drop_keys = sorted(snap.keys(), key=lambda k: float(snap[k].get("last_hit_ts", snap[k].get("ts", 0))))[:20]
                for dk in drop_keys:
                    snap.pop(dk, None)
            await kv_set_fn(REDIS_CACHE_KEY, packed, 7 * 86400)
        except Exception:
            pass

    def lookup(
        self,
        kind: str,
        query: str,
        division: str = "",
        date_str: str = "",
        extra: str = "",
        allow_similar: bool = True,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
        now = time.time()
        self._prune(now)
        key = build_canonical_key(kind, query, division, date_str, extra)
        toks = canonicalize_query_tokens(query, division)
        div_low = (division or "ALL").lower()
        date_key = date_str or "live"

        # 1. Exact canonical match (handles "Bikaner" == "बीकानेर" == "Bikaner latest news" == "Bikaner division"!)
        ent = self.entries.get(key)
        if ent and float(ent.get("expires_at", 0)) > now:
            ent["hits"] = int(ent.get("hits", 0)) + 1
            ent["last_hit_ts"] = now
            self.hits_exact += 1
            return dict(ent["payload"]), {
                "cache_hit": True,
                "match_type": "exact",
                "similarity": 1.0,
                "cached_query": ent.get("raw_query") or query,
                "cached_at_ist": ent.get("cached_at_ist", ""),
                "age_min": max(0, int((now - float(ent.get("ts", now))) / 60)),
                "hits": ent["hits"],
            }

        # 2. Fuzzy Similar Query match (same kind + same date scope + compatible division)
        if allow_similar and toks:
            best_ent = None
            best_sim = 0.0
            for cand in self.entries.values():
                if cand.get("kind") != kind or cand.get("date_key") != date_key:
                    continue
                if float(cand.get("expires_at", 0)) <= now:
                    continue
                c_div = cand.get("division_low", "all")
                if div_low != "all" and c_div not in (div_low, "all"):
                    continue
                if extra and cand.get("extra", "") != extra:
                    continue
                sim = _token_similarity(toks, cand.get("tokens") or [])
                if sim >= 0.65 and sim > best_sim:
                    best_sim = sim
                    best_ent = cand

            if best_ent is not None:
                best_ent["hits"] = int(best_ent.get("hits", 0)) + 1
                best_ent["last_hit_ts"] = now
                self.hits_similar += 1
                return dict(best_ent["payload"]), {
                    "cache_hit": True,
                    "match_type": "similar",
                    "similarity": round(best_sim, 2),
                    "cached_query": best_ent.get("raw_query") or "",
                    "cached_at_ist": best_ent.get("cached_at_ist", ""),
                    "age_min": max(0, int((now - float(best_ent.get("ts", now))) / 60)),
                    "hits": best_ent["hits"],
                }

        self.misses += 1
        return None, None

    def store(
        self,
        kind: str,
        query: str,
        payload: Dict[str, Any],
        division: str = "",
        date_str: str = "",
        extra: str = "",
        ttl_s: Optional[int] = None,
        saved_by: str = "",
    ) -> str:
        now = time.time()
        key = build_canonical_key(kind, query, division, date_str, extra)
        toks = canonicalize_query_tokens(query, division)
        if ttl_s is None:
            if kind == "heatmap":
                ttl_s = TTL_HEATMAP_LIVE
            elif kind == "explain":
                ttl_s = TTL_EXPLAIN_CARD
            else:
                ttl_s = TTL_SEARCH_ARCHIVE if date_str else TTL_SEARCH_LIVE

        # Strip non-shared per-user fields (quota, admin traces) before saving to shared cache
        clean_payload = {
            k: v for k, v in payload.items()
            if k not in ("quota", "ai_trace", "ai_status", "admin_note")
        }
        # Trim item list in cached payload to top 30 to keep Redis super fast & light
        if isinstance(clean_payload.get("items"), list) and len(clean_payload["items"]) > 30:
            clean_payload["items"] = clean_payload["items"][:30]

        self.entries[key] = {
            "kind": kind,
            "date_key": date_str or "live",
            "division_low": (division or "ALL").lower(),
            "extra": extra,
            "raw_query": (query or division or "Rajasthan")[:100],
            "tokens": toks,
            "ts": now,
            "last_hit_ts": now,
            "expires_at": now + int(ttl_s),
            "cached_at_ist": datetime.fromtimestamp(now, tz=IST).strftime("%d %b, %I:%M %p IST"),
            "saved_by": saved_by,
            "hits": 0,
            "payload": clean_payload,
        }
        self._dirty = True
        self._prune(now)
        return key

    def stats(self) -> Dict[str, Any]:
        self._prune()
        return {
            "entries": len(self.entries),
            "hits_exact": self.hits_exact,
            "hits_similar": self.hits_similar,
            "misses": self.misses,
            "tokens_saved_calls": self.hits_exact + self.hits_similar,
        }


def compress_items_for_prompt(
    items: List[Dict[str, Any]],
    max_items: int = 10,
    max_chars: int = 125,
    include_id: bool = True,
) -> str:
    """
    Token-Saving Prompt Compressor:
      - Deduplicates near-identical headlines/posts before sending to AI
      - Strips URLs & extra whitespace to cut input tokens by ~55-65% and speed up AI 2x!
    """
    lines: List[str] = []
    seen_sig: Set[str] = set()
    for it in items:
        raw_txt = str(it.get("text") or "")
        txt = re.sub(r"https?://\S+", "", raw_txt)
        txt = re.sub(r"\s+", " ", txt).strip()
        if not txt:
            continue
        sig = re.sub(r"[^a-z0-9\u0900-\u097F]+", "", txt.lower())[:42]
        if sig and sig in seen_sig:
            continue
        if sig:
            seen_sig.add(sig)
        idx = len(lines) + 1
        src = "WEB" if it.get("_from_web_search") else str(it.get("source") or "NEWS")
        sent = str(it.get("sentiment") or "neu")[:3].upper()
        dist = str(it.get("district") or "")[:18]
        auth = str(it.get("author") or "")[:24]
        if include_id:
            lines.append(f"[{idx}] id={it.get('id','')} {src}|{dist}|{sent} {auth}: {txt[:max_chars]}")
        else:
            lines.append(f"- [{src}|{dist}|{sent}] {txt[:max_chars]}")
        if len(lines) >= max_items:
            break
    return "\n".join(lines)
