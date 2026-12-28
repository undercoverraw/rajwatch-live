import asyncio
from collections import Counter
import base64
import email.utils
import hashlib
import html
import io
import json
import logging
import os
import re
import secrets
import smtplib
import tempfile
import time
import urllib.parse
import zipfile
import zlib
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set, Tuple
from xml.sax.saxutils import escape as xml_escape

import feedparser
import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel
from twikit import Client
import ai_cache_engine
import ai_router_config
import live_tv_module
import fb_gql_module
import crawl_module
import intel_upgrades_module
from intel_os_store import IntelOSStore, OS_QUOTA_PREFIX, OS_RL_PREFIX
from intel_os_engines import PoliticalIntelOS
from intel_os_routes import create_intel_os_router

AI_SHARED_CACHE = ai_cache_engine.SharedAiCache()
INTEL_OS_STORE = IntelOSStore()
INTEL_OS = PoliticalIntelOS(INTEL_OS_STORE)

try:
    import orjson as _orjson
except ImportError:
    _orjson = None


def _json_dumps(obj: Any) -> str:
    if _orjson is not None:
        return _orjson.dumps(obj, option=_orjson.OPT_NON_STR_KEYS).decode("utf-8")
    return json.dumps(obj, ensure_ascii=False)


def _json_dumps_bytes(obj: Any) -> bytes:
    if _orjson is not None:
        return _orjson.dumps(obj, option=_orjson.OPT_NON_STR_KEYS)
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _json_loads(raw: Any) -> Any:
    if _orjson is not None:
        return _orjson.loads(raw)
    return json.loads(raw)


class FastJSONResponse(Response):
    media_type = "application/json"

    def render(self, content: Any) -> bytes:
        return _json_dumps_bytes(content)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ciu")

SERVER_ERROR_LOG: List[Dict[str, Any]] = []


class _RingErrorHandler(logging.Handler):
    def emit(self, record: logging.LogRecord):
        if record.levelno >= logging.WARNING:
            try:
                SERVER_ERROR_LOG.append({
                    "ts": time.time(),
                    "level": record.levelname,
                    "msg": self.format(record)[:320],
                })
                if len(SERVER_ERROR_LOG) > 60:
                    del SERVER_ERROR_LOG[:-60]
            except Exception:
                pass


_ring_h = _RingErrorHandler()
_ring_h.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
log.addHandler(_ring_h)

IST = timezone(timedelta(hours=5, minutes=30))
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
    "Accept-Language": "hi-IN,hi;q=0.9,en-IN;q=0.8,en;q=0.7",
}
YT_LIVE_HEADERS = {
    "User-Agent": HEADERS["User-Agent"],
    "Accept-Language": "en-US,en;q=0.9",
    "Cookie": "CONSENT=YES+cb; SOCS=CAI",
}

DEFAULT_KEYWORDS = ["Bhajanlal", "RajCMO", "Rajasthan govt", "Jaipur", "paper leak", "RPSC"]
UPSTASH_URL = os.getenv("UPSTASH_REDIS_REST_URL", "").strip().rstrip("/")
UPSTASH_TOKEN = os.getenv("UPSTASH_REDIS_REST_TOKEN", "").strip()
GSHEET_WEBHOOK_URL = os.getenv("GSHEET_WEBHOOK_URL", "").strip()
GSHEET_SECRET = os.getenv("GSHEET_SECRET", "").strip()
FB_SERPER_TTL = max(1200, int(os.getenv("FB_SERPER_TTL_SECONDS", "7200")))
FB_SEARCH_CACHE_TTL = max(600, int(os.getenv("FB_SEARCH_CACHE_SECONDS", "3600")))
SCRAPECREATORS_API_KEY = os.getenv("SCRAPECREATORS_API_KEY", "").strip()
META_AD_TOKEN = os.getenv("META_AD_TOKEN", "").strip()
META_GRAPH_VERSION = os.getenv("META_GRAPH_VERSION", "v27.0").strip() or "v27.0"
META_AD_TTL = max(900, int(os.getenv("META_AD_TTL_SECONDS", "3600")))
GROQ_MODEL_FAST = os.getenv("GROQ_MODEL_FAST", "llama-3.1-8b-instant").strip() or "llama-3.1-8b-instant"
GROQ_MODEL_SMART = os.getenv("GROQ_MODEL_SMART", "llama-3.3-70b-versatile").strip() or "llama-3.3-70b-versatile"
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip().strip('"').strip("'")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip() or "gemini-2.5-flash"
GEMINI_MODEL_FAST = os.getenv("GEMINI_MODEL_FAST", "gemini-2.5-flash-lite").strip() or "gemini-2.5-flash-lite"
CLOUDFLARE_ACCOUNT_ID = (os.getenv("CLOUDFLARE_ACCOUNT_ID", "") or os.getenv("CF_ACCOUNT_ID", "")).strip().strip('"').strip("'")
CLOUDFLARE_API_TOKEN = (os.getenv("CLOUDFLARE_API_TOKEN", "") or os.getenv("CF_API_TOKEN", "")).strip().strip('"').strip("'")
CLOUDFLARE_GLOBAL_API_KEY = (os.getenv("CLOUDFLARE_GLOBAL_API_KEY", "") or os.getenv("CLOUDFLARE_API_KEY", "") or os.getenv("CF_GLOBAL_API_KEY", "")).strip().strip('"').strip("'")
CLOUDFLARE_EMAIL = (os.getenv("CLOUDFLARE_EMAIL", "") or os.getenv("CF_EMAIL", "")).strip().strip('"').strip("'")
CLOUDFLARE_MODEL_FAST = os.getenv("CLOUDFLARE_MODEL_FAST", "@cf/meta/llama-3.1-8b-instruct").strip() or "@cf/meta/llama-3.1-8b-instruct"
CLOUDFLARE_MODEL_SMART = os.getenv("CLOUDFLARE_MODEL_SMART", "@cf/meta/llama-3.3-70b-instruct-fp8-fast").strip() or "@cf/meta/llama-3.3-70b-instruct-fp8-fast"
NVIDIA_BASE_URL = (os.getenv("NVIDIA_BASE_URL", "https://integrate.api.nvidia.com/v1").strip().rstrip("/") or "https://integrate.api.nvidia.com/v1")
NVIDIA_MODEL_FAST = os.getenv("NVIDIA_MODEL_FAST", "").strip()
NVIDIA_MODEL_SMART = os.getenv("NVIDIA_MODEL_SMART", "").strip()
NVIDIA_FALLBACK_MODELS = [m.strip() for m in os.getenv("NVIDIA_FALLBACK_MODELS", "").split(",") if m.strip()]
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "").strip().strip('"').strip("'")
OPENROUTER_MODEL = os.getenv("OPENROUTER_MODEL", "openrouter/free").strip() or "openrouter/free"
OPENROUTER_FALLBACK_MODELS = [m.strip() for m in os.getenv("OPENROUTER_FALLBACK_MODELS", "").split(",") if m.strip()]
AI_SMART_MODE = os.getenv("AI_SMART_MODE", "balanced").strip().lower()  # balanced (all 5 AIs) | failover
AI_PROVIDER_ORDER = [
    p.strip().lower() for p in os.getenv("AI_PROVIDER_ORDER", "").split(",")
    if p.strip().lower() in ("groq", "gemini", "cloudflare", "nvidia", "openrouter")
]
DEFAULT_AI_DAILY_LIMIT = max(0, min(500, int(os.getenv("DEFAULT_AI_DAILY_LIMIT", "25"))))
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "").strip()
GITHUB_REPO = os.getenv("GITHUB_REPO", "").strip()
GITHUB_BRANCH = os.getenv("GITHUB_BRANCH", "main").strip() or "main"

# ============================================================================
# AUTH, OTP EMAIL & HIDDEN ADMIN CONFIGURATION (Render Environment Variables)
# ============================================================================
def _parse_email_set(raw: str) -> Set[str]:
    out: Set[str] = set()
    for tok in re.split(r"[,;\s\n]+", raw or ""):
        e = tok.strip().strip('"').strip("'").lower()
        if e and "@" in e:
            out.add(e)
    return out


_raw_super = os.getenv("SUPER_ADMIN_EMAILS", "") + " " + os.getenv("SUPER_ADMIN_EMAIL", "")
SUPER_ADMIN_EMAILS: Set[str] = _parse_email_set(_raw_super)
if not SUPER_ADMIN_EMAILS:
    log.warning("SECURITY NOTICE: SUPER_ADMIN_EMAILS environment variable is not set. Configure SUPER_ADMIN_EMAILS in Render Environment for Super Admin access.")
_raw_admins = os.getenv("ADMIN_EMAILS", "") + " " + os.getenv("ADMIN_EMAIL", "")
ENV_ADMIN_EMAILS: Set[str] = _parse_email_set(_raw_admins)
ADMIN_EMAILS: Set[str] = SUPER_ADMIN_EMAILS | ENV_ADMIN_EMAILS
ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "").strip()
DEPT_ACCOUNTS_ENV = os.getenv("DEPT_ACCOUNTS", "").strip()
BREVO_API_KEY = os.getenv("BREVO_API_KEY", "").strip()
SMTP_EMAIL = os.getenv("SMTP_EMAIL", "").strip()
SMTP_APP_PASSWORD = os.getenv("SMTP_APP_PASSWORD", "").replace(" ", "").strip()
OTP_FROM_EMAIL = (os.getenv("OTP_FROM_EMAIL", "").strip() or SMTP_EMAIL)
OTP_FROM_NAME = os.getenv("OTP_FROM_NAME", "CIU Watch").strip() or "CIU Watch"
ALLOWED_DOMAINS: Set[str] = {d.strip().lower().lstrip("@") for d in os.getenv("ALLOWED_EMAIL_DOMAINS", "").split(",") if d.strip()}

META_KEY = "ciuwatch:meta:v1"
AUTH_KEY = "ciuwatch:auth:v1"
SESS_KEY_PREFIX = "ciuwatch:sess:"
DAY_KEY_PREFIX = "ciuwatch:day:"
AUDIT_KEY_PREFIX = "ciuwatch:audit:"
DIGEST_KEY_PREFIX = "ciuwatch:digest:"
LEGACY_STATE_KEYS = ["ciuwatch:state:v4", "ciuwatch:state:v3"]
RETENTION_DAYS = max(2, min(7, int(os.getenv("RETENTION_DAYS", "3"))))
AUDIT_RETENTION_DAYS = max(3, min(14, int(os.getenv("AUDIT_RETENTION_DAYS", "7"))))
DAY_TTL_SECONDS = (RETENTION_DAYS + 1) * 86400
AUDIT_TTL_SECONDS = (AUDIT_RETENTION_DAYS + 1) * 86400
SESSION_TTL_SECONDS = 7 * 86400
STATE_DIR = Path(tempfile.gettempdir()) / "ciuwatch_store"
BG_COLLECT_INTERVAL = max(60, int(os.getenv("BG_COLLECT_SECONDS", "180")))
AUTOSAVE_INTERVAL = max(120, int(os.getenv("AUTOSAVE_SECONDS", "300")))
HEAVY_FLUSH_INTERVAL = max(600, int(os.getenv("HEAVY_FLUSH_SECONDS", "1800")))
GSHEET_SYNC_INTERVAL = max(30, int(os.getenv("GSHEET_SYNC_SECONDS", "60")))
# Ultra-Slim Upstash Mode: When Google Sheet is connected, keep heavy daily tweets/media in Google Sheet (NOT Upstash!)
# Cuts Upstash Redis bandwidth by >95% (safe under 10 GB/month Free Tier!).
UPSTASH_STORE_DAYS = os.getenv("UPSTASH_STORE_DAYS", "false" if GSHEET_WEBHOOK_URL else "true").strip().lower() in ("1", "true", "yes", "on")
UPSTASH_AUDIT_MAX_ROWS = max(50, min(500, int(os.getenv("UPSTASH_AUDIT_MAX_ROWS", "250"))))
DASHBOARD_CACHE_TTL = max(5, int(os.getenv("DASHBOARD_CACHE_SECONDS", "20")))


def parse_feed_env(name: str) -> List[Tuple[str, str]]:
    out = []
    for part in os.getenv(name, "").split(";"):
        if "|" in part:
            n, u = [x.strip() for x in part.split("|", 1)]
            if n and u.startswith("http"):
                out.append((n, u))
    return out


YOUTUBE_CHANNELS = [
    ("First India News", "UC_cZYFovNQTsKw1ZLmO_AMA"),
    ("Zee Rajasthan", "UCfnvGSUXKIuaCv-9E9a2UJg"),
    ("News18 Rajasthan", "UC7FlLbNo66YsCEAPuJITiNg"),
]


def _gn_site(domain: str) -> str:
    return f"https://news.google.com/rss/search?q={urllib.parse.quote(f'site:{domain} राजस्थान when:1d')}&hl=hi&gl=IN&ceid=IN:hi"


NEWSPAPER_FEEDS = [
    ("Dainik Bhaskar", _gn_site("bhaskar.com")),
    ("Rajasthan Patrika", _gn_site("patrika.com")),
    ("Zee News Rajasthan", _gn_site("zeenews.india.com")),
] + parse_feed_env("PAPER_FEEDS")
EXTRA_FEEDS = parse_feed_env("EXTRA_RSS")

# ============================================================================
# SMART KEYWORD NORMALIZATION & VARIANT EXPANSION
# ============================================================================
DEVANAGARI = re.compile(r"[\u0900-\u097F]")
_COMPACT_RX = re.compile(r"[\s\-_.,#@/\\|'\"`]+")


def compact_text(s: str) -> str:
    return _COMPACT_RX.sub("", (s or "").lower())


KEYWORD_ALIAS_GROUPS: List[List[str]] = [
    ["bhajanlal", "bhajan lal", "भजनलाल", "भजन लाल"],
    ["rajcmo", "raj cmo", "cmo rajasthan"],
    ["rajasthan govt", "rajasthangovt", "raj govt", "राजस्थान सरकार"],
    ["jaipur", "जयपुर"], ["jodhpur", "जोधपुर"], ["udaipur", "उदयपुर"], ["kota", "कोटा"],
    ["ajmer", "अजमेर"], ["bikaner", "बीकानेर"], ["bharatpur", "भरतपुर"], ["sikar", "सीकर"],
    ["alwar", "अलवर"], ["barmer", "बाड़मेर"], ["nagaur", "नागौर"], ["rajasthan", "राजस्थान"],
    ["paper leak", "paperleak", "पेपर लीक"],
    ["zila pramukh", "zilapramukh", "jila pramukh", "jilapramukh", "जिला प्रमुख"],
    ["ashok gehlot", "ashokgehlot", "gehlot", "अशोक गहलोत", "गहलोत"],
    ["sachin pilot", "sachinpilot", "सचिन पायलट", "पायलट"],
    ["govind singh dotasra", "dotasra", "डोटासरा"],
    ["diya kumari", "diyakumari", "दिया कुमारी", "दीया कुमारी"],
    ["prem chand bairwa", "premchand bairwa", "premchandbairwa", "bairwa", "प्रेमचंद बैरवा"],
    ["vasundhara raje", "vasundhararaje", "vasundhara", "वसुंधरा राजे", "वसुंधरा"],
    ["kirodi lal", "kirodilal", "kirodi", "किरोड़ी लाल", "किरोड़ीलाल"],
    ["tikaram jully", "tikaramjully", "tika ram jully", "tikaramjullyinc", "टीकाराम जूली"],
    ["hanuman beniwal", "hanumanbeniwal", "beniwal", "हनुमान बेनीवाल"],
    ["madan dilawar", "madandilawar", "dilawar", "मदन दिलावर"],
    ["madan rathore", "madanrathore", "मदन राठौड़"],
    ["gajendra singh shekhawat", "shekhawat", "गजेंद्र सिंह शेखावत"],
    ["rajkumar roat", "rajkumarroat", "राजकुमार रोत"],
    ["bjp", "भाजपा", "बीजेपी"], ["congress", "कांग्रेस"],
    ["vidhan sabha", "vidhansabha", "विधानसभा", "विधान सभा"],
    ["nagar nigam", "nagarnigam", "नगर निगम"],
    ["amit shah", "amitshah", "amit sah", "amitsah", "अमित शाह", "अमितशाह"],
    ["narendra modi", "narendramodi", "pm modi", "modi", "नरेंद्र मोदी", "नरेन्द्र मोदी", "मोदी"],
    ["rahul gandhi", "rahulgandhi", "rahul gandi", "राहुल गांधी", "राहुल गाँधी"],
    ["priyanka gandhi", "priyankagandhi", "प्रियंका गांधी"],
    ["jp nadda", "jpnadda", "nadda", "जे पी नड्डा", "जेपी नड्डा", "नड्डा"],
    ["rajnath singh", "rajnath", "राजनाथ सिंह", "राजनाथ"],
    ["yogi adityanath", "yogi", "योगी आदित्यनाथ", "योगी"],
    ["om birla", "ombirla", "ओम बिरला", "ओम बिड़ला"],
    ["ravindra singh bhati", "ravindra bhati", "bhati", "रविंद्र सिंह भाटी", "रविन्द्र भाटी"],
    ["rajyavardhan rathore", "rajyavardhan", "राज्यवर्धन राठौड़", "राज्यवर्धन"],
    ["arjun ram meghwal", "arjun meghwal", "meghwal", "अर्जुन राम मेघवाल", "अर्जुन मेघवाल"],
    ["cp joshi", "c p joshi", "सीपी जोशी", "सी पी जोशी"],
    ["harish choudhary", "हरीश चौधरी"],
    ["shanti dhariwal", "शांति धारीवाल"],
    ["rajendra rathore", "राजेंद्र राठौड़"],
    ["heeralal nagar", "हीरालाल नागर"],
    ["jawahar singh bedham", "bedham", "जवाहर सिंह बेढम", "बेढम"],
    ["vasudev devnani", "devnani", "वासुदेव देवनानी", "देवनानी"],
    ["nitin gadkari", "gadkari", "नितिन गडकरी", "गडकरी"],
    ["mallikarjun kharge", "kharge", "खड़गे", "मल्लिकार्जुन खड़गे"],
    ["arvind kejriwal", "kejriwal", "केजरीवाल"],
    ["khatu shyam", "khatushyam", "खाटूश्याम", "खाटू श्याम"],
    ["ercp", "ईआरसीपी"], ["rpsc", "आरपीएससी"], ["reet", "रीट"],
    ["budget", "बजट"], ["police", "पुलिस"], ["kisan", "farmer", "किसान"],
    ["bijli", "electricity", "बिजली"], ["pani", "water", "पानी", "पेयजल"],
    ["sadak", "road", "सड़क"], ["sarkar", "govt", "government", "सरकार"],
    ["dausa", "दौसा"], ["jhunjhunu", "झुंझुनू", "झुंझुनूं"], ["bhilwara", "भीलवाड़ा"],
    ["pali", "पाली"], ["churu", "चूरू"], ["tonk", "टोंक"], ["bundi", "बूंदी"],
    ["baran", "बारां"], ["jhalawar", "झालावाड़"], ["dholpur", "धौलपुर"],
    ["karauli", "करौली"], ["sawai madhopur", "सवाई माधोपुर"], ["deeg", "डीग"],
    ["ganganagar", "गंगानगर", "श्रीगंगानगर"], ["hanumangarh", "हनुमानगढ़"],
    ["jaisalmer", "जैसलमेर"], ["jalore", "जालोर", "जालौर"], ["sirohi", "सिरोही"],
    ["balotra", "बालोतरा"], ["phalodi", "फलोदी"], ["beawar", "ब्यावर"],
    ["chittorgarh", "चित्तौड़गढ़"], ["banswara", "बांसवाड़ा"], ["dungarpur", "डूंगरपुर"],
    ["rajsamand", "राजसमंद"], ["pratapgarh", "प्रतापगढ़"], ["salumbar", "सलूंबर"],
    ["minister", "mantri", "मंत्री"], ["chief minister", "cm", "मुख्यमंत्री", "सीएम"],
    ["mla", "vidhayak", "विधायक"], ["mp", "sansad", "सांसद"],
    ["cabinet", "मंत्रिमंडल", "कैबिनेट"], ["governor", "rajyapal", "राज्यपाल"],
    ["opposition", "vipaksh", "विपक्ष"], ["leader", "neta", "नेता"],
    ["election", "chunav", "चुनाव"], ["vote", "voting", "वोट", "मतदान"],
    ["rally", "रैली", "जनसभा"], ["meeting", "baithak", "बैठक"],
    ["scheme", "yojana", "योजना"], ["laado", "लाडो", "लाडो प्रोत्साहन"],
    ["lakhpati didi", "लखपति दीदी"], ["rising rajasthan", "राइजिंग राजस्थान"],
    ["chiranjeevi", "चिरंजीवी"], ["ayushman", "आयुष्मान"], ["pension", "पेंशन"],
    ["ration", "राशन"], ["subsidy", "सब्सिडी"], ["loan", "karz", "कर्ज"],
    ["school", "स्कूल", "विद्यालय"], ["college", "कॉलेज"], ["university", "विश्वविद्यालय"],
    ["teacher", "shikshak", "शिक्षक"], ["student", "chhatra", "छात्र", "विद्यार्थी"],
    ["exam", "pariksha", "परीक्षा"], ["bharti", "recruitment", "vacancy", "भर्ती"],
    ["job", "jobs", "naukri", "rozgar", "नौकरी", "रोजगार"], ["result", "रिजल्ट", "परिणाम"],
    ["hospital", "aspatal", "अस्पताल"], ["doctor", "डॉक्टर"], ["health", "स्वास्थ्य"],
    ["corruption", "bhrashtachar", "भ्रष्टाचार"], ["scam", "ghotala", "घोटाला"],
    ["bribe", "rishwat", "रिश्वत"], ["acb", "एसीबी"], ["ed", "ईडी"], ["sog", "एसओजी"],
    ["protest", "virodh", "dharna", "प्रदर्शन", "धरना", "विरोध"], ["strike", "hadtal", "हड़ताल"],
    ["crime", "apradh", "अपराध"], ["murder", "hatya", "हत्या"], ["theft", "chori", "चोरी"],
    ["arrest", "giraftar", "गिरफ्तार", "गिरफ्तारी"], ["accident", "hadsa", "हादसा"],
    ["collector", "कलेक्टर"], ["sarpanch", "सरपंच"], ["panchayat", "पंचायत"],
    ["transfer", "tabadla", "तबादला", "तबादले"], ["suspension", "suspend", "निलंबित"],
    ["court", "adalat", "कोर्ट", "अदालत"], ["high court", "हाईकोर्ट"], ["supreme court", "सुप्रीम कोर्ट"],
    ["rain", "barish", "बारिश"], ["flood", "baadh", "बाढ़"], ["weather", "mausam", "मौसम"],
    ["heat", "garmi", "गर्मी"], ["cold", "sardi", "सर्दी"],
    ["train", "railway", "ट्रेन", "रेलवे"], ["bus", "बस"], ["metro", "मेट्रो"],
    ["airport", "एयरपोर्ट"], ["highway", "हाईवे"], ["bridge", "pul", "पुल"],
    ["dam", "bandh", "बांध"], ["canal", "nahar", "नहर"], ["river", "nadi", "नदी"],
    ["solar", "सोलर"], ["power cut", "बिजली कटौती"], ["water crisis", "पानी संकट"],
    ["crop", "fasal", "फसल"], ["mandi", "मंडी"], ["msp", "एमएसपी"], ["agriculture", "कृषि"],
    ["youth", "yuva", "युवा"], ["women", "mahila", "महिला"], ["temple", "mandir", "मंदिर"],
    ["petrol", "पेट्रोल"], ["diesel", "डीजल"], ["gas", "cylinder", "गैस", "सिलेंडर"],
    ["inflation", "mehangai", "महंगाई"], ["unemployment", "berozgari", "बेरोजगारी"],
    ["salary", "vetan", "वेतन"], ["bonus", "बोनस"], ["development", "vikas", "विकास"],
    ["land", "zameen", "जमीन"], ["encroachment", "atikraman", "अतिक्रमण"], ["bulldozer", "बुलडोजर"],
    ["mining", "khanan", "खनन"], ["mafia", "माफिया"], ["cyber", "साइबर"], ["fraud", "thagi", "ठगी"],
    ["inauguration", "udghatan", "उद्घाटन", "लोकार्पण", "शिलान्यास"],
    ["tourism", "paryatan", "पर्यटन"], ["industry", "udyog", "उद्योग"], ["investment", "nivesh", "निवेश"],
]

import difflib as _difflib

_ALIAS_LOOKUP: Dict[str, List[str]] = {}
for _grp in KEYWORD_ALIAS_GROUPS:
    for _item in _grp:
        _ALIAS_LOOKUP[compact_text(_item)] = _grp


def _phonetic_key(s: str) -> str:
    """Normalizes common Indian-English spelling variants & typos (Amit sah -> amtsah == Amit shah -> amtsah)."""
    x = compact_text(s)
    if not x or DEVANAGARI.search(x):
        return x
    x = re.sub(r"ph", "f", x)
    x = re.sub(r"sh|ch|kh|gh|bh|dh|th|jh", lambda m: m.group(0)[0], x)
    x = x.replace("z", "j").replace("w", "v").replace("q", "k").replace("c", "k")
    x = re.sub(r"ee|ii|y", "i", x)
    x = re.sub(r"oo|uu", "u", x)
    x = re.sub(r"aa", "a", x)
    x = re.sub(r"(.)\1+", r"\1", x)
    # Drop trailing 'h' and interior weak vowels for fuzzy Indian name matching
    if len(x) > 4:
        x = x[0] + re.sub(r"[aeiouh]", "", x[1:])
    return x


_PHONETIC_ALIAS_MAP: Dict[str, List[str]] = {}
_CANON_EN_TERMS: List[str] = []
for _grp in KEYWORD_ALIAS_GROUPS:
    for _item in _grp:
        if not DEVANAGARI.search(_item):
            _CANON_EN_TERMS.append(_item)
            _pk = _phonetic_key(_item)
            if len(_pk) >= 3 and _pk not in _PHONETIC_ALIAS_MAP:
                _PHONETIC_ALIAS_MAP[_pk] = _grp


def _roman_word_to_hindi(word: str) -> str:
    """Lightweight phonetic Roman->Devanagari fallback for unlisted Indian names/places."""
    w = re.sub(r"[^a-z]", "", (word or "").lower())
    if len(w) < 3 or len(w) > 22:
        return ""
    cons = {
        "kh": "ख", "gh": "घ", "ch": "च", "jh": "झ", "th": "थ", "dh": "ध",
        "ph": "फ", "bh": "भ", "sh": "श", "ng": "ंग", "gy": "ज्ञ", "tr": "त्र",
        "k": "क", "g": "ग", "c": "क", "j": "ज", "t": "ट", "d": "द", "n": "न",
        "p": "प", "f": "फ", "b": "ब", "m": "म", "y": "य", "r": "र", "l": "ल",
        "v": "व", "w": "व", "s": "स", "h": "ह", "z": "ज", "q": "क", "x": "क्स",
    }
    matra = {"aa": "ा", "ee": "ी", "oo": "ू", "ai": "ै", "au": "ौ", "a": "", "i": "ि", "u": "ु", "e": "े", "o": "ो"}
    init_v = {"aa": "आ", "ee": "ई", "oo": "ऊ", "ai": "ऐ", "au": "औ", "a": "अ", "i": "इ", "u": "उ", "e": "ए", "o": "ओ"}
    out = []
    i, n = 0, len(w)
    while i < n:
        if i == 0:
            v2 = w[i:i+2]
            if v2 in init_v:
                out.append(init_v[v2]); i += 2; continue
            if w[i] in init_v:
                out.append(init_v[w[i]]); i += 1; continue
        c_hit = None
        if i + 2 <= n and w[i:i+2] in cons:
            c_hit = cons[w[i:i+2]]; i += 2
        elif w[i] in cons:
            c_hit = cons[w[i]]; i += 1
        if c_hit:
            out.append(c_hit)
            if i + 2 <= n and w[i:i+2] in matra:
                out.append(matra[w[i:i+2]]); i += 2
            elif i < n and w[i] in matra:
                out.append(matra[w[i]]); i += 1
            elif i < n and w[i] in cons and (i + 1 < n):
                out.append("्")
        else:
            if i + 2 <= n and w[i:i+2] in matra:
                out.append(matra[w[i:i+2]]); i += 2
            elif w[i] in matra:
                out.append(matra[w[i]]); i += 1
            else:
                i += 1
    res = "".join(out)
    return res if len(res) >= 2 else ""


def autocorrect_query_smart(raw_q: str) -> Dict[str, Any]:
    """Auto-corrects spelling/typos (e.g., 'Amit sah' -> 'Amit Shah') & returns both EN and HI variants."""
    q = re.sub(r"\s+", " ", (raw_q or "").strip()).strip('"')
    if not q:
        return {"original": "", "corrected": "", "was_corrected": False, "en_terms": [], "hi_terms": [], "all_terms": []}
    comp = compact_text(q)
    grp = _ALIAS_LOOKUP.get(comp)
    was_corr = False
    corrected = q

    if not grp and not DEVANAGARI.search(q):
        pk = _phonetic_key(q)
        if pk in _PHONETIC_ALIAS_MAP:
            grp = _PHONETIC_ALIAS_MAP[pk]
            corrected = grp[0].title()
            was_corr = (corrected.lower() != q.lower())
        else:
            close = _difflib.get_close_matches(q.lower(), _CANON_EN_TERMS, n=1, cutoff=0.76)
            if close:
                grp = _ALIAS_LOOKUP.get(compact_text(close[0]))
                corrected = (grp[0] if grp else close[0]).title()
                was_corr = (corrected.lower() != q.lower())

    en_terms: List[str] = []
    hi_terms: List[str] = []
    seen: Set[str] = set()

    def _push(v: str):
        v = re.sub(r"\s+", " ", (v or "").strip())
        if not v or v.lower() in seen:
            return
        seen.add(v.lower())
        if DEVANAGARI.search(v):
            hi_terms.append(v)
        else:
            en_terms.append(v)

    if grp:
        for g in grp:
            _push(g)
        _push(q)
    else:
        # Word-by-word spell correction & bilingual expansion for multi-word queries!
        words = q.split()
        fixed_words: List[str] = []
        hi_words: List[str] = []
        for w in words:
            wc = compact_text(w)
            wgrp = _ALIAS_LOOKUP.get(wc)
            if not wgrp and not DEVANAGARI.search(w) and len(w) >= 3:
                wpk = _phonetic_key(w)
                if wpk in _PHONETIC_ALIAS_MAP:
                    wgrp = _PHONETIC_ALIAS_MAP[wpk]
                else:
                    wclose = _difflib.get_close_matches(w.lower(), [t for t in _CANON_EN_TERMS if " " not in t], n=1, cutoff=0.80)
                    if wclose:
                        wgrp = _ALIAS_LOOKUP.get(compact_text(wclose[0]))
            if wgrp:
                en_w = next((x for x in wgrp if not DEVANAGARI.search(x)), w)
                hi_w = next((x for x in wgrp if DEVANAGARI.search(x)), "")
                fixed_words.append(en_w)
                if en_w.lower() != w.lower():
                    was_corr = True
                if hi_w:
                    hi_words.append(hi_w)
            else:
                fixed_words.append(w)
                if not DEVANAGARI.search(w):
                    tr = _roman_word_to_hindi(w)
                    if tr:
                        hi_words.append(tr)
                else:
                    hi_words.append(w)
        joined_en = " ".join(fixed_words)
        if was_corr:
            corrected = joined_en.title() if not DEVANAGARI.search(joined_en) else joined_en
        _push(corrected)
        _push(q)
        if hi_words and len(hi_words) == len(words):
            _push(" ".join(hi_words))
        for hw in hi_words:
            if len(hw) >= 2:
                _push(hw)

    return {
        "original": q,
        "corrected": corrected,
        "was_corrected": was_corr,
        "en_terms": en_terms[:6],
        "hi_terms": hi_terms[:6],
        "all_terms": (en_terms[:4] + hi_terms[:4])[:8],
    }

_COMMON_SUFFIXES = [
    "rajasthan", "pramukh", "minister", "congress", "kumari", "sharma", "sarkar", "police",
    "mantri", "vidhan", "sabha", "nigam", "nagar", "bazar", "kumar", "singh", "party",
    "board", "exam", "govt", "leak", "news", "bjp", "cmo", "lal",
    "प्रमुख", "सरकार", "पुलिस", "मंत्री", "कुमारी", "कुमार", "शर्मा", "सिंह", "विधानसभा", "निगम", "नगर", "लीक", "लाल",
]

# Broad high-noise geographic keywords separated so they NEVER drown out focused queries like "Bhajan Lal"
BROAD_GEO_COMPACT = {"rajasthan", "राजस्थान", "jaipur", "जयपुर", "india", "भारत"}


def expand_keyword_variants(term: str, include_bilingual: bool = True, max_variants: int = 4) -> List[str]:
    raw = re.sub(r"\s+", " ", (term or "").strip()).strip('"')
    if not raw:
        return []
    out: List[str] = []
    seen: Set[str] = set()

    def _add(v: str):
        v = re.sub(r"\s+", " ", (v or "").strip())
        if not v or len(v) > 45:
            return
        k = v.lower()
        if k not in seen:
            seen.add(k)
            out.append(v)

    _add(raw)
    ac_info = autocorrect_query_smart(raw)
    if ac_info.get("was_corrected") and ac_info.get("corrected"):
        _add(ac_info["corrected"])
    grp = _ALIAS_LOOKUP.get(compact_text(ac_info.get("corrected") or raw))
    if grp:
        has_dev = bool(DEVANAGARI.search(raw))
        same_script = [g for g in grp if bool(DEVANAGARI.search(g)) == has_dev]
        other_script = [g for g in grp if bool(DEVANAGARI.search(g)) != has_dev]
        if include_bilingual and other_script:
            # Interleave opposite-script (Hindi<->English) FIRST so max_variants=2/3 ALWAYS includes both scripts!
            _add(other_script[0])
            for i_g in range(max(len(same_script), len(other_script))):
                if i_g < len(same_script):
                    _add(same_script[i_g])
                if i_g + 1 < len(other_script):
                    _add(other_script[i_g + 1])
        else:
            for g in same_script:
                _add(g)
        return out[:max_variants]

    if " " in raw:
        joined = raw.replace(" ", "")
        if len(joined) >= 4:
            _add(joined)
        low = raw.lower()
        if "zila" in low:
            _add(re.sub(r"zila", "jila", low))
        elif "jila" in low:
            _add(re.sub(r"jila", "zila", low))
    else:
        camel = re.sub(r"(?<=[a-z])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", " ", raw)
        if camel != raw and " " in camel:
            _add(camel)
        low = raw.lower()
        for suf in _COMMON_SUFFIXES:
            if low.endswith(suf) and len(low) >= len(suf) + 3:
                prefix = low[:-len(suf)]
                if len(prefix) >= 3:
                    _add(f"{prefix} {suf}")
                    break
    if include_bilingual:
        for _ht in (ac_info.get("hi_terms") or [])[:2]:
            _add(_ht)
    return out[:max_variants]


def matches_any_keyword(text: str, kw_list: List[str]) -> bool:
    if not kw_list:
        return True
    low = (text or "").lower()
    comp = compact_text(low)
    for kw in kw_list:
        for v in expand_keyword_variants(kw, include_bilingual=True, max_variants=8):
            vl = v.lower()
            if vl in low:
                return True
            vc = compact_text(vl)
            if len(vc) >= 3 and vc in comp:
                return True
        # Phonetic typo check for multi-word English queries (e.g., "amit sah" vs "amit shah")
        if not DEVANAGARI.search(kw or "") and len(kw or "") >= 5:
            pk = _phonetic_key(kw)
            if len(pk) >= 4 and pk in _phonetic_key(low):
                return True
    return False


# ============================================================================
# RAJASTHAN PROMINENT LEADERS & CMO REGISTRY
# ============================================================================
LEADERS_CONFIG = [
    {"id": "cmo", "name": "CMO Rajasthan", "role": "CMO / Govt", "party": "GOVT", "handle": "@RajCMO",
     "terms": ["rajcmo", "raj cmo", "cmo rajasthan", "cmo", "राजस्थान सरकार", "मुख्यमंत्री कार्यालय", "rajasthan govt", "rajasthangovt", "bhajanlal govt", "भजनलाल सरकार"]},
    {"id": "bhajanlal", "name": "Bhajanlal Sharma", "role": "Chief Minister", "party": "BJP", "handle": "@BhajanlalBjp",
     "terms": ["bhajanlal", "bhajan lal", "भजनलाल", "भजन लाल", "cm bhajanlal", "सीएम भजनलाल", "मुख्यमंत्री भजनलाल", "bhajanlalbjp", "bhajanlalsharma"]},
    {"id": "gehlot", "name": "Ashok Gehlot", "role": "Former CM", "party": "INC", "handle": "@ashokgehlot51",
     "terms": ["ashok gehlot", "ashokgehlot", "gehlot", "अशोक गहलोत", "गहलोत", "ashokgehlot51"]},
    {"id": "pilot", "name": "Sachin Pilot", "role": "Senior INC Leader", "party": "INC", "handle": "@SachinPilot",
     "terms": ["sachin pilot", "sachinpilot", "सचिन पायलट", "पायलट"]},
    {"id": "dotasra", "name": "Govind Singh Dotasra", "role": "PCC Chief", "party": "INC", "handle": "@GovindDotasra",
     "terms": ["dotasra", "govind singh dotasra", "govinddotasra", "डोटासरा", "गोविंद सिंह डोटासरा"]},
    {"id": "diya", "name": "Diya Kumari", "role": "Deputy CM", "party": "BJP", "handle": "@KumariDiya",
     "terms": ["diya kumari", "diyakumari", "दिया कुमारी", "दीया कुमारी", "kumaridiya"]},
    {"id": "bairwa", "name": "Prem Chand Bairwa", "role": "Deputy CM", "party": "BJP", "handle": "@DrPremBairwa",
     "terms": ["prem chand bairwa", "premchand bairwa", "premchandbairwa", "bairwa", "प्रेमचंद बैरवा", "प्रेम चंद बैरवा", "drprembairwa"]},
    {"id": "vasundhara", "name": "Vasundhara Raje", "role": "Former CM", "party": "BJP", "handle": "@VasundharaBJP",
     "terms": ["vasundhara raje", "vasundhararaje", "vasundhara", "वसुंधरा राजे", "वसुंधरा", "vasundharabjp"]},
    {"id": "kirodi", "name": "Kirodi Lal Meena", "role": "Cabinet Minister", "party": "BJP", "handle": "@DrKirodilalBJP",
     "terms": ["kirodi lal", "kirodilal", "kirodi", "किरोड़ी लाल", "किरोड़ीलाल", "किरोड़ी", "drkirodilalbjp"]},
    {"id": "jully", "name": "Tikaram Jully", "role": "Leader of Opposition", "party": "INC", "handle": "@TikaRamJullyINC",
     "terms": ["tikaram jully", "tikaramjully", "tika ram jully", "टीकाराम जूली", "जूली", "tikaramjullyinc"]},
    {"id": "beniwal", "name": "Hanuman Beniwal", "role": "RLP Chief / MP", "party": "RLP", "handle": "@hanumanbeniwal",
     "terms": ["hanuman beniwal", "hanumanbeniwal", "beniwal", "हनुमान बेनीवाल", "बेनीवाल"]},
    {"id": "dilawar", "name": "Madan Dilawar", "role": "Education Minister", "party": "BJP", "handle": "@madandilawar",
     "terms": ["madan dilawar", "madandilawar", "dilawar", "मदन दिलावर", "दिलावर"]},
    {"id": "rathore", "name": "Madan Rathore", "role": "BJP State President", "party": "BJP", "handle": "@madanrrathore",
     "terms": ["madan rathore", "madanrathore", "मदन राठौड़", "madanrrathore"]},
    {"id": "shekhawat", "name": "Gajendra Singh Shekhawat", "role": "Union Minister", "party": "BJP", "handle": "@gssjodhpur",
     "terms": ["gajendra singh shekhawat", "shekhawat", "गजेंद्र सिंह शेखावत", "gssjodhpur"]},
    {"id": "roat", "name": "Rajkumar Roat", "role": "BAP Leader / MP", "party": "BAP", "handle": "@roat_mla",
     "terms": ["rajkumar roat", "rajkumarroat", "राजकुमार रोत", "roat_mla"]},
]
LEADER_X_QUERY_TERMS = [
    "RajCMO", "Bhajanlal", '"Bhajan Lal"', "भजनलाल", '"Ashok Gehlot"',
    '"Sachin Pilot"', "Dotasra", '"Diya Kumari"', '"Vasundhara Raje"', '"Kirodi Lal"', '"Tikaram Jully"', '"Hanuman Beniwal"',
]

# ============================================================================
# BJP / RAJASTHAN GOVT PERSPECTIVE SENTIMENT ENGINE
# ============================================================================
GOV_BJP_TERMS = [
    "bhajanlal", "bhajan lal", "bhajanlalbjp", "cmo", "rajcmo", "cm", "chief minister",
    "govt", "government", "bjp", "bjp4rajasthan", "bjp4india", "modi", "narendra modi",
    "pm modi", "minister", "diya kumari", "diyakumari", "kumaridiya", "bairwa", "prem chand bairwa",
    "vasundhara", "kirodi", "kirodilal", "dilawar", "madan rathore", "shekhawat",
    "double engine", "state govt", "rajasthan govt", "rajasthangovt", "raj govt", "cabinet", "administration",
    "police", "jda", "rpsc", "rssb", "phed", "pwd", "discom", "collector", "sarkar",
    "भजनलाल", "भजन लाल", "मुख्यमंत्री", "सीएम", "सरकार", "राजस्थान सरकार", "भाजपा", "बीजेपी",
    "मोदी", "प्रधानमंत्री", "मंत्री", "मंत्रिमंडल", "प्रशासन", "दिया कुमारी", "दीया कुमारी",
    "बैरवा", "वसुंधरा", "किरोड़ी", "दिलावर", "मदन राठौड़", "शेखावत", "डबल इंजन", "शासन", "सुशासन",
    "पुलिस", "कलेक्टर", "विभाग", "बजट", "योजना",
]
OPP_TERMS = [
    "congress", "inc", "incrajasthan", "incindia", "rahul gandhi", "priyanka gandhi", "kharge",
    "gehlot", "ashok gehlot", "ashokgehlot", "ashokgehlot51", "dotasra", "govinddotasra", "sachin pilot",
    "sachinpilot", "tikaram jully", "tikaramjully", "tikaramjullyinc", "opposition", "beniwal",
    "hanumanbeniwal", "rlp", "bap", "rajkumar roat", "roat_mla", "nsui", "iyc", "youth congress",
    "कांग्रेस", "गहलोत", "अशोक गहलोत", "डोटासरा", "गोविंद सिंह डोटासरा", "सचिन पायलट", "पायलट",
    "टीकाराम जूली", "जूली", "विपक्ष", "नेता प्रतिपक्ष", "बेनीवाल", "हनुमान बेनीवाल", "रालोपा",
    "राहुल गांधी", "प्रियंका गांधी", "खड़गे", "राजकुमार रोत", "बीएपी", "एनएसयूआई", "यूथ कांग्रेस",
]
OPP_HANDLE_HINTS = [
    "inc", "congress", "gehlot", "pilot", "dotasra", "tikaramjully", "beniwal", "rlp", "roat",
    "nsui", "iyc", "youthcongress", "sewadal", "mahilacongress", "rahulgandhi", "priyankagandhi",
]
BJP_GOV_HANDLE_HINTS = [
    "bjp", "rajcmo", "bhajanlal", "dipr", "kumaridiya", "prembairwa", "kirodilal",
    "madandilawar", "madanrrathore", "vasundhara", "gssjodhpur", "bjym", "narendramodi",
]
STRONG_NEG = [
    "scam", "paper leak", "paperleak", "leak", "protest", "dharna", "ghotala", "bhrashtachar", "lathicharge",
    "corruption", "bribe", "allegation", "fraud", "boycott", "resign", "negligence", "mismanagement",
    "outrage", "shortage", "power cut", "water crisis", "crisis", "unemployment", "inflation",
    "failure", "failed", "jumla", "barbad", "nikamma", "shameful", "disgrace", "collapse",
    "irregularities", "chaos", "furious", "condemn", "incompetent", "worst", "jungle raj", "blackout", "strike",
    "पेपर लीक", "लीक", "धरना", "विरोध", "घोटाला", "भ्रष्टाचार", "लाठीचार्ज", "हंगामा", "नाराज", "नाराजगी",
    "मुर्दाबाद", "प्रदर्शन", "आक्रोश", "गुस्सा", "हड़ताल", "चक्का जाम", "किल्लत", "संकट", "कटौती", "बिजली कटौती",
    "पानी संकट", "लापरवाही", "धांधली", "फर्जीवाड़ा", "ठगी", "रिश्वत", "बेरोजगारी", "महंगाई", "इस्तीफा", "घेराव",
    "शर्मनाक", "बदहाल", "खस्ताहाल", "नाकाम", "नाकामी", "विफल", "विफलता", "निंदा", "आरोप", "जंगलराज",
    "अन्याय", "बर्बाद", "निकम्मा", "खोखले दावे", "फेल", "बहिष्कार", "लचर व्यवस्था", "जुमला", "धोखा", "छलावा",
    "खराब", "बर्बादी", "ठप", "ध्वस्त", "गुंडाराज", "तानाशाही",
]
MOD_NEG = [
    "delay", "delayed", "pending", "complaint", "problem", "trouble", "unsafe", "dispute", "controversy",
    "clash", "violence", "crime", "murder", "rape", "robbery", "traffic jam", "encroachment", "potholes",
    "देरी", "शिकायत", "समस्या", "परेशानी", "विवाद", "बवाल", "झड़प", "अपराध", "हत्या", "लूट", "चोरी",
    "गड्ढे", "जाम", "अतिक्रमण", "गंदगी", "असुविधा", "खराब हालत", "चिंता", "सवाल उठे", "नाराज़", "कमी",
]
INCIDENT_NEU = ["accident", "fire", "road accident", "died", "injured", "हादसा", "सड़क हादसा", "आग", "घायल", "मौत"]
STRONG_POS = [
    "inaugurate", "inaugurated", "launch", "launched", "approved", "approval", "historic", "milestone",
    "record", "award", "awarded", "praise", "praised", "kudos", "congratulations", "saugat", "tohfa", "vikas",
    "relief", "bonus", "subsidy", "grant", "welfare", "free", "investment", "mou", "jobs", "recruitment",
    "vacancy", "boost", "reforms", "thank you", "grateful", "proud", "excellent", "great work", "commendable",
    "successful", "success", "achievement", "progress", "empowerment",
    "उद्घाटन", "लोकार्पण", "शिलान्यास", "सौगात", "तोहफा", "बड़ी सौगात", "विकास", "बधाई", "सफल", "सफलता",
    "बड़ी सफलता", "राहत", "बड़ी राहत", "मंजूरी", "निवेश", "रोजगार", "भर्ती", "नौकरी", "पुरस्कार", "सम्मान",
    "तारीफ", "सराहना", "सराहनीय", "ऐतिहासिक", "रिकॉर्ड", "लाभ", "फायदा", "मुफ्त", "सब्सिडी", "मुआवजा",
    "खुशखबरी", "प्रगति", "कल्याण", "समझौता", "एमओयू", "उपलब्धि", "सहायता", "स्वागत", "धन्यवाद", "आभार",
    "जिंदाबाद", "शानदार", "उत्कृष्ट", "सुशासन", "जनहित", "बढ़ोतरी", "मजबूत", "जनसेवा", "बेहतरीन",
]
MOD_POS = [
    "scheme", "yojana", "budget", "initiative", "support", "upgrade", "digital", "clean", "green",
    "highway", "metro", "hospital", "school", "compensation", "distribution", "benefit", "growth",
    "योजना", "बजट", "पहल", "समर्थन", "डिजिटल", "स्वच्छ", "हाईवे", "मेट्रो", "वितरण", "लाभार्थी", "सुधार",
]
ACTION_POSITIVE_PHRASES = [
    r"(?:भ्रष्टाचार|घोटाल[ेा]|पेपर\s*लीक|नकल|माफिया|अपराध|अपराधियों|अतिक्रमण|लापरवाही|रिश्वत|मिलावट|गैंगस्टर|दोषियों).{0,35}(?:कार्रवाई|सख्त|गिरफ्तार|गिरफ्तारी|पकड़|पकड़ा|ध्वस्त|रोक|लगाम|बर्खास्त|सस्पेंड|निलंबित|ट्रैप|एक्शन|मुक्ति|खत्म|बुलडोजर|कसा\s*शिकंजा)",
    r"(?:सख्त\s*कार्रवाई|बड़ी\s*कार्रवाई|त्वरित\s*कार्रवाई|जीरो\s*टॉलरेंस|zero\s*tolerance|strict\s*action|crackdown|busted|arrested\s*(?:accused|gangster|mafia|culprit|corrupt)|action\s*against\s*(?:corruption|mafia|leak|crime|negligence)|acb\s*trap)",
    r"(?:समस्या|संकट|किल्लत).{0,25}(?:समाधान|निस्तारण|दूर\s*किया|हल|राहत)",
    r"(?:लापरवाही|भ्रष्टाचार).{0,20}(?:बर्दाश्त\s*नहीं|नहीं\s*चलेगी)",
]
SARCASM_NEG_PHRASES = [
    r"(?:कहां|कहाँ)\s*(?:है|गया|गई)\s*(?:विकास|सुशासन|राहत|रोजगार|भर्ती|सरकार|प्रशासन)",
    r"(?:क्या\s*यही\s*है|यही\s*है\s*क्या)\s*(?:सुशासन|विकास|रामराज्य|डबल\s*इंजन|सरकार)",
    r"(?:कब\s*मिलेगी|कब\s*आएगी|कब\s*जागेगी)\s*(?:राहत|भर्ती|नौकरी|सरकार|नींद)",
    r"(?:डबल\s*इंजन).{0,25}(?:फेल|नाकाम|धुआं|ठप|खोखला|बदहाल)",
    r"(?:सिर्फ\s*कागजों|कागजों\s*में|हवा\s*हवाई|खोखले\s*दावे|जवाब\s*दो|शर्म\s*करो|इस्तीफा\s*दो|हाय\s*हाय)",
    r"(?:where\s*is\s*(?:development|governance|relief|jobs)|failed\s*(?:govt|government|cm)|wake\s*up\s*(?:govt|cm|rajcmo)|total\s*failure|hollow\s*promises)",
]
ROUTINE_NEU_PHRASES = [
    r"(?:समीक्षा\s*बैठक|बैठक\s*लेंगे|बैठक\s*की\s*अध्यक्षता|दौरे\s*पर\s*रहेंगे|तबादला\s*सूची|तबादले|मौसम\s*विभाग|तापमान|कार्यक्रम\s*प्रस्तावित|शेड्यूल|आज\s*दोपहर|आज\s*शाम|जन्मदिन\s*की\s*हार्दिक|शुभकामनाएं|जयंती\s*पर\s*नमन|श्रद्धांजलि)",
    r"(?:review\s*meeting|to\s*chair\s*meeting|will\s*visit|transfer\s*list|weather\s*update|scheduled\s*to|happy\s*birthday|tribute\s*to|condolences)",
]
ATTACK = [
    "slams", "targets", "hits out", "questions", "blasts", "accuses", "corners", "criticizes", "attacks",
    "निशाना", "तंज", "आड़े हाथ", "कटघरे में", "हमला बोला", "सवाल उठाए", "घेरा", "बरसे", "पलटवार", "कटाक्ष", "भड़के", "कोसा",
]
DISTRICTS = {
    "Jaipur": ["jaipur", "जयपुर", "jda"],
    "Alwar": ["alwar", "अलवर"],
    "Dausa": ["dausa", "दौसा"],
    "Sikar": ["sikar", "सीकर"],
    "Jhunjhunu": ["jhunjhunu", "झुंझुनू", "झुंझुनूं"],
    "Kotputli-Behror": ["kotputli", "behror", "कोटपूतली", "बहरोड़"],
    "Khairthal-Tijara": ["khairthal", "tijara", "bhiwadi", "खैरथल", "तिजारा", "भिवाड़ी"],
    "Jodhpur": ["jodhpur", "जोधपुर"],
    "Barmer": ["barmer", "बाड़मेर"],
    "Jaisalmer": ["jaisalmer", "जैसलमेर"],
    "Jalore": ["jalore", "jalor", "जालोर", "जालौर"],
    "Pali": ["pali", "पाली"],
    "Sirohi": ["sirohi", "mount abu", "सिरोही", "माउंट आबू"],
    "Balotra": ["balotra", "बालोतरा"],
    "Phalodi": ["phalodi", "फलोदी"],
    "Udaipur": ["udaipur", "उदयपुर"],
    "Chittorgarh": ["chittorgarh", "चित्तौड़गढ़"],
    "Banswara": ["banswara", "बांसवाड़ा"],
    "Dungarpur": ["dungarpur", "डूंगरपुर"],
    "Rajsamand": ["rajsamand", "राजसमंद"],
    "Pratapgarh": ["pratapgarh", "प्रतापगढ़"],
    "Salumbar": ["salumbar", "सलूंबर"],
    "Kota": ["kota", "कोटा"],
    "Bundi": ["bundi", "बूंदी"],
    "Baran": ["baran", "बारां"],
    "Jhalawar": ["jhalawar", "झालावाड़"],
    "Ajmer": ["ajmer", "अजमेर", "kekri", "केकड़ी"],
    "Bhilwara": ["bhilwara", "भीलवाड़ा"],
    "Nagaur": ["nagaur", "नागौर"],
    "Tonk": ["tonk", "टोंक"],
    "Beawar": ["beawar", "ब्यावर"],
    "Didwana-Kuchaman": ["didwana", "kuchaman", "डीडवाना", "कुचामन"],
    "Bikaner": ["bikaner", "बीकानेर"],
    "Churu": ["churu", "चूरू"],
    "Ganganagar": ["ganganagar", "sri ganganagar", "गंगानगर", "श्रीगंगानगर", "anupgarh", "अनूपगढ़"],
    "Hanumangarh": ["hanumangarh", "हनुमानगढ़"],
    "Bharatpur": ["bharatpur", "भरतपुर"],
    "Dholpur": ["dholpur", "धौलपुर"],
    "Karauli": ["karauli", "करौली"],
    "Sawai Madhopur": ["sawai madhopur", "सवाई माधोपुर", "gangapur", "गंगापुर सिटी"],
    "Deeg": ["deeg", "डीग"],
}

RAJASTHAN_DIVISIONS: Dict[str, List[str]] = {
    "Jaipur": ["Jaipur", "Alwar", "Dausa", "Sikar", "Jhunjhunu", "Kotputli-Behror", "Khairthal-Tijara"],
    "Jodhpur": ["Jodhpur", "Barmer", "Jaisalmer", "Jalore", "Pali", "Sirohi", "Balotra", "Phalodi"],
    "Udaipur": ["Udaipur", "Chittorgarh", "Banswara", "Dungarpur", "Rajsamand", "Pratapgarh", "Salumbar"],
    "Kota": ["Kota", "Bundi", "Baran", "Jhalawar"],
    "Ajmer": ["Ajmer", "Bhilwara", "Nagaur", "Tonk", "Beawar", "Didwana-Kuchaman"],
    "Bikaner": ["Bikaner", "Churu", "Ganganagar", "Hanumangarh"],
    "Bharatpur": ["Bharatpur", "Dholpur", "Karauli", "Sawai Madhopur", "Deeg"],
}
DIVISION_REGION_HINTS: Dict[str, List[str]] = {
    "Jaipur": ["jaipur division", "जयपुर संभाग", "shekhawati", "शेखावाटी", "dhundhar", "ढूंढाड़"],
    "Jodhpur": ["jodhpur division", "जोधपुर संभाग", "marwar", "मारवाड़"],
    "Udaipur": ["udaipur division", "उदयपुर संभाग", "mewar", "मेवाड़", "vagad", "वागड़"],
    "Kota": ["kota division", "कोटा संभाग", "hadoti", "हाड़ौती"],
    "Ajmer": ["ajmer division", "अजमेर संभाग", "merwara", "मेरवाड़ा"],
    "Bikaner": ["bikaner division", "बीकानेर संभाग", "jangladesh", "बीकाणा"],
    "Bharatpur": ["bharatpur division", "भरतपुर संभाग", "braj", "मेवात", "चंबल संभाग"],
}
CUSTOM_DIVISIONS_DB: Dict[str, List[str]] = {}
HIDDEN_ITEM_IDS: Set[str] = set()
HIDDEN_ITEM_META: Dict[str, Dict[str, Any]] = {}
DEFAULT_DIVISION_LEADERS: Dict[str, List[Dict[str, str]]] = {
    "Jaipur": [
        {"name": "Bhajanlal Sharma", "handle": "BhajanlalBjp", "role": "Chief Minister", "party": "BJP"},
        {"name": "Diya Kumari", "handle": "KumariDiya", "role": "Deputy CM (Vidhyadhar Nagar)", "party": "BJP"},
        {"name": "Prem Chand Bairwa", "handle": "DrPremBairwa", "role": "Deputy CM (Dudu)", "party": "BJP"},
        {"name": "Col Rajyavardhan Rathore", "handle": "Ra_THORe", "role": "Cabinet Minister (Jhotwara)", "party": "BJP"},
        {"name": "Govind Singh Dotasra", "handle": "GovindDotasra", "role": "PCC Chief (Lachhmangarh/Sikar)", "party": "INC"},
        {"name": "Tikaram Jully", "handle": "TikaRamJullyINC", "role": "Leader of Opposition (Alwar)", "party": "INC"},
        {"name": "Mahant Balaknath", "handle": "MahantBalaknath", "role": "MLA Tijara (Khairthal)", "party": "BJP"},
    ],
    "Kota": [
        {"name": "Om Birla", "handle": "ombirlakota", "role": "Lok Sabha Speaker (Kota-Bundi MP)", "party": "BJP"},
        {"name": "Madan Dilawar", "handle": "madandilawar", "role": "Education Minister (Ramganj Mandi)", "party": "BJP"},
        {"name": "Heeralal Nagar", "handle": "HeeralalNagar", "role": "Energy Minister (Sangod)", "party": "BJP"},
        {"name": "Vasundhara Raje", "handle": "VasundharaBJP", "role": "Former CM (Jhalrapatan)", "party": "BJP"},
        {"name": "Shanti Dhariwal", "handle": "ShantiDhariwal", "role": "MLA Kota North", "party": "INC"},
        {"name": "Ashok Chandna", "handle": "AshokChandnaINC", "role": "MLA Hindoli (Bundi)", "party": "INC"},
        {"name": "Pramod Jain Bhaya", "handle": "PramodJainBhaya", "role": "Senior INC Leader (Baran)", "party": "INC"},
    ],
    "Jodhpur": [
        {"name": "Gajendra Singh Shekhawat", "handle": "gssjodhpur", "role": "Union Minister (Jodhpur MP)", "party": "BJP"},
        {"name": "Ashok Gehlot", "handle": "ashokgehlot51", "role": "Former CM (Sardarpura)", "party": "INC"},
        {"name": "Ravindra Singh Bhati", "handle": "RavindraBhati_", "role": "MLA Sheo (Barmer)", "party": "IND"},
        {"name": "Harish Choudhary", "handle": "Barmer_Harish", "role": "MLA Baytoo (Barmer)", "party": "INC"},
        {"name": "Madan Rathore", "handle": "madanrrathore", "role": "BJP State President (Pali)", "party": "BJP"},
    ],
    "Udaipur": [
        {"name": "Rajkumar Roat", "handle": "roat_mla", "role": "MP Banswara-Dungarpur", "party": "BAP"},
        {"name": "C.P. Joshi", "handle": "cpjoshiBJP", "role": "MP Chittorgarh", "party": "BJP"},
        {"name": "Babulal Kharadi", "handle": "BabulalKharadi", "role": "Tribal Affairs Minister (Jhadol)", "party": "BJP"},
        {"name": "Tarachand Jain", "handle": "TarachandJain", "role": "MLA Udaipur", "party": "BJP"},
    ],
    "Ajmer": [
        {"name": "Sachin Pilot", "handle": "SachinPilot", "role": "MLA Tonk / CWC Member", "party": "INC"},
        {"name": "Vasudev Devnani", "handle": "VasudevDevnani", "role": "Assembly Speaker (Ajmer North)", "party": "BJP"},
        {"name": "Hanuman Beniwal", "handle": "hanumanbeniwal", "role": "MP Nagaur / RLP Chief", "party": "RLP"},
        {"name": "Bhagirath Choudhary", "handle": "mpbhagirathbjp", "role": "Union MoS (Ajmer MP)", "party": "BJP"},
        {"name": "Suresh Rawat", "handle": "SureshRawatBJP", "role": "Water Resources Minister (Pushkar)", "party": "BJP"},
    ],
    "Bikaner": [
        {"name": "Arjun Ram Meghwal", "handle": "arjunrammeghwal", "role": "Union Law Minister (Bikaner MP)", "party": "BJP"},
        {"name": "Rajendra Rathore", "handle": "Rajendra4BJP", "role": "Senior BJP Leader (Churu)", "party": "BJP"},
        {"name": "Sumit Godara", "handle": "SumitGodaraBJP", "role": "Food & Civil Supplies Minister", "party": "BJP"},
        {"name": "Govind Ram Meghwal", "handle": "GovindRamMegh", "role": "Senior INC Leader (Bikaner)", "party": "INC"},
    ],
    "Bharatpur": [
        {"name": "Dr. Kirodi Lal Meena", "handle": "DrKirodilalBJP", "role": "Cabinet Minister (Sawai Madhopur)", "party": "BJP"},
        {"name": "Jawahar Singh Bedham", "handle": "JawaharSBedham", "role": "MoS Home (Nagar/Deeg)", "party": "BJP"},
        {"name": "Vishvendra Singh", "handle": "vishvendrabtp", "role": "Senior INC Leader (Deeg-Kumher)", "party": "INC"},
        {"name": "Bhajanlal Sharma", "handle": "BhajanlalBjp", "role": "Chief Minister (Bharatpur Native)", "party": "BJP"},
    ],
}
DIVISION_LEADERS_DB: Dict[str, List[Dict[str, str]]] = {
    k: [dict(x) for x in v] for k, v in DEFAULT_DIVISION_LEADERS.items()
}
_DISTRICT_TO_DIVISION: Dict[str, str] = {
    d: div for div, dlist in RAJASTHAN_DIVISIONS.items() for d in dlist
}

_NOISE_SPAM_RX = re.compile(
    r"(?:dream11|satta\s*king|betting|casino|teen\s*patti|rummy|loan\s*app|win\s*cash|telegram\s*join|t\.me/|promo\s*code|airdrop|crypto\s*signal|follow\s*back|f4f|retweet\s*to\s*win|giveaway|sex\s*chat|escort)",
    re.I,
)
_PURE_GREETING_RX = re.compile(
    r"^(?:happy\s+birthday|hbd|many\s+happy\s+returns|good\s+morning|gm|good\s+night|gn|jay\s+shri\s+ram|jai\s+shri\s+ram|har\s+har\s+mahadev|radhe\s+radhe|ram\s+ram|om\s+shanti|rip|condolences|जन्मदिन\s*की\s*(?:हार्दिक\s*)?शुभकामनाएं|शुभ\s*प्रभात|सुप्रभात|शुभ\s*रात्रि|जय\s*श्री\s*राम|राधे\s*राधे|राम\s*राम|ॐ\s*शांति)",
    re.I,
)
_SUBSTANTIVE_CIVIC_RX = re.compile(
    r"(?:योजना|बजट|बैठक|विकास|सड़क|पानी|बिजली|अस्पताल|स्कूल|परीक्षा|भर्ती|पेपर|किसान|पुलिस|प्रशासन|सरकार|विधानसभा|संसद|आंदोलन|धरना|विरोध|कार्रवाई|उद्घाटन|शिलान्यास|लोकार्पण|बयान|मांग|समस्या|राहत|मुआवजा|मंजूरी|घोटाला|भ्रष्टाचार|अतिक्रमण|scheme|budget|meeting|development|road|water|power|hospital|school|exam|paper|farmer|police|govt|government|assembly|parliament|protest|action|inaugurat|statement|demand|relief|scam|corrupt|project|highway|airport|railway|metro|district|collector)",
    re.I,
)


def get_division_leaders(div_name: str) -> List[Dict[str, str]]:
    div = resolve_division_name(div_name)
    if not div:
        return []
    if div in DIVISION_LEADERS_DB:
        return list(DIVISION_LEADERS_DB[div])
    return list(DEFAULT_DIVISION_LEADERS.get(div, []))


def is_meaningful_tweet(text: str, author: str = "", handle: str = "") -> bool:
    """Filters out zero-sense noise tweets (emoji-only, tag-spam, GM/birthday stubs, betting/promo bots)."""
    raw = clean_text(text or "")
    if not raw:
        return False
    if _NOISE_SPAM_RX.search(raw):
        return False
    mentions = re.findall(r"@[A-Za-z0-9_]+", raw)
    # Remove URLs, mentions, hashtags-only clutter to inspect actual linguistic substance
    stripped = re.sub(r"https?://\S+", " ", raw)
    stripped_no_at = re.sub(r"@[A-Za-z0-9_]+", " ", stripped)
    stripped_plain = re.sub(r"#[\wऀ-ॿ]+", " ", stripped_no_at)
    real_words = re.findall(r"[A-Za-z]{2,}|[ऀ-ॿ]{2,}", stripped_plain)
    if len(mentions) >= 4 and len(real_words) < 6:
        return False
    if len(real_words) < 4:
        return False
    compact_plain = " ".join(real_words)
    if len(compact_plain) < 20 and not _SUBSTANTIVE_CIVIC_RX.search(raw):
        return False
    if _PURE_GREETING_RX.search(stripped_no_at.strip()) and not _SUBSTANTIVE_CIVIC_RX.search(raw) and len(real_words) < 16:
        return False
    return True
DEPARTMENTS = {
    "Politics & CMO": ["cm", "bhajanlal", "bhajan lal", "cmo", "rajcmo", "congress", "bjp", "minister", "mla", "mp", "election",
                       "zila pramukh", "zilapramukh", "jila pramukh", "panchayat", "vidhan sabha", "भजनलाल", "भजन लाल", "मुख्यमंत्री", "कांग्रेस",
                       "भाजपा", "मंत्री", "विधायक", "चुनाव", "जिला प्रमुख", "विधानसभा", "सरकार", "मंत्रिमंडल", "पंचायत"],
    "Education & RPSC": ["rpsc", "reet", "exam", "paper", "paperleak", "school", "college", "university", "teacher", "student", "rssb",
                         "परीक्षा", "पेपर", "स्कूल", "शिक्षक", "छात्र", "भर्ती"],
    "Police & Crime": ["police", "acb", "crime", "arrest", "fir", "murder", "cyber", "gangster",
                       "पुलिस", "एसीबी", "अपराध", "गिरफ्तार", "हत्या", "थाना", "गैंगस्टर"],
    "Water & Energy": ["water", "phed", "electricity", "power", "discom", "solar", "ercp",
                       "पानी", "पेयजल", "बिजली", "ऊर्जा", "सोलर", "नहर", "डिस्कॉम"],
    "Health & Medical": ["hospital", "doctor", "health", "medical", "sms hospital", "disease",
                         "अस्पताल", "डॉक्टर", "स्वास्थ्य", "चिकित्सा", "मरीज"],
    "Roads & Urban (PWD/JDA)": ["road", "highway", "pwd", "jda", "metro", "traffic", "municipal", "nagar nigam",
                                "सड़क", "हाईवे", "मेट्रो", "नगर निगम", "अतिक्रमण", "ट्रैफिक"],
    "Farmers & Rural": ["farmer", "kisan", "crop", "mandi", "msp", "agriculture",
                        "किसान", "फसल", "मंडी", "कृषि", "खाद", "यूरिया"],
}

_WCH = r"\w\u0900-\u097F"
_NOT_PREV, _NOT_WORD = rf"(?<![{_WCH}])", rf"(?![{_WCH}])"


def compile_terms(terms: List[str], full: bool = False) -> "re.Pattern":
    pats = []
    for t in sorted({x.lower().strip() for x in terms if x.strip()}, key=len, reverse=True):
        body = r"\s+".join(re.escape(p) for p in t.split())
        if DEVANAGARI.search(t):
            right = "" if (not full and len(t) > 3) else _NOT_WORD
        else:
            right = (r"(?:s|es|ed|ing|d)?" + _NOT_WORD) if (not full and len(t) >= 5) else _NOT_WORD
        pats.append(_NOT_PREV + body + right)
    return re.compile("|".join(pats))


STRONG_NEG_RX, MOD_NEG_RX, INCIDENT_RX = compile_terms(STRONG_NEG), compile_terms(MOD_NEG), compile_terms(INCIDENT_NEU)
STRONG_POS_RX, MOD_POS_RX = compile_terms(STRONG_POS), compile_terms(MOD_POS)
ATTACK_RX = compile_terms(ATTACK)
GOV_RX, OPP_RX = compile_terms(GOV_BJP_TERMS, full=True), compile_terms(OPP_TERMS, full=True)
ACTION_POS_RX = [re.compile(p, re.I) for p in ACTION_POSITIVE_PHRASES]
SARCASM_NEG_RX = [re.compile(p, re.I) for p in SARCASM_NEG_PHRASES]
ROUTINE_NEU_RX = [re.compile(p, re.I) for p in ROUTINE_NEU_PHRASES]
DISTRICT_RX = {d: compile_terms(t, full=True) for d, t in DISTRICTS.items()}
DEPT_RX = {d: compile_terms(t, full=True) for d, t in DEPARTMENTS.items()}
LEADER_RX = {ld["id"]: compile_terms(ld["terms"], full=True) for ld in LEADERS_CONFIG}

# ============================================================================
# SELF-LEARNING LEXICON + GUARDRAIL
# ============================================================================
STOPWORDS = {
    "the", "and", "for", "with", "that", "this", "from", "have", "will", "been", "are", "was", "were",
    "not", "but", "you", "your", "his", "her", "our", "their", "has", "had", "into", "over", "after",
    "about", "today", "news", "live", "update", "rajasthan", "jaipur", "india", "hindi", "breaking",
    "है", "हैं", "था", "थी", "थे", "को", "का", "की", "के", "में", "पर", "से", "ने", "और", "या", "भी",
    "तो", "ही", "कर", "किया", "हुआ", "हुई", "हुए", "हो", "गया", "गई", "गए", "रहा", "रही", "रहे",
    "इस", "उस", "इन", "उन", "यह", "वह", "एक", "दो", "लिए", "साथ", "बाद", "आज", "कल", "अब",
    "राजस्थान", "जयपुर", "खबर", "न्यूज़", "लाइव", "अपडेट", "बड़ी", "ताजा",
}
LEARNED_LEXICON: Dict[str, Dict[str, Any]] = {}
ITEM_OVERRIDES: Dict[str, Dict[str, Any]] = {}
FEEDBACK_LOG: List[Dict[str, Any]] = []
LAST_SELF_TUNE_TS: float = 0.0


def extract_learning_tokens(text: str) -> List[str]:
    cleaned = re.sub(r"https?://\S+|[@#]\w+", " ", text or "")
    raw_words = re.findall(r"[a-zA-Z]{3,}|[\u0900-\u097F]{2,}", cleaned.lower())
    words = [w for w in raw_words if w not in STOPWORDS and len(w) <= 24]
    tokens: List[str] = []
    for w in words:
        if len(w) >= 3 and w not in tokens:
            tokens.append(w)
    for i in range(len(words) - 1):
        bg = f"{words[i]} {words[i + 1]}"
        if bg not in tokens:
            tokens.append(bg)
    return tokens[:24]


def compute_learned_delta(text: str) -> Tuple[float, float, List[str]]:
    if not LEARNED_LEXICON:
        return 0.0, 0.0, []
    pol_delta, neu_pull, hits = 0.0, 0.0, []
    for tok in extract_learning_tokens(text):
        rec = LEARNED_LEXICON.get(tok)
        if not rec or int(rec.get("samples", 0)) < 1:
            continue
        p, n, u = float(rec.get("positive", 0.0)), float(rec.get("negative", 0.0)), float(rec.get("neutral", 0.0))
        tot = p + n + u
        if tot < 0.8:
            continue
        rel = min(1.0, int(rec["samples"]) / 3.0)
        spec = 1.15 if " " in tok else 0.75
        if u > max(p, n) and (u / tot) >= 0.55:
            neu_pull += 0.65 * rel * spec
            hits.append(f"learned:{tok}(neu)")
        elif abs(p - n) / tot >= 0.45:
            direction = (p - n) / tot
            pol_delta += direction * 1.15 * rel * spec
            hits.append(f"learned:{tok}({'+' if direction > 0 else '-'})")
    return max(-2.4, min(2.4, pol_delta)), min(1.8, neu_pull), hits[:3]


def _author_camp(author: str, handle: str) -> str:
    ah = f"{author or ''} {handle or ''}".lower()
    if any(h in ah for h in BJP_GOV_HANDLE_HINTS):
        return "BJP_GOVT"
    if any(h in ah for h in OPP_HANDLE_HINTS):
        return "OPPOSITION"
    return "OTHER"


def analyze_sentiment_base(text: str, author: str = "", handle: str = "") -> Dict[str, Any]:
    raw, low = text or "", (text or "").lower()
    reasons: List[str] = []
    camp = _author_camp(author, handle)
    gm, om = GOV_RX.search(low), OPP_RX.search(low)
    has_gov = bool(gm) or (camp == "BJP_GOVT")
    has_opp = bool(om) or (camp == "OPPOSITION")

    s_neg, m_neg, inc = STRONG_NEG_RX.findall(low), MOD_NEG_RX.findall(low), INCIDENT_RX.findall(low)
    s_pos, m_pos = STRONG_POS_RX.findall(low), MOD_POS_RX.findall(low)
    neg_score = len(set(s_neg)) * 2.2 + len(set(m_neg)) * 1.0
    pos_score = len(set(s_pos)) * 2.0 + len(set(m_pos)) * 0.9

    if camp == "OPPOSITION":
        if not gm and neg_score < 2.0 and not ATTACK_RX.search(low):
            return {"label": "neutral", "risk": "INFO", "net": 0.0, "confidence": 91, "reasons": ["opp-self-post->neutral"], "camp": camp, "opp_self_praise": True}
        if (gm or ATTACK_RX.search(low) or neg_score >= 1.8) and not any(rx.search(low) for rx in ACTION_POS_RX):
            neg_score += 2.2
            pos_score *= 0.2
            reasons.append("opp-handle-critique")
        else:
            return {"label": "neutral", "risk": "INFO", "net": 0.0, "confidence": 86, "reasons": ["opp-handle->neutral"], "camp": camp, "opp_self_praise": True}

    if has_opp and not has_gov:
        if ATTACK_RX.search(low) or any(rx.search(low) for rx in SARCASM_NEG_RX) or neg_score >= 2.2:
            neg_score += 1.6
            pos_score = 0.0
            reasons.append("opp-attack-system")
        else:
            return {"label": "neutral", "risk": "INFO", "net": 0.0, "confidence": 90, "reasons": ["opp-self-praise->neutral"], "camp": camp, "opp_self_praise": True}

    if not has_gov and not has_opp and pos_score > 0 and neg_score < 1.8:
        return {"label": "neutral", "risk": "INFO", "net": 0.0, "confidence": 82, "reasons": ["non-govt-praise->neutral"], "camp": camp, "opp_self_praise": False}

    if inc:
        if has_gov or s_neg:
            neg_score += len(set(inc)) * 1.1
            reasons.append("incident+admin")
        else:
            neg_score += 0.35

    if has_gov and any(rx.search(low) for rx in ACTION_POS_RX):
        neg_score = max(0.0, neg_score - 3.8)
        pos_score += 3.0
        reasons.append("govt-action-reversal")

    if any(rx.search(low) for rx in SARCASM_NEG_RX):
        pos_score = max(0.0, pos_score - 2.8)
        neg_score += 3.6
        reasons.append("sarcasm/rhetoric")

    if ATTACK_RX.search(low):
        if gm and om:
            if gm.start() < om.start():
                pos_score += 2.4
                neg_score = max(0.0, neg_score - 2.6)
                reasons.append("bjp->opp-attack")
            else:
                neg_score += 3.0
                pos_score *= 0.2
                reasons.append("opp->bjp-attack")
        elif om and not gm:
            neg_score += 1.8
            reasons.append("opp-criticism")
        elif gm:
            neg_score += 1.5
            reasons.append("criticism-on-govt")

    if "?" in raw and has_gov and pos_score < 2.5:
        neg_score += 1.0
        reasons.append("questioning-govt")

    if any(rx.search(low) for rx in ROUTINE_NEU_RX) and neg_score < 2.0 and pos_score < 3.0:
        neg_score *= 0.4
        pos_score *= 0.35
        reasons.append("routine/greeting")

    net = pos_score - neg_score
    if net >= 1.6 and not has_gov:
        net = 0.0
        reasons.append("no-bjp-link->neutral")

    if s_neg:
        reasons.append("neg:" + ",".join(list(dict.fromkeys(s_neg))[:2]))
    if s_pos and has_gov:
        reasons.append("pos:" + ",".join(list(dict.fromkeys(s_pos))[:2]))

    if net <= -1.5:
        label, risk = "negative", "ALERT"
    elif net >= 1.6 and has_gov:
        label, risk = "positive", "POSITIVE"
    else:
        label, risk = "neutral", "INFO"

    conf = int(max(48, min(92, 85 - abs(net) * 18))) if label == "neutral" else int(max(55, min(97, 60 + (abs(net) - 1.5) * 11 - min(pos_score, neg_score) * 4)))
    return {"label": label, "risk": risk, "net": round(net, 2), "confidence": conf, "reasons": reasons[:4], "camp": camp, "opp_self_praise": False}


def analyze_sentiment_full(text: str, item_id: str = "", author: str = "", handle: str = "") -> Dict[str, Any]:
    base = analyze_sentiment_base(text, author=author, handle=handle)
    if item_id and item_id in ITEM_OVERRIDES:
        ov = ITEM_OVERRIDES[item_id]
        lbl = ov["sentiment"]
        risk = "ALERT" if lbl == "negative" else ("POSITIVE" if lbl == "positive" else "INFO")
        return {
            "sentiment": lbl, "risk": risk, "confidence": 65 if ov.get("flagged") else 99,
            "reason": "User override (⚠ conflict)" if ov.get("flagged") else "User trained",
            "user_corrected": True, "flagged_conflict": bool(ov.get("flagged")), "base": base,
        }
    if base.get("opp_self_praise"):
        return {"sentiment": "neutral", "risk": "INFO", "confidence": base["confidence"], "reason": " · ".join(base["reasons"][:2]), "user_corrected": False, "flagged_conflict": False, "base": base}

    pol_delta, neu_pull, learned_hits = compute_learned_delta(text)
    net = base["net"] + pol_delta
    has_gov = bool(GOV_RX.search((text or "").lower())) or (base.get("camp") == "BJP_GOVT")
    if neu_pull >= 0.9 and abs(net) < 2.6:
        label, risk = "neutral", "INFO"
    elif net <= -1.5:
        label, risk = "negative", "ALERT"
    elif net >= 1.6 and has_gov:
        label, risk = "positive", "POSITIVE"
    else:
        label, risk = "neutral", "INFO"

    reasons = list(base["reasons"]) + learned_hits
    return {"sentiment": label, "risk": risk, "confidence": base["confidence"], "reason": " · ".join(reasons[:3]) if reasons else "factual/neutral", "user_corrected": False, "flagged_conflict": False, "base": base}


def detect_leaders(text: str, author: str = "", handle: str = "") -> List[str]:
    hay = f"{text or ''} {author or ''} {handle or ''}".lower()
    return [lid for lid, rx in LEADER_RX.items() if rx.search(hay)]


def _best(rx_map: Dict[str, "re.Pattern"], text: str, default: str) -> str:
    low, best, best_n = (text or "").lower(), None, 0
    for name, rx in rx_map.items():
        n = len(rx.findall(low))
        if n > best_n:
            best, best_n = name, n
    return best or default


def detect_district(text: str) -> str:
    return _best(DISTRICT_RX, text, "Statewide")


def detect_department(text: str) -> str:
    return _best(DEPT_RX, text, "General / Admin")


def get_all_divisions() -> Dict[str, List[str]]:
    out = {k: list(v) for k, v in RAJASTHAN_DIVISIONS.items()}
    for k, v in CUSTOM_DIVISIONS_DB.items():
        if k and isinstance(v, list) and v:
            out[k] = list(v)
    return out


def resolve_division_name(raw: str) -> str:
    s = clean_text(raw or "").strip()
    if not s:
        return ""
    low = s.lower().replace(" division", "").strip()
    for name in get_all_divisions().keys():
        if name.lower() == low or name.lower() == s.lower():
            return name
    return ""


def detect_division(district: str, text: str = "") -> str:
    if district and district in _DISTRICT_TO_DIVISION:
        return _DISTRICT_TO_DIVISION[district]
    low = (text or "").lower()
    for div_name, hints in DIVISION_REGION_HINTS.items():
        if any(h in low for h in hints):
            return div_name
    for div_name, terms in CUSTOM_DIVISIONS_DB.items():
        if any(t.lower() in low for t in terms if t):
            return div_name
    return "Statewide"


def division_search_terms(div_name: str) -> List[str]:
    div = resolve_division_name(div_name)
    if not div:
        return []
    dists = get_all_divisions().get(div, [])
    return list(dists) if dists else [div]


def division_district_aliases(div_name: str) -> Tuple[List[str], List[str]]:
    """Returns (english_terms, hindi_terms) covering ALL districts & region hints of a Rajasthan Division."""
    div = resolve_division_name(div_name)
    if not div:
        return [], []
    dists = get_all_divisions().get(div, [])
    en_terms: List[str] = []
    hi_terms: List[str] = []
    seen_en: Set[str] = set()
    seen_hi: Set[str] = set()

    def _add_en(t: str):
        t = (t or "").strip()
        if t and t.lower() not in seen_en:
            seen_en.add(t.lower())
            en_terms.append(t)

    def _add_hi(t: str):
        t = (t or "").strip()
        if t and t not in seen_hi:
            seen_hi.add(t)
            hi_terms.append(t)

    for d in dists:
        if not DEVANAGARI.search(d):
            _add_en(d.split("-")[0].strip())
        aliases = DISTRICTS.get(d, [])
        hi_added = False
        for a in aliases:
            if DEVANAGARI.search(a):
                if not hi_added:
                    _add_hi(a)
                    hi_added = True
            elif len(a) >= 4 and a.lower() not in ("jda",):
                _add_en(a)
        if not hi_added:
            _add_hi(d.split("-")[0].strip())

    for h in DIVISION_REGION_HINTS.get(div, []):
        if DEVANAGARI.search(h):
            _add_hi(h)
        else:
            _add_en(h)

    if not en_terms:
        _add_en(div)
    if not hi_terms:
        _add_hi(div)
    return en_terms, hi_terms


def _tag_division_items(items: List[Dict[str, Any]], div_key: str) -> List[Dict[str, Any]]:
    """Tags items explicitly fetched for div_key with division=div_key unless text clearly belongs to another division."""
    if not div_key or not items:
        return items
    out: List[Dict[str, Any]] = []
    for it in items:
        if not isinstance(it, dict):
            continue
        cur_div = it.get("division") or "Statewide"
        if cur_div == div_key or item_matches_division(it, div_key):
            it["division"] = div_key
            out.append(it)
        elif cur_div in ("", "Statewide"):
            it["division"] = div_key
            out.append(it)
    return out


def item_matches_division(obj: Dict[str, Any], div_name: str) -> bool:
    div = resolve_division_name(div_name)
    if not div:
        return True
    dists = get_all_divisions().get(div, [])
    if obj.get("division") == div:
        return True
    if obj.get("district") in dists:
        return True
    hay = (obj.get("hay") or f"{obj.get('text', '')} {obj.get('author', '')} {obj.get('handle', '')}").lower()
    for d in dists:
        if d.lower() in hay:
            return True
        for alias in DISTRICTS.get(d, []):
            if alias.lower() in hay:
                return True
    for h in DIVISION_REGION_HINTS.get(div, []):
        if h.lower() in hay:
            return True
    return False


def clean_text(raw: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(raw or ""))).strip()


def detect_language(text: str) -> str:
    return "Hindi" if DEVANAGARI.search(text or "") else "English"


FIRST_SEEN: Dict[str, float] = {}


def first_seen(id_: str) -> float:
    if len(FIRST_SEEN) > 5000:
        for k in list(FIRST_SEEN)[:1500]:
            FIRST_SEEN.pop(k, None)
    return FIRST_SEEN.setdefault(id_, time.time())


def hid(*parts: str) -> str:
    return hashlib.md5("|".join(parts).encode("utf-8")).hexdigest()[:16]


def safe_url(u: str) -> str:
    u = (u or "").strip()
    return u if re.match(r"^https?://", u, re.I) else ""


def parse_timestamp(val: Any) -> Optional[float]:
    now_ts = time.time()
    if val is None or val == "":
        return None
    if isinstance(val, time.struct_time):
        try:
            dt = datetime(*val[:6], tzinfo=timezone.utc)
            return min(dt.timestamp(), now_ts)
        except Exception:
            return None
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        fv = float(val)
        if fv > 1e12:
            fv = fv / 1000.0
        if 1_200_000_000 <= fv <= now_ts + 86400:
            return min(fv, now_ts)
        return None
    if isinstance(val, datetime):
        return min((val if val.tzinfo else val.replace(tzinfo=timezone.utc)).timestamp(), now_ts)
    s = str(val).strip()
    if not s:
        return None
    # Normalize trailing IST timezone label so email.utils.parsedate_to_datetime handles Indian RSS feeds
    if s.upper().endswith(" IST"):
        s = s[:-4].strip() + " +0530"
    if re.fullmatch(r"\d{10,13}", s):
        fv = float(s)
        if fv > 1e12:
            fv = fv / 1000.0
        if 1_200_000_000 <= fv <= now_ts + 86400:
            return min(fv, now_ts)
    for fmt in (
        "%a %b %d %H:%M:%S %z %Y", "%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%d %H:%M:%S%z", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d",
        "%b %d, %Y", "%B %d, %Y", "%d %b %Y", "%d %B %Y", "%d %b, %Y", "%d %B, %Y",
        "%d/%m/%Y", "%m/%d/%Y", "%d-%m-%Y",
    ):
        try:
            dt = datetime.strptime(s, fmt)
            tz = dt.tzinfo or (IST if fmt in ("%Y-%m-%d", "%b %d, %Y", "%B %d, %Y", "%d %b %Y", "%d %B %Y", "%d %b, %Y", "%d %B, %Y", "%d/%m/%Y", "%m/%d/%Y", "%d-%m-%Y") else timezone.utc)
            if dt.tzinfo is None and tz == IST:
                dt = dt.replace(hour=12, minute=0, second=0, tzinfo=IST)
            elif dt.tzinfo is None:
                dt = dt.replace(tzinfo=tz)
            return min(dt.timestamp(), now_ts)
        except Exception:
            continue
    try:
        dt = email.utils.parsedate_to_datetime(s)
        return min((dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp(), now_ts)
    except Exception:
        pass
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return min((dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp(), now_ts)
    except Exception:
        return None


def enrich_item(item: Dict[str, Any]) -> Dict[str, Any]:
    text = clean_text(item.get("text", ""))
    res = analyze_sentiment_full(text, item_id=item.get("id", ""), author=item.get("author", ""), handle=item.get("handle", ""))
    dt_ist = datetime.fromtimestamp(float(item["ts"]), tz=IST)
    item.update({
        "text": text, "sentiment": res["sentiment"], "risk": res["risk"],
        "confidence": res["confidence"], "sentiment_reason": res["reason"],
        "user_corrected": res["user_corrected"], "flagged_conflict": res["flagged_conflict"],
        "leaders": detect_leaders(text, item.get("author", ""), item.get("handle", "")),
        "language": detect_language(text), "district": (dist_det := detect_district(text)), "division": detect_division(dist_det, text),
        "department": detect_department(text), "hour_ist": dt_ist.hour,
        "date_ist": dt_ist.strftime("%Y-%m-%d"), "date_label": dt_ist.strftime("%d %b"),
        "date_full": dt_ist.strftime("%d %b %Y"),
        "time_str": dt_ist.strftime("%I:%M %p"),
    })
    return item


def build_item(*, id_: str, source: str, author: str, text: str, url: str, ts: Optional[float],
               handle: str = "", likes: int = 0, retweets: int = 0, video_id: str = "",
               kws: Optional[List[str]] = None) -> Dict[str, Any]:
    approx = ts is None
    item = {
        "id": id_, "source": source, "author": author, "handle": handle, "text": text,
        "url": safe_url(url), "ts": first_seen(id_) if approx else ts, "ts_approx": approx,
        "ingested_at": time.time(), "likes": int(likes or 0), "retweets": int(retweets or 0),
    }
    if video_id:
        item["video_id"] = video_id
    if kws is not None:
        item["kws"] = kws
    return enrich_item(item)


def validate_date(date_str: str, today_str: str) -> Optional[Tuple[str, str]]:
    s = (date_str or "").strip()
    if not s:
        return None
    try:
        dt = datetime.strptime(s, "%Y-%m-%d")
    except ValueError:
        return None
    return None if dt.strftime("%Y-%m-%d") > today_str else (dt.strftime("%Y-%m-%d"), (dt + timedelta(days=1)).strftime("%Y-%m-%d"))


def sanitize_keywords(raw: str) -> List[str]:
    out: List[str] = []
    for k in (raw or "").split(","):
        k = re.sub(r"\s+", " ", re.sub(r'["()]', " ", k)).strip().lstrip("-").strip()
        if k and len(k) <= 40 and ":" not in k and k.upper() not in ("OR", "AND", "NOT"):
            if k.lower() not in [x.lower() for x in out]:
                out.append(k)
    return out[:10]


# ============================================================================
# STATE: MULTI-DAY DATA + AUTH + SILENT USER ACTIVITY AUDIT
# ============================================================================
HTTP: Optional[httpx.AsyncClient] = None
HTTP_CORE: Optional[httpx.AsyncClient] = None
DAY_STORES: Dict[str, Dict[str, Dict[str, Any]]] = {}
MANUAL_STORE: Dict[str, Dict[str, Any]] = {}
ACTIVE_KEYWORDS: List[str] = list(DEFAULT_KEYWORDS)
CACHE: Dict[str, Dict[str, Any]] = {}
LOCKS: Dict[str, asyncio.Lock] = {}
BG_TASKS: set = set()
SOURCE_HEALTH: Dict[str, Dict[str, Any]] = {}
X_CLIENTS: Dict[int, Any] = {}
X_COOLDOWN: Dict[int, Tuple[float, bool]] = {}
X_POOL_STATS: Dict[int, Dict[str, Any]] = {}
X_CALL_LOCK: Optional[asyncio.Lock] = None
X_LAST_CALL_TS: float = 0.0
X_CF_PAUSE_UNTIL: float = 0.0
X_MIN_CALL_GAP: float = max(1.5, float(os.getenv("X_MIN_CALL_GAP", "2.2")))
WATCH_CACHE: Dict[str, Dict[str, Dict[str, Any]]] = {}  # handle_lower -> {tweet_id: item}
LAST_BG_COLLECT_TS: float = 0.0
NEXT_BG_COLLECT_TS: float = 0.0
LAST_GOOD_X_INDIA_TRENDS: List[Dict[str, Any]] = []
LAST_GOOD_X_JAIPUR_TRENDS: List[Dict[str, Any]] = []
GSHEET_PENDING: Dict[str, Dict[str, Any]] = {}   # tweet_id -> item waiting to sync to Google Sheet
GSHEET_AUDIT_PENDING: List[Dict[str, Any]] = []  # audit events queued for optional Google Sheet Team_Audit_Log tab
_GSHEET_AUDIT_SUPPORTED: Optional[bool] = None
_LAST_AI_CACHE_PERSIST_TS: float = 0.0
GSHEET_SYNCED_IDS: Set[str] = set()              # tweet_ids already confirmed in Google Sheet
GSHEET_STATE: Dict[str, Any] = {
    "configured": bool(GSHEET_WEBHOOK_URL), "ok": False, "sheet_url": "", "export_url": "",
    "synced_session": 0, "sheet_total": 0, "sheet_pos": 0, "sheet_neg": 0, "sheet_neu": 0,
    "last_sync_ts": 0.0, "last_err": "",
}
SERPER_CALLS_SESSION: int = 0
SERPER_KEY_TURN: int = 0
cookie_turn = 0

# Auth & Silent Telemetry Stores
AUTH_SETTINGS: Dict[str, Any] = {
    "otp_login_enabled": os.getenv("OTP_LOGIN_ENABLED", "false").strip().lower() in ("1", "true", "yes", "on"),
    "ai_smart_mode": AI_SMART_MODE if AI_SMART_MODE in ("balanced", "failover") else "balanced",
    "x_search_paused": False,
    "x_paused_by": "",
    "x_paused_at": 0.0,
    "fb_cookie_mode": "active",  # "active" (real leader posts) | "backup" (standby) | "paused"
    "fb_gql_paused": False,
    "fb_paused_by": "",
    "fb_paused_at": 0.0,
    "anti_inspect_enabled": True,
    "hidden_tabs": [],
}
_FB_BACKUP_LAST_TS: float = 0.0
FB_BACKUP_COOLDOWN_S: int = 180  # Max 1 backup cookie call per 3 min
DAILY_DIGESTS_CACHE: Dict[str, Dict[str, Any]] = {}  # date_str -> 1x/day all-7-divisions + districts AI digest
LAST_DIVISION_VIEWED: Dict[str, float] = {}          # div_key -> last viewed ts (for demand-driven bg warming)
_DIV_BG_TASKS: Dict[str, asyncio.Task] = {}          # "div:win_tag" -> active single-flight bg refresh task
_HOT_DIV_TURN: int = 0


def is_x_search_paused() -> bool:
    return bool(AUTH_SETTINGS.get("x_search_paused", False))


def get_fb_cookie_mode() -> str:
    mode = str(AUTH_SETTINGS.get("fb_cookie_mode") or "backup").strip().lower()
    return mode if mode in ("backup", "paused", "active") else "backup"


def is_fb_gql_paused() -> bool:
    # Routine/background calls NEVER touch FB cookies unless explicitly switched to "active"!
    return get_fb_cookie_mode() != "active"


def can_use_fb_cookie_backup() -> bool:
    if get_fb_cookie_mode() != "backup":
        return False
    return (time.time() - _FB_BACKUP_LAST_TS) >= FB_BACKUP_COOLDOWN_S


USER_SEARCH_QUOTA_PER_MIN: int = max(5, int(os.getenv("USER_SEARCH_QUOTA_PER_MIN", "20")))
_USER_SEARCH_HITS: Dict[str, List[float]] = {}


def check_user_search_quota(user_key: str) -> Tuple[bool, int]:
    now = time.time()
    key = (user_key or "anon").strip().lower()
    arr = [t for t in _USER_SEARCH_HITS.get(key, []) if (now - t) < 60.0]
    if len(arr) >= USER_SEARCH_QUOTA_PER_MIN:
        retry_s = max(1, int(60.0 - (now - arr[0])))
        _USER_SEARCH_HITS[key] = arr
        return False, retry_s
    arr.append(now)
    _USER_SEARCH_HITS[key] = arr
    return True, 0


fb_gql_module.bind_pause_getter(lambda: {
    "fb_mode": get_fb_cookie_mode(),
    "fb_paused": is_fb_gql_paused(),
    "fb_paused_by": str(AUTH_SETTINGS.get("fb_paused_by") or ""),
    "fb_paused_at": float(AUTH_SETTINGS.get("fb_paused_at") or 0.0),
})
USERS_DB: Dict[str, Dict[str, Any]] = {}        # email/id -> profile + counters
DYNAMIC_ADMINS_DB: Dict[str, Dict[str, Any]] = {}  # email -> {email, name, added_by, added_at, pwd_salt, pwd_hash}
DEPT_ACCOUNTS_DB: Dict[str, Dict[str, Any]] = {}  # dept_id -> {id, name, notes, pwd_hash, pwd_salt, max_users, disabled, created_at, created_by, source}
SESSIONS_DB: Dict[str, Dict[str, Any]] = {}     # token -> {email, created_at, expires_at, ip, device}
OTP_STORE: Dict[str, Dict[str, Any]] = {}       # email -> {hash, salt, expires, attempts, last_sent, hour_count, hour_start, name, role}
LOGIN_FAIL_LOG: Dict[str, List[float]] = {}     # ip:id -> [fail_ts, ...]
AUDIT_LOGS: Dict[str, List[Dict[str, Any]]] = {}  # YYYY-MM-DD -> [event, ...]

_dirty_meta = False
_dirty_auth = False
_dirty_auth_urgent = False
_META_LOADED_OK = not bool(UPSTASH_URL and UPSTASH_TOKEN)
_AUTH_LOADED_OK = not bool(UPSTASH_URL and UPSTASH_TOKEN)
_dirty_days: Set[str] = set()
_dirty_audits: Set[str] = set()
_dirty_sess_puts: Dict[str, Dict[str, Any]] = {}
_dirty_sess_dels: Set[str] = set()
_save_debounce_task: Optional[asyncio.Task] = None
_backfill_done_dates: Set[str] = set()

# Performance & Scalability Runtime State
DATA_VERSION: int = 1
FEED_PAYLOAD_CACHE: Dict[str, Dict[str, Any]] = {}
UPSTASH_BATCH_SAVES: int = 0
UPSTASH_CMDS_SAVED: int = 0
UPSTASH_BYTES_RAW: int = 0
UPSTASH_BYTES_SENT: int = 0
UPSTASH_LAST_HEAVY_FLUSH: float = 0.0
_KV_LAST_HASHES: Dict[str, str] = {}
SEM_CORE: Optional[asyncio.Semaphore] = None
SEM_HTTP: Optional[asyncio.Semaphore] = None
SEM_NEWS: Optional[asyncio.Semaphore] = None
SEM_YT: Optional[asyncio.Semaphore] = None
SEM_GSHEET: Optional[asyncio.Semaphore] = None


def _bump_data_version():
    global DATA_VERSION
    DATA_VERSION += 1


_CORE_API_HOSTS = (
    "upstash.io", "script.google.com", "script.googleusercontent.com",
    "api.groq.com", "generativelanguage.googleapis.com", "api.nvidia.com",
    "openrouter.ai", "api.cloudflare.com", "google.serper.dev",
    "api.brevo.com", "graph.facebook.com",
)


def _is_core_api_req(url: str, kind: str) -> bool:
    if kind in ("core", "ai", "db", "gsheet", "serper"):
        return True
    ul = (url or "").lower()
    return any(h in ul for h in _CORE_API_HOSTS)


def _get_sem(kind: str) -> asyncio.Semaphore:
    global SEM_CORE, SEM_HTTP, SEM_NEWS, SEM_YT, SEM_GSHEET
    if kind in ("core", "ai", "db", "serper"):
        if SEM_CORE is None:
            SEM_CORE = asyncio.Semaphore(32)
        return SEM_CORE
    if kind == "news":
        if SEM_NEWS is None:
            SEM_NEWS = asyncio.Semaphore(8)
        return SEM_NEWS
    if kind == "yt":
        if SEM_YT is None:
            SEM_YT = asyncio.Semaphore(5)
        return SEM_YT
    if kind == "gsheet":
        if SEM_GSHEET is None:
            SEM_GSHEET = asyncio.Semaphore(3)
        return SEM_GSHEET
    if SEM_HTTP is None:
        SEM_HTTP = asyncio.Semaphore(14)
    return SEM_HTTP


def _pick_http_client(url: str, kind: str) -> Tuple[httpx.AsyncClient, str]:
    if _is_core_api_req(url, kind):
        cli = HTTP_CORE or HTTP
        eff_kind = "gsheet" if kind == "gsheet" else "core"
        return cli, eff_kind
    return HTTP, kind


async def _sem_get(url: str, kind: str = "http", **kwargs):
    cli, eff_kind = _pick_http_client(url, kind)
    last_exc = None
    for attempt in range(2):
        try:
            async with _get_sem(eff_kind):
                return await cli.get(url, **kwargs)
        except (httpx.PoolTimeout, httpx.ConnectTimeout, httpx.RemoteProtocolError) as exc:
            last_exc = exc
            if attempt == 0:
                await asyncio.sleep(0.35)
                continue
            raise
    raise last_exc  # pragma: no cover


async def _sem_post(url: str, kind: str = "http", **kwargs):
    cli, eff_kind = _pick_http_client(url, kind)
    last_exc = None
    for attempt in range(2):
        try:
            async with _get_sem(eff_kind):
                return await cli.post(url, **kwargs)
        except (httpx.PoolTimeout, httpx.ConnectTimeout, httpx.RemoteProtocolError) as exc:
            last_exc = exc
            if attempt == 0:
                await asyncio.sleep(0.35)
                continue
            raise
    raise last_exc  # pragma: no cover


def _recent_dates(days: int) -> List[str]:
    now_ist = datetime.now(IST)
    return [(now_ist - timedelta(days=i)).strftime("%Y-%m-%d") for i in range(days)]


def _day_bucket(date_str: str) -> Dict[str, Dict[str, Any]]:
    return DAY_STORES.setdefault(date_str, {"tweets": {}, "media": {}, "daily": {}})


def mark_meta_dirty():
    global _dirty_meta
    _dirty_meta = True


def mark_auth_dirty(urgent: bool = True):
    global _dirty_auth, _dirty_auth_urgent
    _dirty_auth = True
    if urgent:
        _dirty_auth_urgent = True


def mark_day_dirty(date_str: str):
    if date_str:
        _dirty_days.add(date_str)


def mark_audit_dirty(date_str: str):
    if date_str:
        _dirty_audits.add(date_str)


def health_ok(name: str, count: int):
    now = time.time()
    SOURCE_HEALTH[name] = {"ok": True, "ts": now, "last_ok": now, "count": count, "error": ""}


def health_fail(name: str, err: Any):
    prev = SOURCE_HEALTH.get(name, {})
    err_txt = str(err).strip() or f"{type(err).__name__}" if isinstance(err, Exception) else (str(err) or repr(err))
    SOURCE_HEALTH[name] = {"ok": False, "ts": time.time(), "last_ok": prev.get("last_ok", 0), "count": 0, "error": err_txt[:140]}


def _daily_rec(it: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "hour": it["hour_ist"], "sentiment": it["sentiment"], "source": it["source"],
        "leaders": it.get("leaders", []), "district": it.get("district", "Statewide"),
        "division": it.get("division") or detect_division(it.get("district", "Statewide"), it.get("text", "")),
        "department": it.get("department", "General / Admin"),
        "hay": f"{it.get('text', '')[:200]} {it.get('author', '')} {it.get('handle', '')}".lower(),
    }


def ingest_items(items: List[Dict[str, Any]]):
    if not items:
        return
    min_date = (datetime.now(IST) - timedelta(days=RETENTION_DAYS)).strftime("%Y-%m-%d")
    for it in items:
        if it.get("source") in ("NEWS", "NEWSPAPER", "YOUTUBE") and not it.get("manual") and it.get("ts_approx"):
            continue
        if it.get("source") in ("FACEBOOK", "INSTAGRAM") and not it.get("manual") and it.get("fb_kind") != "clipped":
            if it.get("ts_approx"):
                continue
            if fb_gql_module.is_fb_page_description_junk(it.get("text", ""), it.get("url", "")):
                continue
        d = it.get("date_ist")
        if not d or d < min_date:
            continue
        b = _day_bucket(d)
        target = b["tweets"] if it.get("source") == "X" else b["media"]
        old = target.get(it["id"])
        if old:
            if it.get("source") == "X":
                it["kws"] = sorted(set(old.get("kws", [])) | set(it.get("kws", [])))
            it["ingested_at"] = old.get("ingested_at", it.get("ingested_at", time.time()))
        target[it["id"]] = it
        if GSHEET_WEBHOOK_URL and it["id"] not in GSHEET_SYNCED_IDS and not it.get("_from_archive"):
            GSHEET_PENDING[it["id"]] = it
            if len(GSHEET_PENDING) > 2500:
                for drop_k in list(GSHEET_PENDING)[:400]:
                    GSHEET_PENDING.pop(drop_k, None)
        rec = _daily_rec(it)
        if b["daily"].get(it["id"]) != rec or not old:
            b["daily"][it["id"]] = rec
            mark_day_dirty(d)

    try:
        INTEL_OS.on_items_ingested(items)
    except Exception as e_os:
        log.debug("IntelOS incremental hook skip: %s", e_os)
    _bump_data_version()
    for d, b in list(DAY_STORES.items()):
        if d < min_date:
            DAY_STORES.pop(d, None)
            continue
        if len(b["tweets"]) > 2500:
            for k in sorted(b["tweets"], key=lambda x: b["tweets"][x].get("ts", 0))[:len(b["tweets"]) - 2500]:
                b["tweets"].pop(k, None)
        if len(b["media"]) > 2800:
            for k in sorted(b["media"], key=lambda x: b["media"][x].get("ts", 0))[:len(b["media"]) - 2800]:
                b["media"].pop(k, None)
        if len(b["daily"]) > 6000:
            for k in list(b["daily"])[:600]:
                b["daily"].pop(k, None)


def reevaluate_all_stores():
    _bump_data_version()
    for d, b in DAY_STORES.items():
        changed = False
        for sub in ("tweets", "media"):
            for it in b[sub].values():
                enrich_item(it)
                rec = _daily_rec(it)
                if b["daily"].get(it["id"]) != rec:
                    b["daily"][it["id"]] = rec
                    changed = True
        if changed:
            mark_day_dirty(d)
    for it in MANUAL_STORE.values():
        enrich_item(it)
        d = it.get("date_ist")
        if d:
            b = _day_bucket(d)
            b["daily"][it["id"]] = _daily_rec(it)
            mark_day_dirty(d)


def self_tune_lexicon():
    global LAST_SELF_TUNE_TS
    now = time.time()
    to_drop = []
    for tok, rec in LEARNED_LEXICON.items():
        p, n, u = float(rec.get("positive", 0)), float(rec.get("negative", 0)), float(rec.get("neutral", 0))
        tot = p + n + u
        rec["positive"], rec["negative"], rec["neutral"] = round(p * 0.96, 2), round(n * 0.96, 2), round(u * 0.96, 2)
        if tot >= 1.5 and max(p, n, u) / tot < 0.45 and int(rec.get("samples", 0)) < 4:
            to_drop.append(tok)
        elif (p + n + u) < 0.25:
            to_drop.append(tok)
    for tok in to_drop:
        LEARNED_LEXICON.pop(tok, None)
    LAST_SELF_TUNE_TS = now
    if to_drop:
        reevaluate_all_stores()
        mark_meta_dirty()


# ============================================================================
# AUTH, EMAIL OTP (BREVO + GMAIL SMTP), SILENT TELEMETRY & PURE-PYTHON XLSX
# ============================================================================
_EMAIL_RX = re.compile(r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$")


def is_super_admin_email(email_addr: str) -> bool:
    return (email_addr or "").strip().lower() in SUPER_ADMIN_EMAILS


def is_admin_email(email_addr: str) -> bool:
    em = (email_addr or "").strip().lower()
    return bool(em) and (em in SUPER_ADMIN_EMAILS or em in ENV_ADMIN_EMAILS or em in DYNAMIC_ADMINS_DB)


def _get_effective_hidden_tabs(user_or_email: Any) -> List[str]:
    """Returns combined global + per-user hidden UI/module keys (always empty for admins)."""
    if isinstance(user_or_email, dict):
        if user_or_email.get("is_admin"):
            return []
        em = (user_or_email.get("email") or "").strip().lower()
    else:
        em = str(user_or_email or "").strip().lower()
        if is_admin_email(em):
            return []
    glob = {str(x).strip().upper() for x in (AUTH_SETTINGS.get("hidden_tabs") or []) if str(x).strip()}
    u_rec = USERS_DB.get(em) or {}
    priv = {str(x).strip().upper() for x in (u_rec.get("hidden_tabs") or []) if str(x).strip()}
    return sorted(glob | priv)


def parse_device(ua: str) -> str:
    u = ua or ""
    br = "Edge" if "Edg/" in u else ("Chrome" if "Chrome/" in u and "Chromium" not in u else ("Firefox" if "Firefox/" in u else ("Safari" if "Safari/" in u else "Browser")))
    os_name = "Android" if "Android" in u else ("iPhone" if "iPhone" in u else ("iPad" if "iPad" in u else ("Windows" if "Windows" in u else ("Mac" if "Macintosh" in u else ("Linux" if "Linux" in u else "Device")))))
    return f"{br} / {os_name}"


def _extract_trusted_ip(xff_header: str, direct_host: str) -> str:
    """Uses the rightmost X-Forwarded-For IP appended by Render's trusted reverse proxy (unspoofable by client)."""
    parts = [p.strip() for p in (xff_header or "").split(",") if p.strip()]
    return parts[-1] if parts else (direct_host or "unknown")


def client_ip(req: Request) -> str:
    return _extract_trusted_ip(req.headers.get("x-forwarded-for") or "", req.client.host if req.client else "unknown")


_DEPT_ID_RX = re.compile(r"^[a-z0-9][a-z0-9._@\-]{2,58}$")


def _otp_hash(otp: str, salt: str) -> str:
    return hashlib.sha256(f"{salt}:{otp}".encode("utf-8")).hexdigest()


def _pwd_hash(password: str, salt: str) -> str:
    return hashlib.pbkdf2_hmac("sha256", (password or "").encode("utf-8"), salt.encode("utf-8"), 120000).hex()


def _verify_pwd(password: str, salt: str, expected_hash: str) -> bool:
    if not password or not salt or not expected_hash:
        return False
    return secrets.compare_digest(_pwd_hash(password, salt), expected_hash)


def _check_pwd_rate_limit(ip: str, ident: str):
    now = time.time()
    for key, lim in ((f"{ip}:{ident}", 8), (f"id:{ident}", 20)):
        recent = [t for t in LOGIN_FAIL_LOG.get(key, []) if now - t < 600]
        LOGIN_FAIL_LOG[key] = recent
        if len(recent) >= lim:
            wait_m = max(1, int((600 - (now - recent[0])) / 60) + 1)
            raise HTTPException(429, f"Too many failed password attempts. Please try again in {wait_m} minute(s).")


def _record_pwd_fail(ip: str, ident: str):
    now = time.time()
    for key in (f"{ip}:{ident}", f"id:{ident}"):
        arr = [t for t in LOGIN_FAIL_LOG.get(key, []) if now - t < 600]
        arr.append(now)
        LOGIN_FAIL_LOG[key] = arr
    if len(LOGIN_FAIL_LOG) > 600:
        for k in list(LOGIN_FAIL_LOG)[:180]:
            LOGIN_FAIL_LOG.pop(k, None)


def _clear_pwd_fail(ip: str, ident: str):
    LOGIN_FAIL_LOG.pop(f"{ip}:{ident}", None)
    LOGIN_FAIL_LOG.pop(f"id:{ident}", None)


def _sync_env_dept_accounts():
    """Optional env bootstrap: DEPT_ACCOUNTS='media_cell:Pass@123:Media Cell;police_desk:Pass@456:Police Desk'"""
    if not DEPT_ACCOUNTS_ENV:
        return
    now = time.time()
    for part in re.split(r"[;\n]+", DEPT_ACCOUNTS_ENV):
        part = part.strip()
        if not part or ":" not in part:
            continue
        bits = [b.strip() for b in part.split(":")]
        if len(bits) < 2:
            continue
        did = bits[0].lower()
        pwd = bits[1]
        dname = clean_text(bits[2])[:60] if len(bits) >= 3 and bits[2] else did
        notes = clean_text(bits[3])[:80] if len(bits) >= 4 else "Env Configured"
        max_u = 3
        if len(bits) >= 5 and bits[4].isdigit():
            max_u = max(0, min(50, int(bits[4])))
        if not _DEPT_ID_RX.match(did) or len(pwd) < 4 or is_admin_email(did):
            continue
        if did not in DEPT_ACCOUNTS_DB:
            salt = secrets.token_hex(12)
            DEPT_ACCOUNTS_DB[did] = {
                "id": did, "name": dname, "notes": notes, "max_users": max_u,
                "pwd_salt": salt, "pwd_hash": _pwd_hash(pwd, salt),
                "disabled": False, "created_at": now, "created_by": "ENV", "source": "env",
            }


def _prune_dept_session_map(dept: Dict[str, Any], now: Optional[float] = None) -> Dict[str, Dict[str, Any]]:
    t_now = now if now is not None else time.time()
    smap = dept.setdefault("active_session_map", {})
    if not isinstance(smap, dict):
        smap = {}
        dept["active_session_map"] = smap
    for sid in [k for k, v in smap.items() if not isinstance(v, dict) or float(v.get("exp", 0)) <= t_now]:
        smap.pop(sid, None)
    return smap


def _revoke_user_sessions(target_id: str) -> int:
    """Restart-proof logout: stamps revoked_before on user + wipes dept active_session_map + deletes RAM & Redis sessions."""
    now_r = time.time()
    u = USERS_DB.get(target_id)
    if u is not None:
        u["revoked_before"] = now_r
    dept = DEPT_ACCOUNTS_DB.get(target_id)
    prev_tracked = 0
    if dept is not None:
        smap = _prune_dept_session_map(dept, now_r)
        prev_tracked = len(smap)
        dept["active_session_map"] = {}
    toks = [k for k, v in SESSIONS_DB.items() if v.get("email") == target_id]
    for t in toks:
        SESSIONS_DB.pop(t, None)
        _queue_sess_del(t)
    mark_auth_dirty(urgent=True)
    return max(len(toks), prev_tracked)


def _active_sessions_by_user() -> Dict[str, int]:
    now = time.time()
    counts: Dict[str, int] = {}
    for s in SESSIONS_DB.values():
        if s.get("expires_at", 0) > now:
            em = s.get("email", "")
            if em:
                counts[em] = counts.get(em, 0) + 1
    for did, dept in DEPT_ACCOUNTS_DB.items():
        smap = _prune_dept_session_map(dept, now)
        if len(smap) > counts.get(did, 0):
            counts[did] = len(smap)
    return counts


def _send_gmail_smtp_sync(to_email: str, subject: str, text_body: str, html_body: str):
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = f"{OTP_FROM_NAME} <{SMTP_EMAIL}>"
    msg["To"] = to_email
    msg.set_content(text_body)
    msg.add_alternative(html_body, subtype="html")
    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=12) as srv:
        srv.login(SMTP_EMAIL, SMTP_APP_PASSWORD)
        srv.send_message(msg)


async def send_otp_email(to_email: str, otp: str, display_name: str = "") -> str:
    subject = f"{otp} — CIU Watch Login Verification Code"
    greeting = f"Hello {display_name}," if display_name else "Hello,"
    text_body = f"{greeting}\n\nYour CIU Watch login verification code is: {otp}\n\nThis code is valid for 5 minutes. Please do not share it with anyone."
    html_body = f"""
    <div style="font-family:system-ui,-apple-system,sans-serif;max-width:460px;margin:auto;background:#0b1222;color:#e2e8f0;padding:24px;border-radius:14px;border:1px solid #1e293b;">
      <h2 style="margin:0 0 8px;color:#38bdf8;letter-spacing:1px;">CIU WATCH</h2>
      <p style="font-size:14px;margin:0 0 16px;color:#cbd5e1;">{html.escape(greeting)}</p>
      <p style="font-size:13px;color:#94a3b8;margin:0 0 12px;">Your 6-digit verification code to sign in to the dashboard:</p>
      <div style="font-size:32px;font-weight:800;letter-spacing:8px;text-align:center;background:#020617;color:#34d399;padding:14px;border-radius:10px;border:1px solid #334155;">{otp}</div>
      <p style="font-size:12px;color:#64748b;margin:16px 0 0;">This code will expire in 5 minutes. If you did not request this sign-in, please ignore this email.</p>
    </div>
    """

    last_err = None
    # 1. Primary: Brevo Transactional HTTP API (300/day free, works reliably on Render)
    if BREVO_API_KEY and OTP_FROM_EMAIL:
        try:
            r = await _sem_post(
                "https://api.brevo.com/v3/smtp/email", kind="core",
                headers={"api-key": BREVO_API_KEY, "Content-Type": "application/json", "Accept": "application/json"},
                json={
                    "sender": {"name": OTP_FROM_NAME, "email": OTP_FROM_EMAIL},
                    "to": [{"email": to_email, "name": display_name or to_email}],
                    "subject": subject,
                    "htmlContent": html_body,
                    "textContent": text_body,
                },
                timeout=12,
            )
            if r.status_code in (200, 201, 202):
                health_ok("Email OTP (Brevo)", 1)
                return "brevo"
            last_err = f"Brevo HTTP {r.status_code}: {r.text[:140]}"
            health_fail("Email OTP (Brevo)", last_err)
            log.warning("Brevo send fail: %s", last_err)
        except Exception as e:
            last_err = str(e)
            health_fail("Email OTP (Brevo)", e)
            log.warning("Brevo error: %s", e)

    # 2. Fallback / Alternative: Gmail SMTP with App Password
    if SMTP_EMAIL and SMTP_APP_PASSWORD:
        try:
            await asyncio.to_thread(_send_gmail_smtp_sync, to_email, subject, text_body, html_body)
            health_ok("Email OTP (Gmail)", 1)
            return "gmail"
        except Exception as e:
            last_err = str(e)
            health_fail("Email OTP (Gmail)", e)
            log.warning("Gmail SMTP error: %s", e)

    if not BREVO_API_KEY and not (SMTP_EMAIL and SMTP_APP_PASSWORD):
        raise HTTPException(503, "Email OTP delivery is not configured. Please add BREVO_API_KEY and OTP_FROM_EMAIL (or SMTP credentials) in Render Environment settings.")
    raise HTTPException(502, f"Unable to send verification email: {(last_err or 'unknown error')[:120]}")


def record_user_event(email_addr: str, action: str, detail: str = "", ip: str = "", device: str = "", meta: Optional[Dict[str, Any]] = None, actor_name: str = ""):
    """Silently records team member actions into date-partitioned Upstash audit logs."""
    em = (email_addr or "").strip().lower()
    if not em or em not in USERS_DB:
        return
    now = time.time()
    dt_ist = datetime.fromtimestamp(now, tz=IST)
    day_str = dt_ist.strftime("%Y-%m-%d")
    u = USERS_DB[em]
    u["last_active"] = now
    if ip:
        u["last_ip"] = ip
        ips = u.setdefault("ips", [])
        if ip not in ips:
            ips.append(ip)
            if len(ips) > 8:
                del ips[:-8]
    if device:
        u["last_device"] = device
        devs = u.setdefault("devices", [])
        if device not in devs:
            devs.append(device)
            if len(devs) > 6:
                del devs[:-6]

    counts = u.setdefault("counts", {})
    act_key = (action or "OTHER").upper()[:24]
    counts[act_key] = int(counts.get(act_key, 0)) + 1
    if meta and meta.get("flagged"):
        counts["AI_CONFLICTS"] = int(counts.get("AI_CONFLICTS", 0)) + 1

    day_counts = u.setdefault("day_counts", {})
    dc = day_counts.setdefault(day_str, {})
    dc[act_key] = int(dc.get(act_key, 0)) + 1
    # Keep only last 7 days in per-user day_counts
    if len(day_counts) > AUDIT_RETENTION_DAYS + 2:
        for old_d in sorted(day_counts.keys())[:len(day_counts) - (AUDIT_RETENTION_DAYS + 2)]:
            day_counts.pop(old_d, None)

    logs = AUDIT_LOGS.setdefault(day_str, [])
    ev_obj = {
        "ts": now,
        "date": day_str,
        "time_ist": dt_ist.strftime("%I:%M:%S %p"),
        "email": em,
        "name": clean_text(actor_name)[:70] or u.get("name", em),
        "role": u.get("role", ""),
        "action": act_key,
        "detail": clean_text(str(detail or ""))[:260],
        "ip": ip or u.get("last_ip", ""),
        "device": device or u.get("last_device", ""),
        "flagged": bool(meta and meta.get("flagged")),
    }
    logs.append(ev_obj)
    if len(logs) > 2500:
        del logs[:400]
    if GSHEET_WEBHOOK_URL and _GSHEET_AUDIT_SUPPORTED is not False:
        GSHEET_AUDIT_PENDING.append(ev_obj)
        if len(GSHEET_AUDIT_PENDING) > 1000:
            del GSHEET_AUDIT_PENDING[:200]

    mark_auth_dirty(urgent=False)
    mark_audit_dirty(day_str)


def _col_letter(idx: int) -> str:
    res = ""
    n = idx + 1
    while n > 0:
        n, rem = divmod(n - 1, 26)
        res = chr(65 + rem) + res
    return res


def build_xlsx_bytes(sheets: List[Tuple[str, List[List[Any]]]]) -> bytes:
    """Pure-Python multi-sheet .xlsx generator (zero external dependencies, styled bold headers)."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        content_types = [
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>',
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">',
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>',
            '<Default Extension="xml" ContentType="application/xml"/>',
            '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>',
            '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>',
        ]
        wb_sheets = []
        wb_rels = [
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>',
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">',
            '<Relationship Id="rIdStyles" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>',
        ]
        for idx, (sheet_name, rows) in enumerate(sheets, start=1):
            safe_name = re.sub(r"[\[\]:*?/\\]", "_", sheet_name)[:31] or f"Sheet{idx}"
            content_types.append(f'<Override PartName="/xl/worksheets/sheet{idx}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>')
            wb_sheets.append(f'<sheet name="{xml_escape(safe_name)}" sheetId="{idx}" r:id="rId{idx}"/>')
            wb_rels.append(f'<Relationship Id="rId{idx}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet{idx}.xml"/>')

            # Auto column widths
            col_widths: Dict[int, int] = {}
            for r in rows[:300]:
                for c_i, val in enumerate(r):
                    ln = min(55, max(10, len(str(val if val is not None else "")) + 3))
                    if ln > col_widths.get(c_i, 0):
                        col_widths[c_i] = ln
            cols_xml = "<cols>" + "".join(
                f'<col min="{c_i + 1}" max="{c_i + 1}" width="{w}" customWidth="1"/>' for c_i, w in sorted(col_widths.items())
            ) + "</cols>" if col_widths else ""

            row_xmls = []
            for r_i, r in enumerate(rows, start=1):
                cells = []
                style_id = "1" if r_i == 1 else "0"
                for c_i, val in enumerate(r):
                    ref = f"{_col_letter(c_i)}{r_i}"
                    if isinstance(val, (int, float)) and not isinstance(val, bool) and r_i > 1:
                        cells.append(f'<c r="{ref}" s="{style_id}"><v>{val}</v></c>')
                    else:
                        s_val = str(val if val is not None else "")
                        if r_i > 1 and re.match(r"^[=+\-@\t\r]", s_val):
                            s_val = "'" + s_val
                        cells.append(f'<c r="{ref}" t="inlineStr" s="{style_id}"><is><t>{xml_escape(s_val)}</t></is></c>')
                row_xmls.append(f'<row r="{r_i}">{"".join(cells)}</row>')

            last_col = _col_letter(max(0, max((len(r) for r in rows), default=1) - 1))
            last_row = max(1, len(rows))
            ws_xml = (
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                '<sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/></sheetView></sheetViews>'
                f'{cols_xml}<sheetData>{"".join(row_xmls)}</sheetData>'
                f'<autoFilter ref="A1:{last_col}{last_row}"/>'
                '</worksheet>'
            )
            zf.writestr(f"xl/worksheets/sheet{idx}.xml", ws_xml.encode("utf-8"))

        content_types.append("</Types>")
        wb_rels.append("</Relationships>")
        zf.writestr("[Content_Types].xml", "".join(content_types).encode("utf-8"))
        zf.writestr("_rels/.rels", (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
            '</Relationships>'
        ).encode("utf-8"))
        zf.writestr("xl/workbook.xml", (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            f'<sheets>{"".join(wb_sheets)}</sheets></workbook>'
        ).encode("utf-8"))
        zf.writestr("xl/_rels/workbook.xml.rels", "".join(wb_rels).encode("utf-8"))
        zf.writestr("xl/styles.xml", (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            '<fonts count="2"><font><sz val="10"/><name val="Calibri"/></font>'
            '<font><b/><sz val="10"/><color rgb="FFFFFFFF"/><name val="Calibri"/></font></fonts>'
            '<fills count="3"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill>'
            '<fill><patternFill patternType="solid"><fgColor rgb="FF1E293B"/><bgColor indexed="64"/></patternFill></fill></fills>'
            '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
            '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
            '<cellXfs count="2"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
            '<xf numFmtId="0" fontId="1" fillId="2" borderId="0" xfId="0" applyFont="1" applyFill="1"/></cellXfs>'
            '</styleSheet>'
        ).encode("utf-8"))
    return buf.getvalue()


# ---- Upstash Zlib Compression + Pipeline Batching + Redis Sessions + Smart 10-Min Heavy Flush ----
_ZLIB_PREFIX = "Z1:"


def _kv_pack(val: str) -> str:
    """Compresses JSON >512B with zlib+base64 (4x-6x smaller Upstash bandwidth), 100% safe ASCII."""
    global UPSTASH_BYTES_RAW, UPSTASH_BYTES_SENT
    raw_b = val.encode("utf-8")
    UPSTASH_BYTES_RAW += len(raw_b)
    if len(raw_b) > 512:
        packed = _ZLIB_PREFIX + base64.b64encode(zlib.compress(raw_b, level=6)).decode("ascii")
        if len(packed) < len(raw_b):
            UPSTASH_BYTES_SENT += len(packed)
            return packed
    UPSTASH_BYTES_SENT += len(raw_b)
    return val


def _kv_unpack(raw: Optional[str]) -> Optional[str]:
    """Transparently decompresses Z1: payloads while remaining 100% compatible with legacy plain JSON."""
    if not raw or not isinstance(raw, str):
        return raw
    if raw.startswith(_ZLIB_PREFIX):
        try:
            return zlib.decompress(base64.b64decode(raw[3:])).decode("utf-8")
        except Exception as e:
            log.warning("KV zlib unpack fail: %s", e)
            return None
    return raw


async def _kv_get_key_checked(key: str) -> Tuple[Optional[str], bool]:
    """Returns (value_or_None, read_succeeded_bool) so callers NEVER confuse a transient Upstash outage with an empty DB!"""
    if UPSTASH_URL and UPSTASH_TOKEN:
        try:
            r = await _sem_post(UPSTASH_URL, kind="http", headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"}, json=["GET", key], timeout=10)
            r.raise_for_status()
            res = _json_loads(r.content).get("result")
            if res is None:
                return None, True
            unpacked = _kv_unpack(res)
            if unpacked is None:
                return None, False
            return unpacked, True
        except Exception as e:
            health_fail("Upstash DB", e)
            log.warning("Upstash GET %s fail: %s", key, e)
            return None, False
    try:
        p = STATE_DIR / (re.sub(r"[^a-zA-Z0-9_.-]+", "_", key) + ".json")
        if not p.exists():
            return None, True
        unpacked = _kv_unpack(p.read_text(encoding="utf-8"))
        return unpacked, (unpacked is not None)
    except Exception:
        return None, False


async def _kv_get_key(key: str) -> Optional[str]:
    val, _ok = await _kv_get_key_checked(key)
    return val


async def _kv_get_key_with_retry(key: str, retries: int = 3) -> Tuple[Optional[str], bool]:
    for attempt in range(max(1, retries)):
        val, ok = await _kv_get_key_checked(key)
        if ok:
            return val, True
        if attempt + 1 < retries:
            await asyncio.sleep(0.6 * (attempt + 1))
    return None, False


async def _kv_set_key(key: str, val: str, ttl: int = 604800) -> bool:
    if UPSTASH_URL and UPSTASH_TOKEN:
        try:
            r = await _sem_post(UPSTASH_URL, kind="http", headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"}, json=["SET", key, val, "EX", ttl], timeout=10)
            r.raise_for_status()
            return True
        except Exception as e:
            health_fail("Upstash DB", e)
            log.warning("Upstash SET %s fail: %s", key, e)
            return False
    try:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        p = STATE_DIR / (re.sub(r"[^a-zA-Z0-9_.-]+", "_", key) + ".json")
        p.write_text(val, encoding="utf-8")
        return True
    except Exception:
        return False


async def _kv_del_key(key: str) -> bool:
    if UPSTASH_URL and UPSTASH_TOKEN:
        try:
            r = await _sem_post(UPSTASH_URL, kind="http", headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"}, json=["DEL", key], timeout=8)
            r.raise_for_status()
            return True
        except Exception as e:
            log.warning("Upstash DEL %s fail: %s", key, e)
            return False
    try:
        p = STATE_DIR / (re.sub(r"[^a-zA-Z0-9_.-]+", "_", key) + ".json")
        if p.exists():
            p.unlink()
        return True
    except Exception:
        return False


async def _kv_pipeline(commands: List[List[Any]]) -> bool:
    """Sends all pending Upstash SET/DEL commands in ONE single pipelined HTTP request."""
    global UPSTASH_BATCH_SAVES, UPSTASH_CMDS_SAVED
    if not commands:
        return True
    if UPSTASH_URL and UPSTASH_TOKEN:
        try:
            body = _json_dumps_bytes(commands)
            r = await _sem_post(
                f"{UPSTASH_URL}/pipeline",
                kind="http",
                headers={"Authorization": f"Bearer {UPSTASH_TOKEN}", "Content-Type": "application/json"},
                content=body,
                timeout=14,
            )
            r.raise_for_status()
            UPSTASH_BATCH_SAVES += 1
            UPSTASH_CMDS_SAVED += max(0, len(commands) - 1)
            return True
        except Exception as e:
            health_fail("Upstash DB", e)
            log.warning("Upstash pipeline (%d cmds) fail: %s", len(commands), e)
            return False
    # Local disk fallback
    ok = True
    for cmd in commands:
        op = str(cmd[0]).upper()
        if op == "SET" and len(cmd) >= 3:
            ok = (await _kv_set_key(str(cmd[1]), str(cmd[2]))) and ok
        elif op == "DEL" and len(cmd) >= 2:
            ok = (await _kv_del_key(str(cmd[1]))) and ok
    return ok


async def _redis_sess_get(tok: str) -> Optional[Dict[str, Any]]:
    raw = await _kv_get_key(SESS_KEY_PREFIX + tok)
    if not raw:
        return None
    try:
        rec = _json_loads(raw)
        if isinstance(rec, dict) and rec.get("expires_at", 0) > time.time():
            return rec
    except Exception:
        pass
    return None


def _queue_sess_put(tok: str, rec: Dict[str, Any]):
    _dirty_sess_dels.discard(tok)
    _dirty_sess_puts[tok] = dict(rec)


def _queue_sess_del(tok: str):
    _dirty_sess_puts.pop(tok, None)
    _dirty_sess_dels.add(tok)


def _schedule_ai_cache_persist():
    global _LAST_AI_CACHE_PERSIST_TS
    now_t = time.time()
    if (now_t - _LAST_AI_CACHE_PERSIST_TS) < 600.0:
        return
    _LAST_AI_CACHE_PERSIST_TS = now_t
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    t = loop.create_task(AI_SHARED_CACHE.persist_to_kv(_kv_set_key, _kv_pack, _json_dumps, force=False))
    BG_TASKS.add(t)
    t.add_done_callback(BG_TASKS.discard)


def schedule_save(delay: float = 4.0):
    """Debounces rapid auth/feedback/manual writes into a single batched Upstash pipeline call."""
    global _save_debounce_task
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    if _save_debounce_task is not None and not _save_debounce_task.done():
        return

    async def _runner():
        try:
            await asyncio.sleep(delay)
            await save_state()
        except Exception as e:
            log.warning("debounced save: %s", e)

    _save_debounce_task = loop.create_task(_runner())


def _merge_legacy_blob(data: Dict[str, Any]):
    for k, v in (data.get("learned") or {}).items():
        if k not in LEARNED_LEXICON:
            LEARNED_LEXICON[k] = v
    for k, v in (data.get("overrides") or {}).items():
        if k not in ITEM_OVERRIDES:
            ITEM_OVERRIDES[k] = v
    if isinstance(data.get("feedback_log"), list) and not FEEDBACK_LOG:
        FEEDBACK_LOG[:] = data["feedback_log"][-100:]
    for k, v in (data.get("manual") or {}).items():
        if k not in MANUAL_STORE:
            MANUAL_STORE[k] = v
    if isinstance(data.get("keywords"), list) and data["keywords"] and ACTIVE_KEYWORDS == DEFAULT_KEYWORDS:
        ACTIVE_KEYWORDS[:] = data["keywords"][:10]

    migrated: List[Dict[str, Any]] = []
    for sub in ("tweets", "media"):
        for it in (data.get(sub) or {}).values():
            if isinstance(it, dict) and it.get("id") and it.get("ts"):
                enrich_item(it)
                migrated.append(it)
    if migrated:
        ingest_items(migrated)

    d_obj = data.get("daily") or {}
    d_date = d_obj.get("date", "")
    d_items = d_obj.get("items") or {}
    if d_date and isinstance(d_items, dict) and d_items:
        b = _day_bucket(d_date)
        for iid, rec in d_items.items():
            if iid not in b["daily"]:
                b["daily"][iid] = rec
        mark_day_dirty(d_date)


async def load_state():
    global _META_LOADED_OK, _AUTH_LOADED_OK
    (meta_raw, meta_ok), (auth_raw, auth_ok) = await asyncio.gather(
        _kv_get_key_with_retry(META_KEY, retries=3),
        _kv_get_key_with_retry(AUTH_KEY, retries=3),
    )
    _META_LOADED_OK = bool(meta_ok)
    _AUTH_LOADED_OK = bool(auth_ok)
    if not auth_ok:
        log.error("CRITICAL BOOT GUARD: Upstash AUTH_KEY read failed after 3 retries! AUTH_KEY writes are locked until Upstash recovers so existing users cannot be overwritten.")
    if not meta_ok:
        log.error("CRITICAL BOOT GUARD: Upstash META_KEY read failed after 3 retries! META_KEY writes are locked until Upstash recovers.")
    if meta_raw:
        try:
            m = _json_loads(meta_raw)
            LEARNED_LEXICON.update(m.get("learned") or {})
            ITEM_OVERRIDES.update(m.get("overrides") or {})
            if isinstance(m.get("feedback_log"), list):
                FEEDBACK_LOG[:] = m["feedback_log"][-100:]
            MANUAL_STORE.update(m.get("manual") or {})
            if isinstance(m.get("custom_divisions"), dict):
                CUSTOM_DIVISIONS_DB.update(m.get("custom_divisions") or {})
            if isinstance(m.get("division_leaders"), dict):
                for dk, dlist in (m.get("division_leaders") or {}).items():
                    if isinstance(dlist, list):
                        DIVISION_LEADERS_DB[dk] = dlist
            if isinstance(m.get("hidden_item_ids"), list):
                HIDDEN_ITEM_IDS.update(str(x) for x in m.get("hidden_item_ids") if x)
            if isinstance(m.get("hidden_item_meta"), dict):
                HIDDEN_ITEM_META.update(m.get("hidden_item_meta") or {})
            if isinstance(m.get("keywords"), list) and m["keywords"]:
                ACTIVE_KEYWORDS[:] = m["keywords"][:10]
            intel_upgrades_module.load_saved_watchlists(m)
        except Exception as e:
            log.warning("Meta load fail: %s", e)

    if auth_raw:
        try:
            a = _json_loads(auth_raw)
            USERS_DB.update(a.get("users") or {})
            DEPT_ACCOUNTS_DB.update(a.get("dept_accounts") or {})
            DYNAMIC_ADMINS_DB.update(a.get("dynamic_admins") or {})
            for _drec in DEPT_ACCOUNTS_DB.values():
                if isinstance(_drec, dict):
                    _drec.pop("plain_pwd", None)
            for _arec in DYNAMIC_ADMINS_DB.values():
                if isinstance(_arec, dict):
                    _arec.pop("plain_pwd", None)
            if isinstance(a.get("fb_runtime_cookies"), list):
                fb_gql_module.load_runtime_cookies(a.get("fb_runtime_cookies"))
            if isinstance(a.get("auth_settings"), dict):
                if "otp_login_enabled" in a["auth_settings"]:
                    AUTH_SETTINGS["otp_login_enabled"] = bool(a["auth_settings"]["otp_login_enabled"])
                if a["auth_settings"].get("ai_smart_mode") in ("balanced", "failover"):
                    AUTH_SETTINGS["ai_smart_mode"] = a["auth_settings"]["ai_smart_mode"]
                if "x_search_paused" in a["auth_settings"]:
                    AUTH_SETTINGS["x_search_paused"] = bool(a["auth_settings"]["x_search_paused"])
                    AUTH_SETTINGS["x_paused_by"] = str(a["auth_settings"].get("x_paused_by") or "")
                    AUTH_SETTINGS["x_paused_at"] = float(a["auth_settings"].get("x_paused_at") or 0.0)
                if a["auth_settings"].get("fb_cookie_mode") in ("backup", "paused", "active"):
                    loaded_fb_mode = a["auth_settings"]["fb_cookie_mode"]
                    # Auto-activate legacy "backup" standby if FB cookies are configured so user-added cookies actually run!
                    if loaded_fb_mode == "backup" and fb_gql_module.get_fb_cookie_pool():
                        loaded_fb_mode = "active"
                    AUTH_SETTINGS["fb_cookie_mode"] = loaded_fb_mode
                    AUTH_SETTINGS["fb_gql_paused"] = (loaded_fb_mode != "active")
                    AUTH_SETTINGS["fb_paused_by"] = str(a["auth_settings"].get("fb_paused_by") or "") if AUTH_SETTINGS["fb_gql_paused"] else ""
                    AUTH_SETTINGS["fb_paused_at"] = float(a["auth_settings"].get("fb_paused_at") or 0.0) if AUTH_SETTINGS["fb_gql_paused"] else 0.0
                if "anti_inspect_enabled" in a["auth_settings"]:
                    AUTH_SETTINGS["anti_inspect_enabled"] = bool(a["auth_settings"]["anti_inspect_enabled"])
                if isinstance(a["auth_settings"].get("hidden_tabs"), list):
                    AUTH_SETTINGS["hidden_tabs"] = [str(x).strip().upper() for x in a["auth_settings"]["hidden_tabs"] if str(x).strip()]
            now = time.time()
            for tok, s in (a.get("sessions") or {}).items():
                if isinstance(s, dict) and s.get("expires_at", 0) > now:
                    SESSIONS_DB[tok] = s
        except Exception as e:
            log.warning("Auth load fail: %s", e)
    _sync_env_dept_accounts()

    today_d = datetime.now(IST).strftime("%Y-%m-%d")
    if UPSTASH_STORE_DAYS or not GSHEET_WEBHOOK_URL:
        dates = _recent_dates(RETENTION_DAYS)
        day_raws = await asyncio.gather(*(_kv_get_key(DAY_KEY_PREFIX + d) for d in dates))
        for d, raw in zip(dates, day_raws):
            if not raw:
                continue
            try:
                obj = _json_loads(raw)
                b = _day_bucket(d)
                b["tweets"].update(obj.get("tweets") or {})
                raw_media = obj.get("media") or {}
                clean_media = {
                    k: v for k, v in raw_media.items()
                    if not (isinstance(v, dict) and v.get("ts_approx") and (
                        v.get("source") == "YOUTUBE"
                        or (v.get("source") in ("FACEBOOK", "INSTAGRAM") and not v.get("manual") and v.get("fb_kind") != "clipped")
                    ))
                }
                b["media"].update(clean_media)
                raw_daily = obj.get("daily") or {}
                b["daily"].update({k: v for k, v in raw_daily.items() if k in b["tweets"] or k in b["media"] or (isinstance(v, dict) and v.get("source") != "YOUTUBE")})
            except Exception as e:
                log.warning("Day %s load fail: %s", d, e)
    else:
        # Ultra-Slim Upstash Mode: Quick 3.5s hydrate on boot, then finish full hydrate asynchronously in background so server starts instantly!
        try:
            hyd_n = await asyncio.wait_for(gsheet_day_hydrate(today_d, force=True), timeout=3.5)
        except Exception:
            hyd_n = 0
            try:
                _t_hyd = asyncio.create_task(gsheet_day_hydrate(today_d, force=True))
                BG_TASKS.add(_t_hyd)
                _t_hyd.add_done_callback(BG_TASKS.discard)
            except Exception:
                pass
        if hyd_n == 0:
            try:
                raw_today = await _kv_get_key(DAY_KEY_PREFIX + today_d)
                if raw_today:
                    obj = _json_loads(raw_today)
                    b = _day_bucket(today_d)
                    b["tweets"].update(obj.get("tweets") or {})
                    b["media"].update(obj.get("media") or {})
                    b["daily"].update(obj.get("daily") or {})
            except Exception as e:
                log.warning("Boot fallback day load fail: %s", e)

    # Load only TODAY's compact audit log at boot (older days load on-demand when Admin opens Team Report!)
    audit_today_raw = await _kv_get_key(AUDIT_KEY_PREFIX + today_d)
    if audit_today_raw:
        try:
            lst = _json_loads(audit_today_raw)
            if isinstance(lst, list):
                AUDIT_LOGS[today_d] = lst[-2500:]
        except Exception as e:
            log.warning("Audit %s load fail: %s", today_d, e)

    legacy_raws = (await asyncio.gather(*(_kv_get_key(k) for k in LEGACY_STATE_KEYS))) if not meta_raw else []
    migrated_any = False
    for raw in legacy_raws:
        if not raw:
            continue
        try:
            _merge_legacy_blob(_json_loads(raw))
            migrated_any = True
        except Exception as e:
            log.warning("Legacy migrate fail: %s", e)

    reevaluate_all_stores()
    total_tw = sum(len(b["tweets"]) for b in DAY_STORES.values())
    total_md = sum(len(b["media"]) for b in DAY_STORES.values())
    if UPSTASH_URL and UPSTASH_TOKEN:
        health_ok("Upstash DB", total_tw + total_md)
    if migrated_any:
        mark_meta_dirty()
        await save_state(force=True)
    await AI_SHARED_CACHE.hydrate_from_kv(_kv_get_key, _json_loads)
    log.info("Boot: %d days (%d tweets, %d media), %d users, %d cached sessions, %d shared AI cache entries",
             len(DAY_STORES), total_tw, total_md, len(USERS_DB), len(SESSIONS_DB), len(AI_SHARED_CACHE.entries))


async def ensure_day_loaded(date_str: str):
    if date_str in DAY_STORES and (DAY_STORES[date_str]["tweets"] or DAY_STORES[date_str]["daily"]):
        return
    if GSHEET_WEBHOOK_URL and not UPSTASH_STORE_DAYS:
        try:
            n_gs = await gsheet_day_hydrate(date_str, force=False)
            if n_gs > 0:
                return
        except Exception:
            pass
    raw = await _kv_get_key(DAY_KEY_PREFIX + date_str)
    if not raw:
        return
    try:
        obj = _json_loads(raw)
        b = _day_bucket(date_str)
        b["tweets"].update(obj.get("tweets") or {})
        b["media"].update(obj.get("media") or {})
        b["daily"].update(obj.get("daily") or {})
        for sub in ("tweets", "media"):
            for it in b[sub].values():
                enrich_item(it)
        _bump_data_version()
    except Exception as e:
        log.warning("On-demand day %s load fail: %s", date_str, e)


async def ensure_audit_loaded(date_str: str):
    if date_str in AUDIT_LOGS:
        return
    raw = await _kv_get_key(AUDIT_KEY_PREFIX + date_str)
    if not raw:
        return
    try:
        lst = _json_loads(raw)
        if isinstance(lst, list):
            AUDIT_LOGS[date_str] = lst[-2500:]
    except Exception:
        pass


def _serialize_day_safe(b: Dict[str, Dict[str, Any]]) -> str:
    tweets, media, daily = dict(b["tweets"]), dict(b["media"]), dict(b["daily"])
    while True:
        raw_s = _json_dumps({"tweets": tweets, "media": media, "daily": daily})
        packed = _kv_pack(raw_s)
        if len(packed) < 880_000 or (not tweets and not media):
            return packed
        if len(media) > 120:
            for k in sorted(media, key=lambda x: media[x].get("ts", 0))[:80]:
                media.pop(k, None)
        elif len(tweets) > 120:
            for k in sorted(tweets, key=lambda x: tweets[x].get("ts", 0))[:100]:
                tweets.pop(k, None)
        else:
            break
    return packed


def _hash_payload(val: str) -> str:
    return hashlib.md5(val.encode("utf-8")).hexdigest()


_LAST_DIV_PERSIST_TS: float = 0.0


def _schedule_division_persist():
    """Persists newly searched division Web/Paper/YouTube/FB/X items directly to Google Sheet (0 Upstash bandwidth!)."""
    global _LAST_DIV_PERSIST_TS
    now = time.time()
    if (now - _LAST_DIV_PERSIST_TS) < 45.0:
        return
    _LAST_DIV_PERSIST_TS = now
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return

    async def _runner():
        try:
            if GSHEET_WEBHOOK_URL and GSHEET_PENDING:
                await flush_gsheet_queue(batch_size=150)
            elif UPSTASH_STORE_DAYS:
                await save_state(include_heavy=True, force_days=True)
        except Exception as e:
            log.warning("division persist bg: %s", e)

    t = loop.create_task(_runner())
    BG_TASKS.add(t)
    t.add_done_callback(BG_TASKS.discard)


async def _try_recover_meta_from_kv() -> bool:
    """Safely re-hydrates META_KEY if boot load failed, merging existing remote data before allowing writes."""
    global _META_LOADED_OK
    if _META_LOADED_OK:
        return True
    raw, ok = await _kv_get_key_checked(META_KEY)
    if not ok:
        return False
    if raw:
        try:
            m = _json_loads(raw)
            for k, v in (m.get("learned") or {}).items():
                LEARNED_LEXICON.setdefault(k, v)
            for k, v in (m.get("overrides") or {}).items():
                ITEM_OVERRIDES.setdefault(k, v)
            for k, v in (m.get("manual") or {}).items():
                MANUAL_STORE.setdefault(k, v)
            for k, v in (m.get("custom_divisions") or {}).items():
                CUSTOM_DIVISIONS_DB.setdefault(k, v)
            for k, v in (m.get("hidden_item_meta") or {}).items():
                HIDDEN_ITEM_META.setdefault(k, v)
            HIDDEN_ITEM_IDS.update(str(x) for x in (m.get("hidden_item_ids") or []) if x)
        except Exception as e:
            log.warning("Meta recover parse fail: %s", e)
            return False
    _META_LOADED_OK = True
    log.info("Recovered META_KEY from Upstash safely; writes unlocked.")
    return True


async def _try_recover_auth_from_kv() -> bool:
    """Safely re-hydrates AUTH_KEY if boot load failed, merging existing users/depts/admins so ZERO users can ever be wiped!"""
    global _AUTH_LOADED_OK
    if _AUTH_LOADED_OK:
        return True
    raw, ok = await _kv_get_key_checked(AUTH_KEY)
    if not ok:
        return False
    if raw:
        try:
            a = _json_loads(raw)
            for k, v in (a.get("users") or {}).items():
                USERS_DB.setdefault(k, v)
            for k, v in (a.get("dept_accounts") or {}).items():
                DEPT_ACCOUNTS_DB.setdefault(k, v)
            for k, v in (a.get("dynamic_admins") or {}).items():
                DYNAMIC_ADMINS_DB.setdefault(k, v)
        except Exception as e:
            log.warning("Auth recover parse fail: %s", e)
            return False
    _AUTH_LOADED_OK = True
    log.info("Recovered AUTH_KEY from Upstash safely (%d users, %d depts); writes unlocked.", len(USERS_DB), len(DEPT_ACCOUNTS_DB))
    return True


async def save_state(force: bool = False, include_heavy: bool = False, force_days: bool = False):
    """
    Crash-Safe Ultra-Slim Upstash Persistence (>95% Bandwidth Reduction):
      - Boot-failure guard: NEVER overwrites AUTH_KEY or META_KEY if boot read failed until safely recovered.
      - Atomic dirty flags: dirty flags & session queues clear ONLY AFTER _kv_pipeline() confirms success (auto-retries on failure!).
      - Heavy daily tweets/news go directly to Google Sheet (NOT Upstash) whenever GSHEET_WEBHOOK_URL is set.
    """
    global _dirty_meta, _dirty_auth, _dirty_auth_urgent, UPSTASH_LAST_HEAVY_FLUSH
    lock = LOCKS.setdefault("save_state_lock", asyncio.Lock())
    async with lock:
        now = time.time()
        heavy_due = force or (include_heavy and (UPSTASH_LAST_HEAVY_FLUSH == 0.0 or (now - UPSTASH_LAST_HEAVY_FLUSH) >= HEAVY_FLUSH_INTERVAL))

        if UPSTASH_STORE_DAYS:
            days_to_save = (set(DAY_STORES.keys()) if force else set(_dirty_days)) if (heavy_due or force_days) else set()
        else:
            _dirty_days.clear()
            days_to_save = set()

        audits_to_save = (set(AUDIT_LOGS.keys()) if force else set(_dirty_audits)) if heavy_due else set()
        sess_puts = dict(_dirty_sess_puts)
        sess_dels = set(_dirty_sess_dels)
        save_meta = force or _dirty_meta
        save_auth = force or _dirty_auth_urgent or (heavy_due and _dirty_auth)

        if not days_to_save and not audits_to_save and not sess_puts and not sess_dels and not save_meta and not save_auth:
            if force:
                await AI_SHARED_CACHE.persist_to_kv(_kv_set_key, _kv_pack, _json_dumps, force=True)
            return

        commands: List[List[Any]] = []
        pending_hashes: Dict[str, str] = {}
        wrote_meta = False
        wrote_auth = False

        def _queue_set(k: str, packed_val: str, ttl_s: int):
            h = _hash_payload(packed_val)
            if _KV_LAST_HASHES.get(k) == h:
                return
            commands.append(["SET", k, packed_val, "EX", ttl_s])
            pending_hashes[k] = h

        if save_meta:
            if await _try_recover_meta_from_kv():
                wrote_meta = True
                slim_manual = dict(sorted(MANUAL_STORE.items(), key=lambda kv: float(kv[1].get("ts", 0)), reverse=True)[:150])
                meta_raw = _json_dumps({
                    "keywords": ACTIVE_KEYWORDS, "learned": LEARNED_LEXICON,
                    "overrides": ITEM_OVERRIDES, "feedback_log": FEEDBACK_LOG[-60:], "manual": slim_manual,
                    "custom_divisions": CUSTOM_DIVISIONS_DB,
                    "division_leaders": DIVISION_LEADERS_DB,
                    "hidden_item_ids": list(HIDDEN_ITEM_IDS)[-5000:],
                    "hidden_item_meta": {k: HIDDEN_ITEM_META[k] for k in list(HIDDEN_ITEM_IDS)[-5000:] if k in HIDDEN_ITEM_META},
                    **intel_upgrades_module.export_watchlists(),
                })
                _queue_set(META_KEY, _kv_pack(meta_raw), 1209600)
            else:
                log.warning("Skipping META_KEY write: Upstash boot read has not recovered yet.")

        if save_auth:
            if await _try_recover_auth_from_kv():
                wrote_auth = True
                # Sessions live in individual ciuwatch:sess:* keys (~180B each); only tiny dept active_session_map is stored in DEPT_ACCOUNTS_DB.
                auth_raw = _json_dumps({
                    "users": USERS_DB, "dept_accounts": DEPT_ACCOUNTS_DB,
                    "dynamic_admins": DYNAMIC_ADMINS_DB,
                    "auth_settings": AUTH_SETTINGS,
                    "fb_runtime_cookies": fb_gql_module.export_runtime_cookies(),
                })
                _queue_set(AUTH_KEY, _kv_pack(auth_raw), 2592000)
            else:
                log.warning("Skipping AUTH_KEY write: Upstash boot read has not recovered yet (protecting existing users).")

        for tok, rec in sess_puts.items():
            ttl_s = max(60, int(float(rec.get("expires_at", now + SESSION_TTL_SECONDS)) - now))
            _queue_set(SESS_KEY_PREFIX + tok, _json_dumps(rec), ttl_s)

        for tok in list(sess_dels):
            k = SESS_KEY_PREFIX + tok
            commands.append(["DEL", k])

        for d in list(days_to_save):
            b = DAY_STORES.get(d)
            if b:
                _queue_set(DAY_KEY_PREFIX + d, _serialize_day_safe(b), DAY_TTL_SECONDS)

        for d in list(audits_to_save):
            lst = AUDIT_LOGS.get(d)
            if lst is not None:
                trimmed = lst[-UPSTASH_AUDIT_MAX_ROWS:]
                packed = _kv_pack(_json_dumps(trimmed))
                while len(packed) > 120_000 and len(trimmed) > 50:
                    trimmed = trimmed[50:]
                    packed = _kv_pack(_json_dumps(trimmed))
                _queue_set(AUDIT_KEY_PREFIX + d, packed, AUDIT_TTL_SECONDS)

        ok = await _kv_pipeline(commands) if commands else True
        if ok:
            # Clear dirty flags ONLY AFTER pipeline confirmed success!
            if wrote_meta:
                _dirty_meta = False
            if wrote_auth:
                _dirty_auth = False
                _dirty_auth_urgent = False
            for tok, rec in sess_puts.items():
                if _dirty_sess_puts.get(tok) == rec:
                    _dirty_sess_puts.pop(tok, None)
            for tok in sess_dels:
                _dirty_sess_dels.discard(tok)
                _KV_LAST_HASHES.pop(SESS_KEY_PREFIX + tok, None)
            for d in days_to_save:
                _dirty_days.discard(d)
            for d in audits_to_save:
                _dirty_audits.discard(d)
            if days_to_save or audits_to_save or heavy_due:
                UPSTASH_LAST_HEAVY_FLUSH = now
            if pending_hashes:
                _KV_LAST_HASHES.update(pending_hashes)
                if len(_KV_LAST_HASHES) > 400:
                    for old_k in list(_KV_LAST_HASHES)[:100]:
                        if old_k.startswith(SESS_KEY_PREFIX):
                            _KV_LAST_HASHES.pop(old_k, None)
            if commands and UPSTASH_URL and UPSTASH_TOKEN:
                tot = sum(len(b["tweets"]) + len(b["media"]) for b in DAY_STORES.values())
                health_ok("Upstash DB", tot)
        else:
            log.warning("save_state pipeline failed — keeping dirty flags intact for automatic retry!")

        if heavy_due or force:
            await AI_SHARED_CACHE.persist_to_kv(_kv_set_key, _kv_pack, _json_dumps, force=force)


async def flush_gsheet_audit_queue(batch_size: int = 80):
    """Pushes team audit logs to Google Sheet (action=append_audit) if supported by the Apps Script webhook."""
    global _GSHEET_AUDIT_SUPPORTED
    if not GSHEET_WEBHOOK_URL or not GSHEET_AUDIT_PENDING or _GSHEET_AUDIT_SUPPORTED is False:
        return
    batch = GSHEET_AUDIT_PENDING[:batch_size]
    if not batch:
        return
    try:
        r = await _sem_post(
            GSHEET_WEBHOOK_URL, kind="gsheet",
            json={"action": "append_audit", "secret": GSHEET_SECRET, "rows": batch},
            headers={"Content-Type": "application/json"}, timeout=18,
        )
        if r.status_code == 200:
            data = r.json()
            if data.get("ok"):
                _GSHEET_AUDIT_SUPPORTED = True
                del GSHEET_AUDIT_PENDING[:len(batch)]
            else:
                err_s = str(data.get("error") or "").lower()
                if "unknown" in err_s or "action" in err_s or "invalid" in err_s:
                    _GSHEET_AUDIT_SUPPORTED = False
                    GSHEET_AUDIT_PENDING.clear()
    except Exception:
        pass


async def gsheet_sync_loop():
    """Lightweight loop: flushes all new Tweets/News/Papers/YT/FB & audit rows to Google Sheet every 60s (0 Upstash traffic!)."""
    await asyncio.sleep(20)
    while True:
        try:
            if GSHEET_WEBHOOK_URL:
                for _ in range(3):
                    if not GSHEET_PENDING:
                        break
                    await flush_gsheet_queue(batch_size=150)
                if GSHEET_AUDIT_PENDING:
                    await flush_gsheet_audit_queue(batch_size=80)
        except Exception as e:
            log.warning("gsheet_sync_loop: %s", e)
        await asyncio.sleep(GSHEET_SYNC_INTERVAL)


async def autosave_loop():
    ticks = 0
    while True:
        await asyncio.sleep(AUTOSAVE_INTERVAL)
        ticks += 1
        try:
            if ticks % 10 == 0:
                self_tune_lexicon()
            await save_state(include_heavy=True)
            await INTEL_OS_STORE.save(force=False)
        except Exception as e:
            log.warning("autosave: %s", e)


async def background_collector_loop():
    global LAST_BG_COLLECT_TS, NEXT_BG_COLLECT_TS
    await asyncio.sleep(8)
    while True:
        try:
            kw = list(DEFAULT_KEYWORDS)
            now_t = time.time()
            watched_union: List[str] = []
            seen_wh: Set[str] = set()
            for u in USERS_DB.values():
                if u.get("blocked") or (now_t - float(u.get("last_active", 0)) > 86400):
                    continue
                for h in (u.get("watchlist") or []):
                    hl = str(h).strip().lstrip("@").lower()
                    if hl and hl not in seen_wh:
                        seen_wh.add(hl)
                        watched_union.append(hl)

            # Non-X media runs freely in parallel; Serper FB & Meta Ads have 1-hour TTL so zero credit waste!
            n_en, n_hi, papers, yt, extra, fb_serp, fb_ads = await asyncio.gather(
                get_news(kw, "en", None, False), get_news(kw, "hi", None, False),
                get_papers(False), get_youtube(False), get_extra(False),
                get_fb_serper(kw, False), get_meta_political_ads(False),
                return_exceptions=True,
            )
            media_batch = [it for res in (n_en, n_hi, papers, yt, extra, fb_serp, fb_ads) if isinstance(res, list) for it in res]
            if media_batch:
                ingest_items(media_batch)

            if (not is_x_search_paused()) and _count_ready_x_cookies() >= 1:
                try:
                    await get_x_live(kw, False)
                except Exception:
                    pass
                # Only fire secondary X Leaders & Watchlist sweeps if healthy cookies remain (prevents 429 pool exhaustion!)
                if (not is_x_search_paused()) and _count_ready_x_cookies() >= 2:
                    try:
                        await get_x_leaders_live(False)
                    except Exception:
                        pass
                if watched_union and (not is_x_search_paused()) and _count_ready_x_cookies() >= 1:
                    try:
                        await fetch_watchlist_handles(watched_union[:12], force=False)
                    except Exception:
                        pass

            # Automatic 10-minute Facebook Live Feed (FB GraphQL + automatic Crawler FB Fallback!)
            try:
                await get_fb_live(kw, False)
            except Exception as e_fb:
                log.debug("FB 10m auto collector skip: %s", e_fb)

            # Zero-cost Rajasthan Telegram Channels + FB Official/Media Pages Watchlist (10-min cached)
            try:
                def _tg_soft_fail(nm: str, err_v: Any):
                    # t.me/s/ frequently blocks cloud datacenter IPs; keep status calm if previous items exist
                    prev_h = SOURCE_HEALTH.get(nm)
                    if prev_h and prev_h.get("ok") and prev_h.get("count", 0) > 0:
                        return
                    health_fail(nm, f"Telegram public web blocked/empty on cloud IP ({str(err_v)[:60]})")
                tg_items = await intel_upgrades_module.fetch_telegram_channels(
                    _sem_get, build_item, parse_timestamp, health_ok, _tg_soft_fail, force=False
                )
                if tg_items:
                    ingest_items(tg_items)
            except Exception as e_tg:
                log.debug("TG bg skip: %s", e_tg)

            try:
                fb_pg_items = await intel_upgrades_module.fetch_fb_watchlist_pages(
                    fb_gql_module, build_item, parse_timestamp,
                    serper_search_fn=_fb_search_serper_direct,
                    health_ok_fn=health_ok, health_fail_fn=health_fail, force=False,
                )
                if fb_pg_items:
                    ingest_items(fb_pg_items)
            except Exception as e_fp:
                log.debug("FB pages bg skip: %s", e_fp)

            # Demand-driven "Hot Divisions" warming: keep recently opened divisions warm in background!
            global _HOT_DIV_TURN
            hot_divs = [
                dk for dk, ts_v in sorted(LAST_DIVISION_VIEWED.items(), key=lambda x: x[1], reverse=True)
                if (time.time() - ts_v) <= 3600
            ]
            if hot_divs:
                pick_div = hot_divs[_HOT_DIV_TURN % len(hot_divs)]
                _HOT_DIV_TURN += 1
                try:
                    await _run_division_refresh_core(pick_div, None, force=False)
                except Exception as e:
                    log.debug("Hot division warm(%s) skip: %s", pick_div, e)

            try:
                await INTEL_OS.sync_political_ads(force=False)
                await INTEL_OS.run_autonomous_pipeline(force=False)
            except Exception as e_osbg:
                log.debug("IntelOS bg pipeline skip: %s", e_osbg)
            LAST_BG_COLLECT_TS = time.time()
            if GSHEET_WEBHOOK_URL and GSHEET_PENDING:
                await flush_gsheet_queue(batch_size=150)
            await save_state(include_heavy=True)
        except Exception as e:
            log.warning("bg collector: %s", e)
        NEXT_BG_COLLECT_TS = time.time() + BG_COLLECT_INTERVAL
        await asyncio.sleep(BG_COLLECT_INTERVAL)




DIV_AUTO_INTERVAL = max(300, int(os.getenv("DIV_AUTO_SECONDS", "1200")))  # Every 20 minutes!


async def all_divisions_20m_collector_loop():
    """
    Runs automatically every 20 minutes across ALL 7 Rajasthan Divisions so every division
    has fresh Web News, Papers, Crawler News, YouTube & FB ready for both Division View AND Heatmap!
    """
    await asyncio.sleep(35)
    while True:
        try:
            all_divs = list(RAJASTHAN_DIVISIONS.keys())
            for dk in all_divs:
                try:
                    en_dt, hi_dt = division_district_aliases(dk)
                    tasks_d: List[Awaitable[Any]] = [
                        asyncio.wait_for(get_division_web_news(dk, None, force=True), timeout=14.0),
                        asyncio.wait_for(get_division_papers(dk, None, force=True), timeout=14.0),
                        asyncio.wait_for(get_division_youtube(dk, None, force=False), timeout=10.0),
                        asyncio.wait_for(
                            crawl_module.scrape_division_live_internet_news(
                                dk, en_dt, hi_dt, _sem_get, _sem_post,
                                force=True, build_item_fn=build_item, health_ok_fn=health_ok,
                            ),
                            timeout=12.0,
                        ),
                        asyncio.wait_for(get_division_fb(dk, force=False), timeout=10.0),
                    ]
                    res_d = await asyncio.gather(*tasks_d, return_exceptions=True)
                    batch_m: List[Dict[str, Any]] = []
                    for r_item in res_d:
                        if isinstance(r_item, list):
                            batch_m.extend(r_item)
                    if batch_m:
                        ingest_items(batch_m)
                        prev_lg = DIVISION_LAST_GOOD_CACHE.get(dk) or {"ts": 0.0, "x": [], "media": []}
                        lg_m_map = {it["id"]: it for it in (prev_lg.get("media") or []) if isinstance(it, dict) and it.get("id")}
                        for it in batch_m:
                            if it.get("id"):
                                lg_m_map[it["id"]] = it
                        cut_48 = time.time() - 48 * 3600
                        merged_m = sorted([v for v in lg_m_map.values() if float(v.get("ts", 0)) >= cut_48], key=lambda x: float(x.get("ts", 0)), reverse=True)[:260]
                        DIVISION_LAST_GOOD_CACHE[dk] = {"ts": time.time(), "x": prev_lg.get("x") or [], "media": merged_m}
                        for k_del in [k for k in list(FEED_PAYLOAD_CACHE.keys()) if f":{dk}:" in k or ":ALL:" in k]:
                            FEED_PAYLOAD_CACHE.pop(k_del, None)
                    log.info("20m Div Auto-Collector [%s]: +%d fresh items", dk, len(batch_m))
                except Exception as e_div:
                    log.debug("20m Div Auto-Collector [%s] skip: %s", dk, e_div)
                # Gentle 6s stagger between divisions so Render HTTP pools stay smooth
                await asyncio.sleep(6)
            if GSHEET_WEBHOOK_URL and GSHEET_PENDING:
                await flush_gsheet_queue(batch_size=150)
        except Exception as e:
            log.warning("all_divisions_20m_collector_loop: %s", e)
        await asyncio.sleep(DIV_AUTO_INTERVAL)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global HTTP, HTTP_CORE, X_CALL_LOCK, SEM_CORE, SEM_HTTP, SEM_NEWS, SEM_YT, SEM_GSHEET
    X_CALL_LOCK = asyncio.Lock()
    SEM_CORE = asyncio.Semaphore(32)
    SEM_HTTP = asyncio.Semaphore(14)
    SEM_NEWS = asyncio.Semaphore(8)
    SEM_YT = asyncio.Semaphore(5)
    SEM_GSHEET = asyncio.Semaphore(3)
    HTTP_CORE = httpx.AsyncClient(
        timeout=httpx.Timeout(22.0, connect=6.0, pool=15.0),
        limits=httpx.Limits(max_connections=80, max_keepalive_connections=30, keepalive_expiry=30.0),
        follow_redirects=True,
    )
    HTTP = httpx.AsyncClient(
        timeout=httpx.Timeout(12.0, connect=5.0, pool=12.0),
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=20, keepalive_expiry=15.0),
        follow_redirects=True,
    )
    INTEL_OS_STORE.bind(
        upstash_url=UPSTASH_URL,
        upstash_token=UPSTASH_TOKEN,
        sem_post=_sem_post,
        kv_get_checked=_kv_get_key_checked,
        kv_pipeline=_kv_pipeline,
        state_dir=STATE_DIR,
    )
    INTEL_OS.bind_runtime(
        get_live_items=lambda hrs: (all_recent_tweets(time.time(), hours_back=hrs) + all_recent_media(time.time(), hours_back=hrs) + list(MANUAL_STORE.values())),
        get_day_stores=lambda: DAY_STORES,
        get_meta_ads=get_meta_political_ads,
        fetch_sheet_rollup=lambda days, rebuild: _fetch_sheet_rollup_raw(days=days, rebuild=rebuild),
        call_ai=_call_ai,
        parse_ai_json=_parse_ai_json,
        live_web_search=_live_web_search_for_ai,
        ai_cache=AI_SHARED_CACHE,
        sem_get=_sem_get,
        sem_post=_sem_post,
        gemini_key=GEMINI_API_KEY,
        gemini_model=GEMINI_MODEL_FAST,
    )
    await load_state()
    await INTEL_OS_STORE.load()
    try:
        boot_items = all_recent_tweets(time.time(), hours_back=48) + all_recent_media(time.time(), hours_back=48)
        if boot_items:
            INTEL_OS.on_items_ingested(boot_items)
    except Exception:
        pass
    save_task = asyncio.create_task(autosave_loop())
    gsheet_task = asyncio.create_task(gsheet_sync_loop())
    collect_task = asyncio.create_task(background_collector_loop())
    div_20m_task = asyncio.create_task(all_divisions_20m_collector_loop())
    yield
    save_task.cancel()
    gsheet_task.cancel()
    collect_task.cancel()
    div_20m_task.cancel()
    if GSHEET_WEBHOOK_URL and GSHEET_PENDING:
        try:
            await asyncio.wait_for(flush_gsheet_queue(batch_size=250), timeout=12)
        except Exception:
            pass
    await save_state(force=True)
    try:
        await INTEL_OS_STORE.save(force=True)
    except Exception:
        pass
    await HTTP.aclose()
    if HTTP_CORE is not None:
        await HTTP_CORE.aclose()


class RateLimitMiddleware:
    """Fast pure-ASGI sliding-window rate limiter (NAT-safe: keys authenticated users by token, guests by IP)."""
    def __init__(self, asgi_app):
        self.app = asgi_app
        self.hits: Dict[str, List[float]] = {}
        self.last_gc = time.time()

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path") or ""
        if not path.startswith("/api/") or path == "/api/ping":
            await self.app(scope, receive, send)
            return

        headers = {k.decode("latin1").lower(): v.decode("latin1") for k, v in (scope.get("headers") or [])}
        tok = (headers.get("x-session-token") or headers.get("x-clip-token") or "").strip()
        direct_host = scope.get("client")[0] if scope.get("client") else "unknown"
        ip = _extract_trusted_ip(headers.get("x-forwarded-for") or "", direct_host)

        if path.startswith("/api/auth/"):
            bucket, limit, win = f"auth:{ip}", 25, 60.0
        elif path.endswith(".xlsx") or path == "/api/admin/x-pool/test":
            bucket, limit, win = f"heavy:{tok[:16] if tok else ip}", 12, 60.0
        else:
            bucket, limit, win = f"api:{tok[:16] if tok else ip}", 90, 60.0

        now = time.time()
        if now - self.last_gc > 180:
            self.last_gc = now
            for k in list(self.hits):
                if not self.hits[k] or now - self.hits[k][-1] > 120:
                    self.hits.pop(k, None)

        # Distributed atomic Redis rate limit for auth & heavy export endpoints (multi-worker safe)
        if (bucket.startswith("auth:") or bucket.startswith("heavy:")) and INTEL_OS_STORE.has_redis:
            cnt_dist = await INTEL_OS_STORE.atomic_incr_window(OS_RL_PREFIX + bucket, int(win))
            if cnt_dist > limit:
                retry_s = int(win)
                body = _json_dumps_bytes({"detail": f"Too many requests. Please retry after {retry_s} second(s)."})
                await send({
                    "type": "http.response.start",
                    "status": 429,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"retry-after", str(retry_s).encode("ascii")),
                        (b"content-length", str(len(body)).encode("ascii")),
                    ],
                })
                await send({"type": "http.response.body", "body": body})
                return

        arr = [t for t in self.hits.get(bucket, []) if now - t < win]
        if len(arr) >= limit:
            retry_s = max(1, int(win - (now - arr[0])))
            body = _json_dumps_bytes({"detail": f"Too many requests. Please retry after {retry_s} second(s)."})
            await send({
                "type": "http.response.start",
                "status": 429,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"retry-after", str(retry_s).encode("ascii")),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            })
            await send({"type": "http.response.body", "body": body})
            return

        arr.append(now)
        self.hits[bucket] = arr
        await self.app(scope, receive, send)


class StealthSecurityMiddleware:
    """Removes server/framework headers and applies hardened anti-sniffing HTTP security headers."""
    def __init__(self, asgi_app):
        self.app = asgi_app

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path") or ""

        async def send_wrapper(message):
            if message.get("type") == "http.response.start":
                raw_hdrs = message.get("headers") or []
                clean_hdrs = [
                    (k, v) for (k, v) in raw_hdrs
                    if k.lower() not in (b"server", b"x-powered-by")
                ]
                clean_hdrs.extend([
                    (b"server", b"edge"),
                    (b"x-content-type-options", b"nosniff"),
                    (b"x-frame-options", b"SAMEORIGIN"),
                    (b"referrer-policy", b"strict-origin-when-cross-origin"),
                    (b"permissions-policy", b"camera=(), microphone=(), geolocation=()"),
                ])
                if path == "/" or path.startswith("/api/"):
                    has_cc = any(k.lower() == b"cache-control" for (k, _) in clean_hdrs)
                    if not has_cc:
                        clean_hdrs.append((b"cache-control", b"no-store, no-cache, must-revalidate, max-age=0"))
                message["headers"] = clean_hdrs
            await send(message)

        await self.app(scope, receive, send_wrapper)


app = FastAPI(
    title="Portal",
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
    lifespan=lifespan,
    default_response_class=FastJSONResponse,
)
app.add_middleware(StealthSecurityMiddleware)
app.add_middleware(GZipMiddleware, minimum_size=1000)
app.add_middleware(RateLimitMiddleware)
_raw_origins = [o.strip().rstrip("/") for o in os.getenv("ALLOWED_ORIGINS", "").split(",") if o.strip()]
_default_origins = [
    "http://localhost:8000", "http://127.0.0.1:8000", "http://localhost:3000",
    "https://ciuwatch.onrender.com", "https://ciuwatch.vercel.app",
]
_cors_origins = _raw_origins if _raw_origins else _default_origins
_cors_regex = None if _raw_origins else r"^https://[a-z0-9-]+\.(?:onrender\.com|vercel\.app)$|^chrome-extension://[a-z0-9]+$"
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_origin_regex=_cors_regex,
    allow_credentials=False,
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "X-Session-Token", "X-Clip-Token", "Authorization"],
)


# ============================================================================
# AUTH DEPENDENCIES (Per-User Session Token + Hidden Admin Gate)
# ============================================================================
async def require_user(
    request: Request,
    x_session_token: str = Header(default=""),
) -> Dict[str, Any]:
    tok = (x_session_token or "").strip()
    if not tok:
        raise HTTPException(status_code=401, detail="login_required")
    now_chk = time.time()
    sess = SESSIONS_DB.get(tok)
    # Multi-instance & restart-proof: hydrate session directly from Redis if absent locally!
    if not sess and UPSTASH_URL and UPSTASH_TOKEN:
        sess = await _redis_sess_get(tok)
        if sess:
            SESSIONS_DB[tok] = sess
    if not sess or sess.get("expires_at", 0) < now_chk:
        SESSIONS_DB.pop(tok, None)
        _queue_sess_del(tok)
        raise HTTPException(status_code=401, detail="session_expired")
    em = sess["email"]
    user = USERS_DB.get(em)
    if not user and UPSTASH_URL and UPSTASH_TOKEN:
        # Another worker may have registered this user -> refresh auth registry once
        raw_a = await _kv_get_key(AUTH_KEY)
        if raw_a:
            try:
                a_obj = _json_loads(raw_a)
                USERS_DB.update(a_obj.get("users") or {})
                DEPT_ACCOUNTS_DB.update(a_obj.get("dept_accounts") or {})
                DYNAMIC_ADMINS_DB.update(a_obj.get("dynamic_admins") or {})
                user = USERS_DB.get(em)
            except Exception:
                pass
    if not user:
        raise HTTPException(status_code=401, detail="user_not_found")
    revoked_before = float(user.get("revoked_before", 0.0) or 0.0)
    if revoked_before > 0.0 and float(sess.get("created_at", 0.0) or 0.0) < revoked_before:
        SESSIONS_DB.pop(tok, None)
        _queue_sess_del(tok)
        schedule_save(2.0)
        raise HTTPException(status_code=401, detail="session_expired")
    dept_rec = DEPT_ACCOUNTS_DB.get(em)
    if user.get("blocked") or (dept_rec and dept_rec.get("disabled")):
        SESSIONS_DB.pop(tok, None)
        _queue_sess_del(tok)
        schedule_save(2.0)
        raise HTTPException(status_code=403, detail="account_blocked")
    now_ts = time.time()
    if dept_rec:
        smap = _prune_dept_session_map(dept_rec, now_ts)
        sid = hid(tok)
        if sess.get("tracked_dept"):
            if sid not in smap:
                SESSIONS_DB.pop(tok, None)
                _queue_sess_del(tok)
                schedule_save(2.0)
                raise HTTPException(status_code=401, detail="session_expired")
            smap[sid]["seen"] = now_ts
        elif sid not in smap:
            # Auto-enroll legacy pre-upgrade dept session into persisted map so restarts count it too!
            smap[sid] = {
                "exp": float(sess.get("expires_at", now_ts + SESSION_TTL_SECONDS)),
                "cid": str(sess.get("client_id") or "")[:64],
                "op": str(sess.get("operator_name") or "")[:60],
                "seen": now_ts,
            }
            sess["tracked_dept"] = True
            mark_auth_dirty(urgent=False)
    user["last_active"] = now_ts
    sess["last_seen"] = now_ts
    is_shared = bool(dept_rec or user.get("is_shared_dept"))
    is_super = is_super_admin_email(em)
    is_adm = is_admin_email(em)
    op_name = clean_text(str(sess.get("operator_name") or ""))[:60]
    disp_name = f"{op_name} ({user.get('name', em)})" if (is_shared and op_name) else (op_name or user.get("name", em))
    return {
        "email": em, "name": disp_name, "base_name": user.get("name", em),
        "operator_name": op_name, "role": user.get("role", ""),
        "is_admin": is_adm, "is_super_admin": is_super, "is_shared_dept": is_shared,
        "account_type": "super_admin" if is_super else ("admin" if is_adm else ("department" if is_shared else "team_otp")),
        "session_id": hid(tok),
        "token": tok, "ip": client_ip(request), "device": parse_device(request.headers.get("user-agent", "")),
    }


async def require_admin(user: Dict[str, Any] = Depends(require_user)) -> Dict[str, Any]:
    if not user.get("is_admin"):
        # Return 404 so non-admins cannot even discover hidden admin endpoints
        raise HTTPException(status_code=404, detail="Not Found")
    return user


async def require_super_admin(user: Dict[str, Any] = Depends(require_admin)) -> Dict[str, Any]:
    if not user.get("is_super_admin"):
        raise HTTPException(status_code=403, detail="This action is restricted to the Primary Super Admin.")
    return user


# ---- Auth Endpoints ----
class RequestOtpReq(BaseModel):
    email: str
    name: str = ""
    role: str = ""


class VerifyOtpReq(BaseModel):
    email: str
    otp: str
    name: str = ""
    role: str = ""


class PasswordLoginReq(BaseModel):
    identifier: str
    password: str
    operator_name: str = ""
    client_id: str = ""


def _issue_session(em: str, name: str, role: str, account_type: str, ip: str, dev: str, event_name: str, detail: str, client_id: str = "", operator_name: str = "") -> Dict[str, Any]:
    now = time.time()
    is_shared = (account_type == "department")
    op_clean = clean_text(operator_name)[:60]
    u = USERS_DB.get(em)
    if not u:
        USERS_DB[em] = {
            "email": em, "name": name, "role": role, "account_type": account_type, "is_shared_dept": is_shared,
            "created_at": now, "last_login": now, "last_active": now,
            "login_count": 1, "total_active_seconds": 0, "active_seconds_by_day": {},
            "last_ip": ip, "last_device": dev, "ips": [ip], "devices": [dev],
            "counts": {}, "day_counts": {}, "keywords": [], "watchlist": [],
            "clip_token": secrets.token_urlsafe(24), "blocked": False,
        }
        u = USERS_DB[em]
    else:
        u["name"] = name or u.get("name", em)
        if role:
            u["role"] = role
        u["account_type"] = account_type
        u["is_shared_dept"] = is_shared
        u["blocked"] = False
        u["last_login"] = now
        u["last_active"] = now
        u["login_count"] = int(u.get("login_count", 0)) + 1
        if not u.get("clip_token"):
            u["clip_token"] = secrets.token_urlsafe(24)

    tok = secrets.token_urlsafe(32)
    sess_rec = {
        "email": em, "created_at": now, "last_seen": now, "expires_at": now + SESSION_TTL_SECONDS,
        "ip": ip, "device": dev, "client_id": (client_id or "")[:64], "operator_name": op_clean,
    }
    if is_shared and em in DEPT_ACCOUNTS_DB:
        sess_rec["tracked_dept"] = True
        smap = _prune_dept_session_map(DEPT_ACCOUNTS_DB[em], now)
        smap[hid(tok)] = {
            "exp": sess_rec["expires_at"],
            "cid": (client_id or "")[:64],
            "op": op_clean,
            "seen": now,
        }
    SESSIONS_DB[tok] = sess_rec
    _queue_sess_put(tok, sess_rec)
    if len(SESSIONS_DB) > 1200:
        for old_t in sorted(SESSIONS_DB, key=lambda x: SESSIONS_DB[x].get("created_at", 0))[:250]:
            SESSIONS_DB.pop(old_t, None)

    disp_name = f"{op_clean} ({u['name']})" if (is_shared and op_clean) else (op_clean or u["name"])
    record_user_event(em, event_name, detail, ip=ip, device=dev, actor_name=disp_name)
    mark_auth_dirty()
    schedule_save(2.0)
    return {
        "token": tok,
        "user": {
            "email": em, "name": disp_name, "base_name": u["name"], "operator_name": op_clean,
            "role": u.get("role", ""),
            "is_admin": is_admin_email(em),
            "is_super_admin": is_super_admin_email(em),
            "is_shared_dept": is_shared,
            "account_type": account_type,
            "session_id": hid(tok),
            "keywords": [] if is_shared else list(u.get("keywords") or []),
            "clip_token": u.get("clip_token", ""),
        },
        "hidden_tabs": _get_effective_hidden_tabs(em),
    }


@app.post("/api/auth/login-password")
async def auth_login_password(req: PasswordLoginReq, request: Request):
    ident = (req.identifier or "").strip().lower()
    pwd = (req.password or "").strip()
    cid = re.sub(r"[^a-zA-Z0-9_-]+", "", (req.client_id or "").strip())[:64]
    if not ident or not pwd:
        raise HTTPException(400, "Please enter both Login ID and Password.")
    ip = client_ip(request)
    dev = parse_device(request.headers.get("user-agent", ""))
    _check_pwd_rate_limit(ip, ident)

    # 1. Super Admin & Co-Admin Direct Password Login (Zero OTP!)
    if is_admin_email(ident):
        dyn = DYNAMIC_ADMINS_DB.get(ident) or {}
        has_personal_pwd = bool(dyn.get("pwd_hash") and dyn.get("pwd_salt"))
        ok_personal = has_personal_pwd and _verify_pwd(pwd, dyn["pwd_salt"], dyn["pwd_hash"])
        ok_global = bool(ADMIN_PASSWORD) and secrets.compare_digest(pwd, ADMIN_PASSWORD)
        if not has_personal_pwd and not ADMIN_PASSWORD:
            raise HTTPException(503, "Admin password login is not configured. Please set ADMIN_PASSWORD in Render Environment settings.")
        if not (ok_personal or ok_global):
            _record_pwd_fail(ip, ident)
            raise HTTPException(401, "Invalid administrator password.")
        _clear_pwd_fail(ip, ident)
        u_prev = USERS_DB.get(ident) or {}
        is_sup = is_super_admin_email(ident)
        adm_name = dyn.get("name") or u_prev.get("name") or ident.split("@")[0].replace(".", " ").title()
        adm_role = "Super Admin" if is_sup else (u_prev.get("role") or "Co-Admin")
        res = _issue_session(ident, adm_name, adm_role, "super_admin" if is_sup else "admin", ip, dev, "ADMIN_LOGIN", f"Direct {'Super ' if is_sup else ''}Admin login ({dev})", client_id=cid)
        now = time.time()
        res["online_count"] = sum(1 for u in USERS_DB.values() if not u.get("blocked") and now - u.get("last_active", 0) <= 150)
        res["x_pool"] = get_x_pool_report()
        res["fb_pool"] = fb_gql_module.get_fb_pool_report()
        res["crawl_status"] = crawl_module.get_crawl_status()
        return res

    # 2. Shared Department Account Login (Single ID + Password + Strict Max Concurrent Users Limit!)
    dept = DEPT_ACCOUNTS_DB.get(ident)
    if dept:
        if dept.get("disabled"):
            raise HTTPException(403, "This Department account has been disabled by the administrator.")
        if not _verify_pwd(pwd, dept.get("pwd_salt", ""), dept.get("pwd_hash", "")):
            _record_pwd_fail(ip, ident)
            raise HTTPException(401, "Invalid Login ID or Password.")
        _clear_pwd_fail(ip, ident)

        # Enforce per-Department concurrent user/device limit!
        now = time.time()
        # Clean expired sessions first
        for tk in [k for k, v in SESSIONS_DB.items() if v.get("expires_at", 0) <= now]:
            SESSIONS_DB.pop(tk, None)
        op_name = clean_text(req.operator_name)[:60]
        if len(op_name) < 2:
            raise HTTPException(400, "NEED_OPERATOR_NAME: Please enter your full name in the 'Your Name' field to sign in with a Department ID.")

        # Clean expired sessions (both RAM and persisted dept active_session_map!)
        now = time.time()
        for tk in [k for k, v in SESSIONS_DB.items() if v.get("expires_at", 0) <= now]:
            SESSIONS_DB.pop(tk, None)
        smap = _prune_dept_session_map(dept, now)
        # Replace old session ONLY if the exact same person on the exact same browser logs in again
        if cid:
            for tk in [
                k for k, v in SESSIONS_DB.items()
                if v.get("email") == ident and v.get("client_id") == cid and (v.get("operator_name") or "").lower() == op_name.lower()
            ]:
                SESSIONS_DB.pop(tk, None)
                _queue_sess_del(tk)
                smap.pop(hid(tk), None)
            for sid in [
                k for k, v in smap.items()
                if v.get("cid") == cid and (v.get("op") or "").lower() == op_name.lower()
            ]:
                smap.pop(sid, None)

        ram_sids = {hid(k) for k, v in SESSIONS_DB.items() if v.get("email") == ident and v.get("expires_at", 0) > now}
        active_count = len(ram_sids | set(smap.keys()))
        max_u = int(dept.get("max_users", 0) or 0)
        if max_u > 0 and active_count >= max_u:
            record_user_event(ident, "LIMIT_BLOCKED", f"Blocked login for {op_name} ({active_count}/{max_u} active) from {dev} ({ip})", ip=ip, device=dev, actor_name=op_name)
            raise HTTPException(
                403,
                f"Concurrent device limit reached ({active_count}/{max_u} active sessions). Please sign out from another device or contact your administrator to increase the limit.",
            )

        return _issue_session(
            ident, dept.get("name") or ident, dept.get("notes") or "Department Desk",
            "department", ip, dev, "DEPT_LOGIN", f"{op_name} signed in ({active_count + 1}/{max_u if max_u > 0 else '∞'} · {dev})",
            client_id=cid, operator_name=op_name,
        )

    _record_pwd_fail(ip, ident)
    raise HTTPException(401, "Invalid Login ID or Password. Please verify your credentials and try again.")


@app.post("/api/auth/request-otp")
async def auth_request_otp(req: RequestOtpReq, request: Request):
    if not AUTH_SETTINGS.get("otp_login_enabled", False):
        raise HTTPException(403, "Email OTP login is currently disabled by the administrator. Please sign in using your ID and Password.")
    em = (req.email or "").strip().lower()
    if em in DEPT_ACCOUNTS_DB:
        return {"status": "use_password", "message": "This is a Department account. Please sign in directly using the ID & Password tab."}
    if is_admin_email(em) and ADMIN_PASSWORD:
        return {"status": "use_password", "message": "Administrator accounts sign in directly using the ID & Password tab."}
    if not _EMAIL_RX.match(em):
        raise HTTPException(400, "Please enter a valid email address.")
    if ALLOWED_DOMAINS:
        dom = em.split("@", 1)[1]
        if dom not in ALLOWED_DOMAINS and not is_admin_email(em):
            raise HTTPException(403, "This email domain is not authorized for access.")

    existing = USERS_DB.get(em)
    if existing and existing.get("blocked"):
        raise HTTPException(403, "Your account has been disabled by the administrator.")

    name = clean_text(req.name)[:60]
    role = clean_text(req.role)[:50]
    if not existing and len(name) < 2:
        return {"status": "need_name", "message": "Please enter your full name to register your account."}

    now = time.time()
    rec = OTP_STORE.get(em)
    if rec:
        if now - rec.get("last_sent", 0) < 30:
            wait = int(30 - (now - rec["last_sent"]))
            raise HTTPException(429, f"Please wait {wait} second(s) before requesting a new OTP.")
        if now - rec.get("hour_start", 0) < 3600 and rec.get("hour_count", 0) >= 8:
            raise HTTPException(429, "Hourly OTP limit reached. Please try again later.")

    otp = f"{secrets.randbelow(900000) + 100000}"
    salt = secrets.token_hex(8)
    provider = await send_otp_email(em, otp, name or (existing.get("name", "") if existing else ""))

    hour_start = rec["hour_start"] if (rec and now - rec.get("hour_start", 0) < 3600) else now
    hour_count = (rec["hour_count"] + 1) if (rec and now - rec.get("hour_start", 0) < 3600) else 1
    OTP_STORE[em] = {
        "hash": _otp_hash(otp, salt), "salt": salt, "expires": now + 300,
        "attempts": 0, "last_sent": now, "hour_start": hour_start, "hour_count": hour_count,
        "name": name or (existing.get("name", "") if existing else ""),
        "role": role or (existing.get("role", "") if existing else ""),
    }
    return {
        "status": "sent",
        "existing_user": bool(existing),
        "provider": provider,
        "message": f"A 6-digit verification code has been sent to {em}. Please check your Inbox or Spam folder.",
    }


@app.post("/api/auth/verify-otp")
async def auth_verify_otp(req: VerifyOtpReq, request: Request):
    if not AUTH_SETTINGS.get("otp_login_enabled", False):
        raise HTTPException(403, "Email OTP login is currently disabled by the administrator. Please sign in using your ID and Password.")
    em = (req.email or "").strip().lower()
    otp = re.sub(r"\D+", "", req.otp or "")
    if not _EMAIL_RX.match(em) or len(otp) != 6:
        raise HTTPException(400, "Please enter a valid 6-digit verification code.")

    rec = OTP_STORE.get(em)
    now = time.time()
    if not rec or now > rec.get("expires", 0):
        OTP_STORE.pop(em, None)
        raise HTTPException(400, "The verification code has expired. Please request a new OTP.")
    if rec.get("attempts", 0) >= 5:
        OTP_STORE.pop(em, None)
        raise HTTPException(429, "Too many incorrect attempts. Please request a new OTP.")

    if not secrets.compare_digest(_otp_hash(otp, rec["salt"]), rec["hash"]):
        rec["attempts"] = int(rec.get("attempts", 0)) + 1
        left = max(0, 5 - rec["attempts"])
        raise HTTPException(400, f"Invalid OTP ({left} attempt(s) remaining).")

    OTP_STORE.pop(em, None)
    ip = client_ip(request)
    dev = parse_device(request.headers.get("user-agent", ""))
    is_new = em not in USERS_DB
    u = USERS_DB.get(em)
    if u and u.get("blocked"):
        raise HTTPException(403, "Your account is currently disabled.")

    final_name = clean_text(req.name)[:60] or rec.get("name") or (u.get("name") if u else em.split("@")[0])
    final_role = clean_text(req.role)[:50] or rec.get("role") or (u.get("role") if u else "")

    if is_new:
        USERS_DB[em] = {
            "email": em, "name": final_name, "role": final_role,
            "created_at": now, "last_login": now, "last_active": now,
            "login_count": 1, "total_active_seconds": 0, "active_seconds_by_day": {},
            "last_ip": ip, "last_device": dev, "ips": [ip], "devices": [dev],
            "counts": {}, "day_counts": {}, "keywords": [], "watchlist": [], "clip_token": secrets.token_urlsafe(24), "blocked": False,
        }
    else:
        u["name"] = final_name
        if final_role:
            u["role"] = final_role
        u["last_login"] = now
        u["last_active"] = now
        u["login_count"] = int(u.get("login_count", 0)) + 1

    tok = secrets.token_urlsafe(32)
    sess_rec = {"email": em, "created_at": now, "last_seen": now, "expires_at": now + SESSION_TTL_SECONDS, "ip": ip, "device": dev}
    SESSIONS_DB[tok] = sess_rec
    _queue_sess_put(tok, sess_rec)
    if len(SESSIONS_DB) > 1000:
        for old_t in sorted(SESSIONS_DB, key=lambda x: SESSIONS_DB[x].get("created_at", 0))[:200]:
            SESSIONS_DB.pop(old_t, None)

    record_user_event(em, "SIGNUP" if is_new else "LOGIN", f"{'New account created' if is_new else 'OTP verified login'} ({dev})", ip=ip, device=dev)
    schedule_save(2.0)
    u_obj = USERS_DB.get(em) or {}
    if u_obj and not u_obj.get("clip_token"):
        u_obj["clip_token"] = secrets.token_urlsafe(24)
        mark_auth_dirty()
    return {
        "token": tok,
        "user": {
            "email": em, "name": final_name, "role": final_role,
            "is_admin": is_admin_email(em),
            "is_super_admin": is_super_admin_email(em),
            "keywords": list(u_obj.get("keywords") or []),
            "clip_token": u_obj.get("clip_token", ""),
        },
        "hidden_tabs": _get_effective_hidden_tabs(em),
    }


@app.get("/api/auth/me")
async def auth_me(user: Dict[str, Any] = Depends(require_user)):
    u_rec = USERS_DB.get(user["email"]) or {}
    if u_rec and not u_rec.get("clip_token"):
        u_rec["clip_token"] = secrets.token_urlsafe(24)
        mark_auth_dirty()
        schedule_save()
    out: Dict[str, Any] = {
        "authenticated": True,
        "user": {
            "email": user["email"], "name": user["name"], "role": user["role"],
            "is_admin": user["is_admin"],
            "is_super_admin": bool(user.get("is_super_admin")),
            "is_shared_dept": bool(user.get("is_shared_dept")),
            "account_type": user.get("account_type", "team_otp"),
            "operator_name": user.get("operator_name", ""),
            "session_id": user.get("session_id", ""),
            "keywords": [] if user.get("is_shared_dept") else list(u_rec.get("keywords") or []),
            "clip_token": u_rec.get("clip_token", ""),
        },
        "hidden_tabs": _get_effective_hidden_tabs(user),
        "global_hidden_tabs": list(AUTH_SETTINGS.get("hidden_tabs") or []) if user.get("is_admin") else [],
    }
    if user["is_admin"]:
        now = time.time()
        out["online_count"] = sum(1 for u in USERS_DB.values() if not u.get("blocked") and now - u.get("last_active", 0) <= 150)
        out["x_pool"] = get_x_pool_report()
        out["fb_pool"] = fb_gql_module.get_fb_pool_report()
        out["crawl_status"] = crawl_module.get_crawl_status()
        out["ai_status"] = get_ai_providers_status()
    return out


@app.post("/api/auth/logout")
async def auth_logout(user: Dict[str, Any] = Depends(require_user)):
    tok = user["token"]
    em = user["email"]
    SESSIONS_DB.pop(tok, None)
    _queue_sess_del(tok)
    if em in DEPT_ACCOUNTS_DB:
        smap = _prune_dept_session_map(DEPT_ACCOUNTS_DB[em])
        if smap.pop(hid(tok), None) is not None:
            mark_auth_dirty(urgent=True)
    record_user_event(em, "LOGOUT", "User logged out", ip=user["ip"], device=user["device"], actor_name=user["name"])
    schedule_save(2.0)
    return {"ok": True}


class UserKeywordsReq(BaseModel):
    keywords: List[str] = []


@app.post("/api/user/keywords")
async def save_user_keywords(req: UserKeywordsReq, user: Dict[str, Any] = Depends(require_user)):
    u = USERS_DB.get(user["email"])
    if not u:
        raise HTTPException(401, "user_not_found")
    cleaned = sanitize_keywords(",".join(req.keywords or []))
    if user.get("is_shared_dept"):
        return {"ok": True, "keywords": cleaned[:10], "local_only": True}
    u["keywords"] = cleaned[:10]
    mark_auth_dirty()
    schedule_save()
    return {"ok": True, "keywords": u["keywords"]}


# ---- Silent Activity Sync Endpoint (Neutral route name) ----
class SyncEvent(BaseModel):
    type: str
    detail: str = ""


class SyncReq(BaseModel):
    heartbeat: bool = False
    active_sec: int = 0
    events: List[SyncEvent] = []


@app.post("/api/sync")
async def sync_ui_state(req: SyncReq, user: Dict[str, Any] = Depends(require_user)):
    em = user["email"]
    u = USERS_DB.get(em)
    if not u:
        return {"ok": True}
    now = time.time()
    today_str = datetime.fromtimestamp(now, tz=IST).strftime("%Y-%m-%d")
    u["last_active"] = now
    u["last_ip"] = user["ip"]
    u["last_device"] = user["device"]

    if req.heartbeat and req.active_sec > 0:
        inc = min(90, max(5, int(req.active_sec)))
        u["total_active_seconds"] = int(u.get("total_active_seconds", 0)) + inc
        by_day = u.setdefault("active_seconds_by_day", {})
        by_day[today_str] = int(by_day.get(today_str, 0)) + inc
        if len(by_day) > AUDIT_RETENTION_DAYS + 2:
            for old_d in sorted(by_day.keys())[:len(by_day) - (AUDIT_RETENTION_DAYS + 2)]:
                by_day.pop(old_d, None)
        mark_auth_dirty(urgent=False)

    allowed_types = {"SEARCH", "FILTER", "TAB_VIEW", "LINK_OPEN", "EXPORT", "PAUSE_RESUME", "LEADER_VIEW", "BRIEF_COPY", "DATE_VIEW", "WATCHLIST", "TRENDING", "TOP_NEWS", "FB_CLIP", "FB_SEARCH", "AI_SEARCH", "AI_EXPLAIN", "AI_HEATMAP", "DIVISION_VIEW"}
    for ev in (req.events or [])[:25]:
        et = (ev.type or "").upper().strip()
        if et in allowed_types:
            record_user_event(em, et, ev.detail, ip=user["ip"], device=user["device"], actor_name=user["name"])

    out: Dict[str, Any] = {"ok": True}
    if user["is_admin"]:
        out["online_count"] = sum(1 for usr in USERS_DB.values() if not usr.get("blocked") and now - usr.get("last_active", 0) <= 150)
        out["x_pool"] = get_x_pool_report()
        out["fb_pool"] = fb_gql_module.get_fb_pool_report()
        out["crawl_status"] = crawl_module.get_crawl_status()
        out["ai_status"] = get_ai_providers_status()
    return out


# ============================================================================
# HIDDEN ADMIN REPORT & MULTI-SHEET EXCEL EXPORT ENDPOINTS
# ============================================================================
def _fmt_ist(ts: float) -> str:
    if not ts:
        return "-"
    return datetime.fromtimestamp(float(ts), tz=IST).strftime("%d %b %Y, %I:%M %p")


def _build_admin_dataset(
    target_date: str,
    filter_email: str = "",
    filter_action: str = "",
    scope: str = "day",
    q: str = "",
    sort_dir: str = "desc",
    limit: int = 800,
    viewer_email: str = "",
    viewer_is_super: bool = True,
) -> Dict[str, Any]:
    now = time.time()
    sc = (scope or "day").strip().lower()
    if sc == "all":
        logs_pool: List[Dict[str, Any]] = []
        for d_k in sorted(AUDIT_LOGS.keys(), reverse=True):
            logs_pool.extend(AUDIT_LOGS.get(d_k, []))
    else:
        logs_pool = list(AUDIT_LOGS.get(target_date, []))

    fe = filter_email.strip().lower()
    fa = filter_action.strip().upper()
    fq = clean_text(q).lower()

    sess_by_user = _active_sessions_by_user()
    # Active operators per dept account
    dept_operators: Dict[str, List[str]] = {}
    for s in SESSIONS_DB.values():
        if s.get("expires_at", 0) > now and s.get("operator_name"):
            dept_operators.setdefault(s.get("email", ""), []).append(s["operator_name"])

    users_rows = []
    online_now = active_today = blocked_cnt = 0
    for em, u in USERS_DB.items():
        is_online = (not u.get("blocked")) and (now - float(u.get("last_active", 0)) <= 150)
        sec_today = int((u.get("active_seconds_by_day") or {}).get(target_date, 0))
        dc = (u.get("day_counts") or {}).get(target_date, {})
        c_all = u.get("counts") or {}
        actions_today = sum(int(v) for v in dc.values())
        if is_online:
            online_now += 1
        if sec_today > 0 or actions_today > 0:
            active_today += 1
        if u.get("blocked"):
            blocked_cnt += 1

        users_rows.append({
            "email": em,
            "name": u.get("name", em),
            "role": u.get("role", ""),
            "is_admin": is_admin_email(em),
            "is_super_admin": is_super_admin_email(em),
            "is_shared_dept": bool(em in DEPT_ACCOUNTS_DB or u.get("is_shared_dept")),
            "account_type": "admin" if is_admin_email(em) else ("department" if (em in DEPT_ACCOUNTS_DB or u.get("is_shared_dept")) else "team_otp"),
            "active_sessions": int(sess_by_user.get(em, 0)),
            "active_operators": sorted(set(dept_operators.get(em, []))),
            "blocked": bool(u.get("blocked") or (DEPT_ACCOUNTS_DB.get(em) or {}).get("disabled")),
            "online": is_online,
            "created_at": _fmt_ist(u.get("created_at", 0)),
            "last_login": _fmt_ist(u.get("last_login", 0)),
            "last_active": _fmt_ist(u.get("last_active", 0)),
            "last_active_ts": float(u.get("last_active", 0)),
            "login_count": int(u.get("login_count", 0)),
            "active_mins_day": round(sec_today / 60.0, 1),
            "total_active_mins": round(int(u.get("total_active_seconds", 0)) / 60.0, 1),
            "actions_day": actions_today,
            "searches_total": int(c_all.get("SEARCH", 0)) + int(c_all.get("FILTER", 0)),
            "links_total": int(c_all.get("LINK_OPEN", 0)),
            "ai_marks_total": int(c_all.get("AI_FEEDBACK", 0)),
            "ai_conflicts": int(c_all.get("AI_CONFLICTS", 0)),
            "ai_daily_limit": int(u.get("ai_daily_limit", DEFAULT_AI_DAILY_LIMIT)),
            "ai_used_today": int((u.get("ai_usage_by_day") or {}).get(target_date, 0)),
            "exports_total": int(c_all.get("EXPORT", 0)) + int(c_all.get("BRIEF_COPY", 0)),
            "watchlist": list(u.get("watchlist") or []),
            "hidden_tabs": list(u.get("hidden_tabs") or []),
            "assigned_password": "",
            "last_device": u.get("last_device", ""),
            "last_ip": u.get("last_ip", ""),
        })

    users_rows.sort(key=lambda r: (r["online"], r["last_active_ts"]), reverse=True)

    filtered_logs = []
    for ev in logs_pool:
        if fe and ev.get("email") != fe:
            continue
        if fa and fa != "ALL" and ev.get("action") != fa:
            continue
        if fq:
            hay = f"{ev.get('name', '')} {ev.get('email', '')} {ev.get('action', '')} {ev.get('detail', '')} {ev.get('device', '')} {ev.get('ip', '')} {ev.get('date', '')}".lower()
            if fq not in hay:
                continue
        filtered_logs.append(ev)

    if sort_dir == "asc":
        filtered_logs.sort(key=lambda x: x.get("ts", 0))
    elif sort_dir == "user":
        filtered_logs.sort(key=lambda x: (str(x.get("name", "")).lower(), -float(x.get("ts", 0))))
    else:
        filtered_logs.sort(key=lambda x: x.get("ts", 0), reverse=True)

    # Top searches & clicked links for logs_pool
    search_freq: Dict[str, int] = {}
    link_freq: Dict[str, int] = {}
    for ev in logs_pool:
        if ev.get("action") in ("SEARCH", "FILTER", "FB_SEARCH") and ev.get("detail"):
            k = ev["detail"][:80]
            search_freq[k] = search_freq.get(k, 0) + 1
        elif ev.get("action") == "LINK_OPEN" and ev.get("detail"):
            k = ev["detail"][:120]
            link_freq[k] = link_freq.get(k, 0) + 1

    top_searches = [{"term": k, "count": v} for k, v in sorted(search_freq.items(), key=lambda x: x[1], reverse=True)[:15]]
    top_links = [{"item": k, "count": v} for k, v in sorted(link_freq.items(), key=lambda x: x[1], reverse=True)[:15]]

    safe_lim = min(max(100, int(limit or 800)), 2500)
    return {
        "date": target_date,
        "scope": sc,
        "saved_audit_days": sorted(set(list(AUDIT_LOGS.keys()) + _recent_dates(AUDIT_RETENTION_DAYS)), reverse=True),
        "summary": {
            "total_users": len(users_rows),
            "online_now": online_now,
            "active_on_date": active_today,
            "actions_on_date": len(logs_pool),
            "filtered_logs_count": len(filtered_logs),
            "blocked_users": blocked_cnt,
            "ai_conflicts_day": sum(1 for ev in logs_pool if ev.get("flagged")),
        },
        "users": users_rows,
        "logs": filtered_logs[:safe_lim],
        "top_searches": top_searches,
        "top_links": top_links,
        "x_pool": get_x_pool_report(),
        "fb_pool": fb_gql_module.get_fb_pool_report(),
        "crawl_status": crawl_module.get_crawl_status(),
        "ai_status": get_ai_providers_status(),
        "gsheet": get_gsheet_status_local(),
        "departments": _list_dept_accounts(target_date),
        "admins": _list_admins(viewer_email=viewer_email, viewer_is_super=viewer_is_super),
        "admin_password_ready": bool(ADMIN_PASSWORD),
        "otp_login_enabled": bool(AUTH_SETTINGS.get("otp_login_enabled", False)),
        "anti_inspect_enabled": bool(AUTH_SETTINGS.get("anti_inspect_enabled", True)),
    }


@app.get("/api/admin/report")
async def admin_report(
    date: str = Query(default=""),
    email: str = Query(default=""),
    action: str = Query(default="ALL"),
    scope: str = Query(default="day"),
    q: str = Query(default=""),
    sort_dir: str = Query(default="desc"),
    limit: int = Query(default=800, ge=100, le=2500),
    admin: Dict[str, Any] = Depends(require_admin),
):
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    dw = validate_date(date, today_str)
    target_date = dw[0] if dw else today_str
    if (scope or "day").strip().lower() == "all":
        await asyncio.gather(*(ensure_audit_loaded(d) for d in _recent_dates(AUDIT_RETENTION_DAYS)))
    else:
        await ensure_audit_loaded(target_date)
    return _build_admin_dataset(
        target_date, filter_email=email, filter_action=action, scope=scope, q=q, sort_dir=sort_dir, limit=limit,
        viewer_email=admin["email"], viewer_is_super=bool(admin.get("is_super_admin")),
    )


class AdminUserActionReq(BaseModel):
    email: str
    action: str  # block | unblock | force_logout


@app.post("/api/admin/user-action")
async def admin_user_action(req: AdminUserActionReq, admin: Dict[str, Any] = Depends(require_admin)):
    em = (req.email or "").strip().lower()
    act = (req.action or "").strip().lower()
    u = USERS_DB.get(em)
    if not u:
        raise HTTPException(404, "User not found.")
    if is_super_admin_email(em):
        raise HTTPException(403, "This action cannot be performed on the Primary Super Admin account.")
    if is_admin_email(em) and not admin.get("is_super_admin"):
        raise HTTPException(403, "Only the Primary Super Admin can manage other administrator accounts.")
    if is_admin_email(em) and act == "block":
        raise HTTPException(400, "Please revoke admin privileges before blocking this account.")
    if act == "block":
        u["blocked"] = True
        if em in DEPT_ACCOUNTS_DB:
            DEPT_ACCOUNTS_DB[em]["disabled"] = True
        _revoke_user_sessions(em)
    elif act == "unblock":
        u["blocked"] = False
        if em in DEPT_ACCOUNTS_DB:
            DEPT_ACCOUNTS_DB[em]["disabled"] = False
    elif act == "force_logout":
        _revoke_user_sessions(em)
    else:
        raise HTTPException(400, "Invalid action")
    mark_auth_dirty()
    schedule_save()
    return {"ok": True, "email": em, "blocked": bool(u.get("blocked"))}


def _list_admins(viewer_email: str = "", viewer_is_super: bool = True) -> List[Dict[str, Any]]:
    now = time.time()
    ve = (viewer_email or "").strip().lower()
    out: List[Dict[str, Any]] = []
    all_em = sorted(SUPER_ADMIN_EMAILS | ENV_ADMIN_EMAILS | set(DYNAMIC_ADMINS_DB.keys()))
    for em in all_em:
        is_sup = em in SUPER_ADMIN_EMAILS
        dyn = DYNAMIC_ADMINS_DB.get(em) or {}
        u = USERS_DB.get(em) or {}
        src = "SUPER ADMIN" if is_sup else ("ENV" if em in ENV_ADMIN_EMAILS else "PANEL")
        has_own = bool(dyn.get("pwd_hash"))
        can_see_pwd = bool(viewer_is_super or (ve and em == ve))
        eff_pwd = ""
        pwd_source = "hashed_only" if has_own else ("default_admin" if ADMIN_PASSWORD else "unset")
        out.append({
            "email": em,
            "name": dyn.get("name") or u.get("name") or em.split("@")[0].replace(".", " ").title(),
            "is_super_admin": is_sup,
            "is_self": bool(ve and em == ve),
            "source": src,
            "removable": (not is_sup) and (em in DYNAMIC_ADMINS_DB) and (em not in ENV_ADMIN_EMAILS),
            "has_own_password": has_own,
            "password": eff_pwd,
            "password_source": pwd_source,
            "online": (not u.get("blocked")) and (now - float(u.get("last_active", 0)) <= 150),
            "last_active": _fmt_ist(u.get("last_active", 0)),
            "added_by": dyn.get("added_by", "SYSTEM" if is_sup else "ENV"),
        })
    out.sort(key=lambda x: (x["is_super_admin"], x["online"], x["email"]), reverse=True)
    return out


class AddCoAdminReq(BaseModel):
    email: str
    name: str = ""
    password: str = ""


class RemoveCoAdminReq(BaseModel):
    email: str


@app.get("/api/admin/admins")
async def admin_list_admins(admin: Dict[str, Any] = Depends(require_admin)):
    return {
        "is_super_admin": bool(admin.get("is_super_admin")),
        "admin_password_ready": bool(ADMIN_PASSWORD),
        "otp_login_enabled": bool(AUTH_SETTINGS.get("otp_login_enabled", False)),
        "anti_inspect_enabled": bool(AUTH_SETTINGS.get("anti_inspect_enabled", True)),
        "admins": _list_admins(viewer_email=admin["email"], viewer_is_super=bool(admin.get("is_super_admin"))),
    }


class SetCoAdminPwdReq(BaseModel):
    email: str
    password: str


@app.post("/api/admin/admins/password")
async def admin_set_coadmin_password(req: SetCoAdminPwdReq, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    em = (req.email or "").strip().lower()
    pwd = (req.password or "").strip()
    if not _EMAIL_RX.match(em) or not is_admin_email(em):
        raise HTTPException(404, "Administrator email not found.")
    if is_super_admin_email(em):
        raise HTTPException(400, "Primary Super Admin password is managed via Render Environment (ADMIN_PASSWORD).")
    if len(pwd) < 6:
        raise HTTPException(400, "Password must be at least 6 characters long.")
    rec = DYNAMIC_ADMINS_DB.get(em) or {"email": em, "name": (USERS_DB.get(em) or {}).get("name") or em.split("@")[0].title(), "added_at": time.time(), "added_by": super_admin["email"]}
    salt = secrets.token_hex(12)
    rec["pwd_salt"] = salt
    rec["pwd_hash"] = _pwd_hash(pwd, salt)
    rec.pop("plain_pwd", None)
    DYNAMIC_ADMINS_DB[em] = rec
    record_user_event(super_admin["email"], "ADMIN_GRANT", f"Updated password for Co-Admin: {em}", ip=super_admin["ip"], device=super_admin["device"])
    mark_auth_dirty(urgent=True)
    schedule_save(1.0)
    return {"ok": True, "email": em, "admins": _list_admins(viewer_email=super_admin["email"], viewer_is_super=True)}


@app.post("/api/admin/admins")
async def admin_add_coadmin(req: AddCoAdminReq, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    em = (req.email or "").strip().lower()
    if not _EMAIL_RX.match(em):
        raise HTTPException(400, "Please enter a valid email address.")
    if is_super_admin_email(em):
        raise HTTPException(400, "This email is already the Primary Super Admin.")
    name = clean_text(req.name)[:60] or (USERS_DB.get(em) or {}).get("name") or em.split("@")[0].replace(".", " ").title()
    pwd = (req.password or "").strip()
    if pwd and len(pwd) < 6:
        raise HTTPException(400, "Custom password must be at least 6 characters long.")
    rec = DYNAMIC_ADMINS_DB.get(em) or {"email": em, "added_at": time.time(), "added_by": super_admin["email"]}
    rec["name"] = name
    rec["added_by"] = super_admin["email"]
    if pwd:
        salt = secrets.token_hex(12)
        rec["pwd_salt"] = salt
        rec["pwd_hash"] = _pwd_hash(pwd, salt)
        rec.pop("plain_pwd", None)
    DYNAMIC_ADMINS_DB[em] = rec
    if em in USERS_DB:
        USERS_DB[em]["blocked"] = False
        USERS_DB[em]["role"] = "Co-Admin"
    record_user_event(super_admin["email"], "ADMIN_GRANT", f"Granted Co-Admin to {em} ({name})", ip=super_admin["ip"], device=super_admin["device"])
    mark_auth_dirty()
    schedule_save()
    return {"ok": True, "email": em, "admins": _list_admins()}


@app.post("/api/admin/admins/remove")
async def admin_remove_coadmin(req: RemoveCoAdminReq, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    em = (req.email or "").strip().lower()
    if is_super_admin_email(em):
        raise HTTPException(400, "The Primary Super Admin cannot be removed.")
    if em in ENV_ADMIN_EMAILS and em not in DYNAMIC_ADMINS_DB:
        raise HTTPException(400, "This email is configured via Render Environment (ADMIN_EMAILS) and must be removed there.")
    DYNAMIC_ADMINS_DB.pop(em, None)
    if em in USERS_DB and not is_admin_email(em):
        USERS_DB[em]["role"] = "Team Member"
    record_user_event(super_admin["email"], "ADMIN_GRANT", f"Removed Co-Admin: {em}", ip=super_admin["ip"], device=super_admin["device"])
    mark_auth_dirty()
    schedule_save()
    return {"ok": True, "admins": _list_admins()}


class AuthSettingsReq(BaseModel):
    otp_login_enabled: Optional[bool] = None
    anti_inspect_enabled: Optional[bool] = None


@app.post("/api/admin/auth-settings")
async def admin_update_auth_settings(req: AuthSettingsReq, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    notes: List[str] = []
    if req.otp_login_enabled is not None:
        AUTH_SETTINGS["otp_login_enabled"] = bool(req.otp_login_enabled)
        notes.append(f"Email OTP {'ENABLED' if AUTH_SETTINGS['otp_login_enabled'] else 'DISABLED'}")
    if req.anti_inspect_enabled is not None:
        AUTH_SETTINGS["anti_inspect_enabled"] = bool(req.anti_inspect_enabled)
        notes.append(f"Stealth Shield {'ENABLED' if AUTH_SETTINGS['anti_inspect_enabled'] else 'DISABLED'}")
    if notes:
        record_user_event(
            super_admin["email"], "AUTH_SETTING",
            " | ".join(notes),
            ip=super_admin["ip"], device=super_admin["device"],
        )
        mark_auth_dirty(urgent=True)
        schedule_save(1.0)
    return {
        "ok": True,
        "otp_login_enabled": bool(AUTH_SETTINGS.get("otp_login_enabled", False)),
        "anti_inspect_enabled": bool(AUTH_SETTINGS.get("anti_inspect_enabled", True)),
    }


def _list_dept_accounts(target_date: str = "") -> List[Dict[str, Any]]:
    now = time.time()
    sess_counts = _active_sessions_by_user()
    if not target_date:
        target_date = datetime.now(IST).strftime("%Y-%m-%d")
    out: List[Dict[str, Any]] = []
    for did, d in DEPT_ACCOUNTS_DB.items():
        u = USERS_DB.get(did) or {}
        c_all = u.get("counts") or {}
        dc = (u.get("day_counts") or {}).get(target_date, {})
        sec_today = int((u.get("active_seconds_by_day") or {}).get(target_date, 0))
        is_online = (not d.get("disabled")) and (now - float(u.get("last_active", 0)) <= 150)
        max_u = int(d.get("max_users", 0) or 0)
        out.append({
            "id": did,
            "name": d.get("name", did),
            "notes": d.get("notes", ""),
            "password": "",
            "max_users": max_u,
            "disabled": bool(d.get("disabled")),
            "online": is_online,
            "active_sessions": int(sess_counts.get(did, 0)),
            "source": d.get("source", "panel"),
            "created_at": _fmt_ist(d.get("created_at", 0)),
            "created_by": d.get("created_by", ""),
            "last_login": _fmt_ist(u.get("last_login", 0)),
            "last_active": _fmt_ist(u.get("last_active", 0)),
            "last_active_ts": float(u.get("last_active", 0)),
            "login_count": int(u.get("login_count", 0)),
            "active_mins_day": round(sec_today / 60.0, 1),
            "actions_day": sum(int(v) for v in dc.values()),
            "searches_total": int(c_all.get("SEARCH", 0)) + int(c_all.get("FILTER", 0)),
            "ai_daily_limit": int(u.get("ai_daily_limit", DEFAULT_AI_DAILY_LIMIT)),
            "ai_used_today": int((u.get("ai_usage_by_day") or {}).get(target_date, 0)),
            "hidden_tabs": list(u.get("hidden_tabs") or []),
            "last_device": u.get("last_device", ""),
            "last_ip": u.get("last_ip", ""),
        })
    out.sort(key=lambda x: (not x["disabled"], x["active_sessions"], x["last_active_ts"]), reverse=True)
    return out


class CreateDeptReq(BaseModel):
    login_id: str
    name: str
    password: str
    notes: str = ""
    max_users: int = 3


class UpdateDeptReq(BaseModel):
    login_id: str
    action: str  # reset_password | set_limit | disable | enable | kick_all | delete
    password: str = ""
    name: str = ""
    notes: str = ""
    max_users: Optional[int] = None


@app.get("/api/admin/departments")
async def admin_list_departments(admin: Dict[str, Any] = Depends(require_admin)):
    return {
        "admin_password_ready": bool(ADMIN_PASSWORD),
        "is_super_admin": bool(admin.get("is_super_admin")),
        "otp_login_enabled": bool(AUTH_SETTINGS.get("otp_login_enabled", False)),
        "anti_inspect_enabled": bool(AUTH_SETTINGS.get("anti_inspect_enabled", True)),
        "departments": _list_dept_accounts(),
        "admins": _list_admins(viewer_email=admin["email"], viewer_is_super=bool(admin.get("is_super_admin"))),
    }


@app.post("/api/admin/departments")
async def admin_create_department(req: CreateDeptReq, admin: Dict[str, Any] = Depends(require_admin)):
    did = (req.login_id or "").strip().lower()
    name = clean_text(req.name)[:60]
    pwd = (req.password or "").strip()
    notes = clean_text(req.notes)[:80]
    max_u = max(0, min(50, int(req.max_users if req.max_users is not None else 3)))
    if not _DEPT_ID_RX.match(did):
        raise HTTPException(400, "Login ID must be 3-58 characters (lowercase letters, numbers, and . _ - @ only, with no spaces).")
    if is_admin_email(did):
        raise HTTPException(400, "An administrator email cannot be used as a Department Login ID.")
    if len(name) < 2:
        raise HTTPException(400, "Department name must be at least 2 characters long.")
    if len(pwd) < 6:
        raise HTTPException(400, "Password must be at least 6 characters long.")
    if did in DEPT_ACCOUNTS_DB:
        raise HTTPException(409, f"Department ID '{did}' already exists. Use Reset Password to update credentials.")

    salt = secrets.token_hex(12)
    now = time.time()
    DEPT_ACCOUNTS_DB[did] = {
        "id": did, "name": name, "notes": notes, "max_users": max_u,
        "pwd_salt": salt, "pwd_hash": _pwd_hash(pwd, salt),
        "disabled": False, "created_at": now, "created_by": admin["email"], "source": "panel",
    }
    if did not in USERS_DB:
        USERS_DB[did] = {
            "email": did, "name": name, "role": notes or "Department Desk",
            "account_type": "department", "is_shared_dept": True,
            "created_at": now, "last_login": 0, "last_active": 0,
            "login_count": 0, "total_active_seconds": 0, "active_seconds_by_day": {},
            "last_ip": "", "last_device": "", "ips": [], "devices": [],
            "counts": {}, "day_counts": {}, "keywords": [], "watchlist": [],
            "clip_token": secrets.token_urlsafe(24), "blocked": False,
        }
    else:
        USERS_DB[did]["name"] = name
        USERS_DB[did]["role"] = notes or "Department Desk"
        USERS_DB[did]["account_type"] = "department"
        USERS_DB[did]["is_shared_dept"] = True
        USERS_DB[did]["blocked"] = False

    record_user_event(admin["email"], "DEPT_ADMIN", f"Created Dept ID: {did} ({name}, limit={max_u or 'unlimited'})", ip=admin["ip"], device=admin["device"])
    mark_auth_dirty()
    schedule_save()
    return {"ok": True, "login_id": did, "name": name, "max_users": max_u, "departments": _list_dept_accounts()}


@app.post("/api/admin/departments/update")
async def admin_update_department(req: UpdateDeptReq, admin: Dict[str, Any] = Depends(require_admin)):
    did = (req.login_id or "").strip().lower()
    act = (req.action or "").strip().lower()
    dept = DEPT_ACCOUNTS_DB.get(did)
    if not dept:
        raise HTTPException(404, "Department ID not found.")

    def _kick_all_for(target_id: str) -> int:
        return _revoke_user_sessions(target_id)

    if act == "set_limit":
        if req.max_users is None:
            raise HTTPException(400, "Please provide a valid max_users value (0 for Unlimited, or 1-50).")
        new_lim = max(0, min(50, int(req.max_users)))
        dept["max_users"] = new_lim
        kicked = 0
        if new_lim > 0:
            now = time.time()
            smap = _prune_dept_session_map(dept, now)
            # Combine persisted map + RAM sessions, trim oldest excess devices
            ram_by_sid = {hid(k): k for k, v in SESSIONS_DB.items() if v.get("email") == did and v.get("expires_at", 0) > now}
            for sid_r, tk_r in ram_by_sid.items():
                if sid_r not in smap:
                    s_r = SESSIONS_DB[tk_r]
                    smap[sid_r] = {"exp": float(s_r.get("expires_at", now + SESSION_TTL_SECONDS)), "seen": float(s_r.get("last_seen", now))}
            if len(smap) > new_lim:
                ordered_sids = sorted(smap.items(), key=lambda kv: float(kv[1].get("seen", 0)))
                for old_sid, _ in ordered_sids[:len(ordered_sids) - new_lim]:
                    smap.pop(old_sid, None)
                    old_tk = ram_by_sid.get(old_sid)
                    if old_tk:
                        SESSIONS_DB.pop(old_tk, None)
                        _queue_sess_del(old_tk)
                    kicked += 1
        record_user_event(admin["email"], "DEPT_ADMIN", f"Set limit for {did} -> {new_lim or 'unlimited'} (kicked {kicked})", ip=admin["ip"], device=admin["device"])
    elif act == "reset_password":
        pwd = (req.password or "").strip()
        if len(pwd) < 6:
            raise HTTPException(400, "New password must be at least 6 characters long.")
        salt = secrets.token_hex(12)
        dept["pwd_salt"] = salt
        dept["pwd_hash"] = _pwd_hash(pwd, salt)
        dept.pop("plain_pwd", None)
        dept["disabled"] = False
        if req.name.strip():
            dept["name"] = clean_text(req.name)[:60]
        if req.notes.strip():
            dept["notes"] = clean_text(req.notes)[:80]
        if did in USERS_DB:
            USERS_DB[did]["blocked"] = False
            USERS_DB[did]["name"] = dept["name"]
        kicked = _kick_all_for(did)
        record_user_event(admin["email"], "DEPT_ADMIN", f"Reset password for {did} (kicked {kicked} devices)", ip=admin["ip"], device=admin["device"])
    elif act == "disable":
        dept["disabled"] = True
        if did in USERS_DB:
            USERS_DB[did]["blocked"] = True
        kicked = _kick_all_for(did)
        record_user_event(admin["email"], "DEPT_ADMIN", f"Disabled Dept ID: {did} (kicked {kicked})", ip=admin["ip"], device=admin["device"])
    elif act == "enable":
        dept["disabled"] = False
        if did in USERS_DB:
            USERS_DB[did]["blocked"] = False
        record_user_event(admin["email"], "DEPT_ADMIN", f"Enabled Dept ID: {did}", ip=admin["ip"], device=admin["device"])
    elif act == "kick_all":
        kicked = _kick_all_for(did)
        record_user_event(admin["email"], "DEPT_ADMIN", f"Logged out all {kicked} devices on {did}", ip=admin["ip"], device=admin["device"])
    elif act == "delete":
        _kick_all_for(did)
        DEPT_ACCOUNTS_DB.pop(did, None)
        if did in USERS_DB:
            USERS_DB[did]["blocked"] = True
        record_user_event(admin["email"], "DEPT_ADMIN", f"Deleted Dept ID: {did}", ip=admin["ip"], device=admin["device"])
    else:
        raise HTTPException(400, "Invalid action")

    mark_auth_dirty()
    schedule_save()
    return {"ok": True, "departments": _list_dept_accounts()}


@app.get("/api/admin/x-pool")
async def admin_x_pool(admin: Dict[str, Any] = Depends(require_admin)):
    return get_x_pool_report()


class XControlReq(BaseModel):
    paused: bool


@app.post("/api/admin/x-control")
async def admin_x_control(req: XControlReq, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    """Super Admin Only: Manually Pause or Resume all outbound X (Twitter) searches globally."""
    paused = bool(req.paused)
    AUTH_SETTINGS["x_search_paused"] = paused
    AUTH_SETTINGS["x_paused_by"] = super_admin["email"] if paused else ""
    AUTH_SETTINGS["x_paused_at"] = time.time() if paused else 0.0
    FEED_PAYLOAD_CACHE.clear()
    _bump_data_version()
    mark_auth_dirty(urgent=True)
    await save_state()
    record_user_event(
        super_admin["email"], "X_CONTROL",
        f"Super Admin {'PAUSED' if paused else 'RESUMED'} manual/auto X searches",
        ip=super_admin["ip"], device=super_admin["device"], actor_name=super_admin["name"],
    )
    return {
        "ok": True,
        "x_paused": paused,
        "x_paused_by": AUTH_SETTINGS["x_paused_by"],
        "x_paused_at": AUTH_SETTINGS["x_paused_at"],
        "x_pool": get_x_pool_report(),
    }


@app.post("/api/admin/x-pool/reset")
async def admin_x_pool_reset(admin: Dict[str, Any] = Depends(require_admin)):
    global X_CF_PAUSE_UNTIL
    X_CF_PAUSE_UNTIL = 0.0
    X_COOLDOWN.clear()
    X_CLIENTS.clear()
    for st in X_POOL_STATS.values():
        st["cooldown_until"] = 0.0
        st["cooldown_reason"] = ""
        if st.get("status") in ("COOLDOWN", "CF_WAIT", "ERROR", "DEAD"):
            st["status"] = "IDLE"
    return {"ok": True, "x_pool": get_x_pool_report()}


@app.post("/api/admin/x-pool/test")
async def admin_x_pool_test(admin: Dict[str, Any] = Depends(require_admin)):
    """Tests cookies safely ONE-BY-ONE with pacing so Cloudflare never gets triggered by a burst."""
    global X_CF_PAUSE_UNTIL
    pool = get_cookie_pool()
    if not pool:
        return {"ok": False, "message": "No X API cookies are currently configured.", "x_pool": get_x_pool_report()}
    X_CF_PAUSE_UNTIL = 0.0
    cf_hit = False
    for idx, item in enumerate(pool):
        st = _cookie_stat(idx, item)
        st["last_used"] = time.time()
        try:
            await _pace_x_call()
            client = X_CLIENTS.get(idx)
            if client is None:
                client = Client("en-US")
                client.set_cookies({"auth_token": item["auth_token"], "ct0": item["ct0"]})
                X_CLIENTS[idx] = client
            await asyncio.wait_for(client.search_tweet("Rajasthan", "Latest", count=3), timeout=14)
            _mark_cookie_ok(idx, item)
        except Exception as e:
            X_CLIENTS.pop(idx, None)
            kind = _mark_cookie_fail(idx, item, e)
            if kind == "cloudflare":
                cf_hit = True
                break  # Stop immediately so remaining cookies stay healthy!
    msg = (
        "Cloudflare challenge detected — stopped testing to protect remaining cookies (auto-retry in 75s)."
        if cf_hit else ""
    )
    return {"ok": not cf_hit, "message": msg, "x_pool": get_x_pool_report()}


@app.get("/api/admin/fb-pool")
async def admin_fb_pool(admin: Dict[str, Any] = Depends(require_admin)):
    rep = fb_gql_module.get_fb_pool_report()
    rep["crawl_status"] = crawl_module.get_crawl_status()
    return rep


class FbControlReq(BaseModel):
    paused: bool
    mode: str = ""


@app.post("/api/admin/fb-control")
async def admin_fb_control(req: FbControlReq, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    """Super Admin Only: Switch FB cookies between Backup/Standby (default), Active, or Hard Paused."""
    req_m = (req.mode or "").strip().lower()
    if req_m in ("backup", "paused", "active"):
        new_mode = req_m
    else:
        new_mode = "paused" if bool(req.paused) else "active"
    paused = (new_mode != "active")
    AUTH_SETTINGS["fb_cookie_mode"] = new_mode
    AUTH_SETTINGS["fb_gql_paused"] = paused
    AUTH_SETTINGS["fb_paused_by"] = (f"{super_admin['email']} (Backup Standby)" if new_mode == "backup" else super_admin["email"]) if paused else ""
    AUTH_SETTINGS["fb_paused_at"] = time.time() if paused else 0.0
    if not paused:
        fb_gql_module.reset_fb_pool()
        try:
            _t_fb_res = asyncio.create_task(get_fb_live(DEFAULT_KEYWORDS, True))
            BG_TASKS.add(_t_fb_res)
            _t_fb_res.add_done_callback(BG_TASKS.discard)
        except Exception:
            pass
    FEED_PAYLOAD_CACHE.clear()
    _bump_data_version()
    mark_auth_dirty(urgent=True)
    await save_state()
    record_user_event(
        super_admin["email"], "FB_CONTROL",
        f"Super Admin {'PAUSED' if paused else 'RESUMED'} FB GraphQL searches",
        ip=super_admin["ip"], device=super_admin["device"], actor_name=super_admin["name"],
    )
    rep = fb_gql_module.get_fb_pool_report()
    rep["crawl_status"] = crawl_module.get_crawl_status()
    return {
        "ok": True,
        "fb_paused": paused,
        "fb_paused_by": AUTH_SETTINGS["fb_paused_by"],
        "fb_paused_at": AUTH_SETTINGS["fb_paused_at"],
        "fb_pool": rep,
    }


@app.post("/api/admin/fb-pool/reset")
async def admin_fb_pool_reset(admin: Dict[str, Any] = Depends(require_admin)):
    rep = fb_gql_module.reset_fb_pool()
    rep["crawl_status"] = crawl_module.get_crawl_status()
    return {"ok": True, "fb_pool": rep}


@app.post("/api/admin/fb-pool/test")
async def admin_fb_pool_test(admin: Dict[str, Any] = Depends(require_admin)):
    ok, msg, rep = await fb_gql_module.test_fb_pool()
    rep["crawl_status"] = crawl_module.get_crawl_status()
    return {"ok": ok, "message": msg, "fb_pool": rep}


class FbCookieUpsertReq(BaseModel):
    c_user: str = ""
    xs: str = ""
    datr: str = ""
    fr: str = ""
    label: str = ""
    cookies_json: str = ""


@app.post("/api/admin/fb-pool/cookie")
async def admin_fb_upsert_cookie(req: FbCookieUpsertReq, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    """Super Admin Only: Add or live-update a Facebook account cookie directly from the website (persisted in Upstash)."""
    ok, msg, uid = fb_gql_module.upsert_runtime_cookie(
        c_user=req.c_user, xs=req.xs, datr=req.datr, fr=req.fr,
        label=req.label, cookies_json=req.cookies_json, updated_by=super_admin["email"],
    )
    if not ok:
        raise HTTPException(400, msg)
    # Auto-activate FB cookie pool whenever Super Admin adds/replaces a cookie so it starts working immediately!
    AUTH_SETTINGS["fb_cookie_mode"] = "active"
    AUTH_SETTINGS["fb_gql_paused"] = False
    AUTH_SETTINGS["fb_paused_by"] = ""
    AUTH_SETTINGS["fb_paused_at"] = 0.0
    fb_gql_module.reset_fb_pool()
    mark_auth_dirty(urgent=True)
    await save_state()
    try:
        _t_fb_new = asyncio.create_task(get_fb_live(DEFAULT_KEYWORDS, True))
        BG_TASKS.add(_t_fb_new)
        _t_fb_new.add_done_callback(BG_TASKS.discard)
    except Exception:
        pass
    record_user_event(
        super_admin["email"], "FB_COOKIE_UPDATE",
        f"Super Admin updated live FB cookie (uid:{uid[-4:] if len(uid) >= 4 else '****'})",
        ip=super_admin["ip"], device=super_admin["device"], actor_name=super_admin["name"],
    )
    rep = fb_gql_module.get_fb_pool_report()
    rep["crawl_status"] = crawl_module.get_crawl_status()
    return {"ok": True, "message": msg, "fb_pool": rep}


@app.delete("/api/admin/fb-pool/cookie/{c_user}")
async def admin_fb_delete_cookie(c_user: str, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    """Super Admin Only: Delete a website-added FB cookie slot."""
    ok, msg = fb_gql_module.delete_runtime_cookie(c_user)
    if not ok:
        raise HTTPException(400, msg)
    mark_auth_dirty(urgent=True)
    await save_state()
    record_user_event(
        super_admin["email"], "FB_COOKIE_UPDATE",
        f"Super Admin deleted UI FB cookie (uid:{c_user[-4:] if len(c_user) >= 4 else '****'})",
        ip=super_admin["ip"], device=super_admin["device"], actor_name=super_admin["name"],
    )
    rep = fb_gql_module.get_fb_pool_report()
    rep["crawl_status"] = crawl_module.get_crawl_status()
    return {"ok": True, "message": msg, "fb_pool": rep}


class CrawlTestReq(BaseModel):
    url: str
    allow_js: bool = False


@app.post("/api/admin/crawl-test")
async def admin_crawl_test(req: CrawlTestReq, admin: Dict[str, Any] = Depends(require_admin)):
    res = await crawl_module.read_article_text(req.url, _sem_get, _sem_post, allow_js=req.allow_js, force=True, max_chars=1200)
    return {**res, "crawl_status": crawl_module.get_crawl_status()}


class CrawlFbNowReq(BaseModel):
    query: str = "Bhajanlal Rajasthan"
    scope: str = "all"


@app.post("/api/admin/crawl-fb-now")
async def admin_crawl_fb_now(req: CrawlFbNowReq, admin: Dict[str, Any] = Depends(require_admin)):
    """Admin: Pulls Rajasthan Facebook posts immediately via Crawler Fallback & returns extracted posts + live crawl logs."""
    q_in = clean_text(req.query)[:80] or "Bhajanlal Rajasthan"
    items, err = await crawl_module.search_fb_via_crawler(
        q_in, _sem_get, _sem_post, scope=(req.scope or "all"), rajasthan_only=True,
        max_items=12, force=True, window="7d", build_item_fn=build_item, enrich_fn=enrich_item,
        health_ok_fn=health_ok, health_fail_fn=health_fail,
    )
    if items:
        ingest_items(items)
    return {
        "ok": len(items) > 0,
        "query": q_in,
        "count": len(items),
        "error": err,
        "items": items[:12],
        "crawl_status": crawl_module.get_crawl_status(),
    }


@app.get("/api/admin/export.xlsx")
async def admin_export_xlsx(
    date: str = Query(default=""),
    email: str = Query(default=""),
    admin: Dict[str, Any] = Depends(require_admin),
):
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    dw = validate_date(date, today_str)
    target_date = dw[0] if dw else today_str
    await ensure_audit_loaded(target_date)
    ds = _build_admin_dataset(target_date, filter_email=email, filter_action="ALL")

    sheet1 = [[
        "Name", "Email", "Team / Role", "Status", "Online Now", "Signup Date (IST)",
        "Last Login (IST)", "Last Active (IST)", "Total Logins",
        f"Active Mins ({target_date})", "Total Active Mins", f"Actions ({target_date})",
        "Total Searches/Filters", "Links Opened", "AI Suggestions", "AI Guardrail Conflicts",
        "Exports / Briefs", "Last Device", "Last IP",
    ]]
    for u in ds["users"]:
        sheet1.append([
            u["name"], u["email"], u["role"] or "-", "BLOCKED" if u["blocked"] else ("ADMIN" if u["is_admin"] else "ACTIVE"),
            "ONLINE" if u["online"] else "OFFLINE", u["created_at"], u["last_login"], u["last_active"],
            u["login_count"], u["active_mins_day"], u["total_active_mins"], u["actions_day"],
            u["searches_total"], u["links_total"], u["ai_marks_total"], u["ai_conflicts"],
            u["exports_total"], u["last_device"], u["last_ip"],
        ])

    sheet2 = [["Date", "Time (IST)", "User Name", "Email", "Team / Role", "Action", "Details", "AI Conflict Flag", "Device", "IP"]]
    for ev in ds["logs"]:
        sheet2.append([
            ev.get("date", target_date), ev.get("time_ist", ""), ev.get("name", ""), ev.get("email", ""),
            ev.get("role", ""), ev.get("action", ""), ev.get("detail", ""),
            "YES (FLAGGED)" if ev.get("flagged") else "", ev.get("device", ""), ev.get("ip", ""),
        ])

    sheet3 = [["Category", "Keyword / Opened Link", "Count on " + target_date]]
    for s in ds["top_searches"]:
        sheet3.append(["Top Search / Filter", s["term"], s["count"]])
    for l in ds["top_links"]:
        sheet3.append(["Most Opened Post/Link", l["item"], l["count"]])

    xp = ds.get("x_pool") or get_x_pool_report()
    sheet4 = [[
        "Slot", "Env Variable", "Masked Token", "Status", "Cooldown Left (s)",
        "Refreshes At (IST)", "OK Calls", "Failed Calls", "429 Rate Limits",
        "Last Used (IST)", "Last Error",
    ]]
    for c in xp.get("cookies", []):
        sheet4.append([
            f"Account #{c['slot']}", c["env"], c["masked"], c["status"],
            c["cooldown_remaining_s"], c["refresh_at_ist"], c["calls_ok"],
            c["calls_fail"], c["rate_limits"], c["last_used_str"], c["last_err"],
        ])

    xlsx = await asyncio.to_thread(build_xlsx_bytes, [
        ("Team Summary", sheet1),
        ("Activity Log", sheet2),
        ("Top Searches & Links", sheet3),
        ("Twitter API Pool", sheet4),
    ])
    fname = f"CIU_Watch_Team_Report_{target_date}.xlsx"
    return Response(
        content=xlsx,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


# ============================================================================
# CACHE HELPER & SMART SPLIT X (TWITTER) FETCHERS
# ============================================================================
async def _bg_refresh(key: str, factory: Callable[[], Awaitable[Any]], lock: asyncio.Lock):
    async with lock:
        try:
            _put(key, await factory())
        except Exception as e:
            log.warning("bg refresh %s: %s", key, e)


DIVISION_LAST_GOOD_CACHE: Dict[str, Dict[str, Any]] = {}


def _put(key: str, val: Any):
    CACHE[key] = {"ts": time.time(), "val": val}
    if len(CACHE) > 600:
        # Never evict active division caches prematurely!
        victims = [k for k in sorted(CACHE, key=lambda x: CACHE[x]["ts"]) if not k.startswith("div_")]
        for k in (victims[:100] if len(victims) >= 60 else sorted(CACHE, key=lambda x: CACHE[x]["ts"])[:80]):
            CACHE.pop(k, None)


async def swr(key: str, ttl: float, factory: Callable[[], Awaitable[Any]], force: bool = False, min_gap: float = 10.0):
    ent, lock = CACHE.get(key), LOCKS.setdefault(key, asyncio.Lock())
    if ent:
        age = time.time() - ent["ts"]
        if age < (min_gap if force else ttl):
            return ent["val"]
        if not force:
            if not lock.locked():
                t = asyncio.create_task(_bg_refresh(key, factory, lock))
                BG_TASKS.add(t)
                t.add_done_callback(BG_TASKS.discard)
            return ent["val"]
    async with lock:
        ent = CACHE.get(key)
        if ent and time.time() - ent["ts"] < min_gap:
            return ent["val"]
        val = await factory()
        _put(key, val)
        return val


def get_cookie_pool() -> List[Dict[str, Any]]:
    """
    Loads up to 30+ Twitter (X) cookie accounts seamlessly from:
      1) X_AUTH_TOKEN / X_CT0, X_AUTH_TOKEN_2 / X_CT0_2 ... X_AUTH_TOKEN_30 / X_CT0_30
      2) Optional bulk X_COOKIES_JSON = [{"auth_token":"...","ct0":"..."}, ...]
      3) Optional bulk X_COOKIES_LIST = "auth1:ct0_1;auth2:ct0_2"
    """
    pool: List[Dict[str, Any]] = []
    seen_auth: Set[str] = set()

    def _add(auth: str, ct0: str, env_name: str):
        auth = (auth or "").strip().strip('"').strip("'")
        ct0 = (ct0 or "").strip().strip('"').strip("'")
        if not auth or not ct0 or auth in seen_auth:
            return
        seen_auth.add(auth)
        masked = f"{auth[:4]}...{auth[-4:]}" if len(auth) > 10 else "****"
        pool.append({"slot": len(pool) + 1, "env": env_name, "auth_token": auth, "ct0": ct0, "masked": masked})

    suffixes = [""] + [f"_{i}" for i in range(2, 31)]
    for s in suffixes:
        _add(os.getenv(f"X_AUTH_TOKEN{s}", ""), os.getenv(f"X_CT0{s}", ""), f"X_AUTH_TOKEN{s}")

    raw_json = os.getenv("X_COOKIES_JSON", "").strip()
    if raw_json:
        try:
            arr = json.loads(raw_json)
            if isinstance(arr, list):
                for j_i, row in enumerate(arr, start=1):
                    if isinstance(row, dict):
                        _add(row.get("auth_token", ""), row.get("ct0", ""), f"X_COOKIES_JSON[{j_i}]")
        except Exception as e:
            log.warning("X_COOKIES_JSON parse fail: %s", e)

    raw_list = os.getenv("X_COOKIES_LIST", "").strip()
    if raw_list:
        for l_i, part in enumerate(re.split(r"[;\n]+", raw_list), start=1):
            part = part.strip()
            if ":" in part:
                a, c = part.split(":", 1)
                _add(a, c, f"X_COOKIES_LIST[{l_i}]")
            elif "|" in part:
                a, c = part.split("|", 1)
                _add(a, c, f"X_COOKIES_LIST[{l_i}]")
    return pool


def _cookie_stat(idx: int, item: Dict[str, Any]) -> Dict[str, Any]:
    st = X_POOL_STATS.setdefault(idx, {
        "slot": item["slot"], "env": item["env"], "masked": item["masked"],
        "status": "IDLE", "calls_ok": 0, "calls_fail": 0, "rate_limits": 0, "auth_errors": 0,
        "last_used": 0.0, "last_ok": 0.0, "last_err": "", "cooldown_until": 0.0, "cooldown_reason": "",
    })
    st["slot"], st["env"], st["masked"] = item["slot"], item["env"], item["masked"]
    return st


def _mark_cookie_ok(idx: int, item: Dict[str, Any]):
    now = time.time()
    X_COOLDOWN.pop(idx, None)
    st = _cookie_stat(idx, item)
    st["status"] = "ACTIVE"
    st["calls_ok"] = int(st.get("calls_ok", 0)) + 1
    st["last_used"] = now
    st["last_ok"] = now
    st["last_err"] = ""
    st["cooldown_until"] = 0.0
    st["cooldown_reason"] = ""
    # Auto-clear stale 'All X API accounts are currently on cooldown' flags once cookies are working again!
    for h_key in ("X Leaders", "X Filter Live"):
        sh_prev = SOURCE_HEALTH.get(h_key)
        if sh_prev and not sh_prev.get("ok") and "cooldown" in str(sh_prev.get("error", "")).lower():
            SOURCE_HEALTH[h_key] = {"ok": True, "ts": now, "last_ok": now, "count": max(1, int(sh_prev.get("count", 0))), "error": ""}


def _count_ready_x_cookies() -> int:
    pool = get_cookie_pool()
    now = time.time()
    if now < X_CF_PAUSE_UNTIL:
        return 0
    ready = 0
    for idx, item in enumerate(pool):
        st = _cookie_stat(idx, item)
        cd_u, _ = X_COOLDOWN.get(idx, (0.0, False))
        if cd_u > now or (st.get("status") == "DEAD" and cd_u > now):
            continue
        ready += 1
    return ready


async def _pace_x_call():
    """Serializes outbound X calls with a gentle gap so Render IP never bursts Cloudflare."""
    global X_LAST_CALL_TS, X_CALL_LOCK
    if X_CALL_LOCK is None:
        X_CALL_LOCK = asyncio.Lock()
    async with X_CALL_LOCK:
        wait = X_MIN_CALL_GAP - (time.time() - X_LAST_CALL_TS)
        if wait > 0:
            await asyncio.sleep(wait)
        X_LAST_CALL_TS = time.time()


def _mark_cookie_fail(idx: int, item: Dict[str, Any], err: Any) -> str:
    global X_CF_PAUSE_UNTIL
    now = time.time()
    msg = (str(err) or repr(err)).strip()
    low = msg.lower()

    # 1. Check Cloudflare HTML challenge FIRST! (Never confuse HTML "Just a moment..." with 429 or dead cookie!)
    is_cf = any(k in low for k in (
        "just a moment", "<!doctype html", "<html", "cf-mitigated", "cloudflare",
        "challenge-platform", "attention required", "__cf_chl",
    ))
    # 2. Strict 429 Rate Limit detection (no generic "rate" substring match!)
    is_rl = (not is_cf) and (
        ("429" in low) or ("rate limit" in low) or ("rate-limit" in low) or ("too many requests" in low)
    )
    # 3. Genuine cookie auth failure / suspended account (treat generic 403 as short temp cooldown)
    is_dead = (not is_cf) and any(k in low for k in ("401", "unauthorized", "could not authenticate", "suspended", "locked", "bad token", "invalid_token", "expired"))
    is_403_temp = (not is_cf) and (not is_dead) and ("403" in low)

    st = _cookie_stat(idx, item)
    st["calls_fail"] = int(st.get("calls_fail", 0)) + 1
    st["last_used"] = now
    st["last_err"] = ("Cloudflare 403 Just a moment (auto-retry in 75s)" if is_cf else msg[:160])

    if is_cf:
        cd = 75
        X_CF_PAUSE_UNTIL = max(X_CF_PAUSE_UNTIL, now + cd)
        st["status"] = "CF_WAIT"
        st["cooldown_until"] = now + cd
        st["cooldown_reason"] = "Cloudflare challenge (75s pause)"
        X_COOLDOWN[idx] = (now + cd, False)
        return "cloudflare"
    if is_rl:
        cd = 900  # Twitter standard 15-minute rate-limit window
        st["rate_limits"] = int(st.get("rate_limits", 0)) + 1
        st["status"] = "COOLDOWN"
        st["cooldown_until"] = now + cd
        st["cooldown_reason"] = "429 Rate Limit (15m reset)"
        X_COOLDOWN[idx] = (now + cd, True)
        return "rate_limit"
    if is_dead:
        cd = 3600  # 60m backoff for dead/expired cookies
        st["auth_errors"] = int(st.get("auth_errors", 0)) + 1
        st["status"] = "DEAD"
        st["cooldown_until"] = now + cd
        st["cooldown_reason"] = "Cookie expired / Auth failed"
        X_COOLDOWN[idx] = (now + cd, True)
        return "dead"
    cd = 180 if is_403_temp else 45
    st["status"] = "COOLDOWN" if is_403_temp else "ERROR"
    st["cooldown_until"] = now + cd
    st["cooldown_reason"] = "HTTP 403 temp pause (3m retry)" if is_403_temp else "Temp error (45s retry)"
    X_COOLDOWN[idx] = (now + cd, False)
    return "temp"


def get_x_pool_report() -> Dict[str, Any]:
    pool = get_cookie_pool()
    now = time.time()
    cf_rem = max(0, int(X_CF_PAUSE_UNTIL - now))
    rows = []
    working = cooling = temp_err = dead = 0
    total_ok = total_fail = total_429 = 0
    earliest_cd = X_CF_PAUSE_UNTIL if cf_rem > 0 else 0.0

    for idx, item in enumerate(pool):
        st = _cookie_stat(idx, item)
        cd_until = float(st.get("cooldown_until", 0.0))
        rem = max(0, int(cd_until - now))
        eff_status = st.get("status", "IDLE")
        if rem == 0 and eff_status in ("COOLDOWN", "CF_WAIT", "ERROR"):
            eff_status = "ACTIVE" if st.get("calls_ok", 0) > 0 else "IDLE"
        if eff_status in ("ACTIVE", "IDLE"):
            working += 1
        elif eff_status in ("COOLDOWN", "CF_WAIT"):
            cooling += 1
            if cd_until > now and (earliest_cd == 0.0 or cd_until < earliest_cd):
                earliest_cd = cd_until
        elif eff_status == "DEAD":
            dead += 1
        else:
            temp_err += 1
            if cd_until > now and (earliest_cd == 0.0 or cd_until < earliest_cd):
                earliest_cd = cd_until

        total_ok += int(st.get("calls_ok", 0))
        total_fail += int(st.get("calls_fail", 0))
        total_429 += int(st.get("rate_limits", 0))

        rows.append({
            "slot": item["slot"], "env": item["env"], "masked": item["masked"],
            "status": eff_status, "cooldown_remaining_s": rem,
            "refresh_at_ist": datetime.fromtimestamp(cd_until, tz=IST).strftime("%I:%M:%S %p") if rem > 0 else "Ready Now",
            "cooldown_reason": st.get("cooldown_reason", "") if rem > 0 else "",
            "calls_ok": int(st.get("calls_ok", 0)), "calls_fail": int(st.get("calls_fail", 0)),
            "rate_limits": int(st.get("rate_limits", 0)), "auth_errors": int(st.get("auth_errors", 0)),
            "last_used_str": _fmt_ist(st.get("last_used", 0)),
            "last_ok_str": _fmt_ist(st.get("last_ok", 0)),
            "last_err": st.get("last_err", ""),
        })

    tot_calls = total_ok + total_fail
    next_bg_s = max(0, int(NEXT_BG_COLLECT_TS - now)) if NEXT_BG_COLLECT_TS > now else 0
    next_cd_s = max(0, int(earliest_cd - now)) if earliest_cd > now else 0

    return {
        "server_time": now,
        "total": len(pool),
        "working": working,
        "cooling_down": cooling,
        "temp_error": temp_err,
        "dead": dead,
        "cf_pause_s": cf_rem,
        "total_ok": total_ok,
        "total_fail": total_fail,
        "total_429": total_429,
        "success_rate_pct": round((total_ok / tot_calls) * 100, 1) if tot_calls else 100.0,
        "next_cookie_refresh_s": next_cd_s,
        "next_cookie_refresh_ist": datetime.fromtimestamp(earliest_cd, tz=IST).strftime("%I:%M:%S %p IST") if earliest_cd > now else "All Ready",
        "bg_interval_s": BG_COLLECT_INTERVAL,
        "next_bg_scan_s": next_bg_s,
        "last_bg_scan_ist": _fmt_ist(LAST_BG_COLLECT_TS),
        "x_paused": is_x_search_paused(),
        "x_paused_by": str(AUTH_SETTINGS.get("x_paused_by") or ""),
        "x_paused_at_ist": _fmt_ist(float(AUTH_SETTINGS.get("x_paused_at") or 0.0)),
        "cookies": rows,
    }


def _fmt_x_term(t: str) -> str:
    t = t.strip().strip('"')
    return f'"{t}"' if " " in t else t


def build_x_queries_split(kw: List[str], date_window: Optional[Tuple[str, str]]) -> List[str]:
    """
    Splits focused specific keywords (Bhajanlal, RajCMO, zila pramukh, paper leak) from broad noisy geo
    terms (jaipur, rajasthan) so broad terms NEVER crowd out specific tweets on X search!
    """
    focused = [k for k in kw[:8] if compact_text(k) not in BROAD_GEO_COMPACT]
    broad = [k for k in kw[:8] if compact_text(k) in BROAD_GEO_COMPACT]

    def _pack(term_list: List[str], max_terms: int = 10) -> str:
        seen_t: Set[str] = set()
        buckets = [expand_keyword_variants(k, include_bilingual=True, max_variants=3) for k in term_list]
        chosen: List[str] = []
        budget = 340
        for depth in range(3):
            for b in buckets:
                if depth >= len(b) or len(chosen) >= max_terms:
                    continue
                tok = _fmt_x_term(b[depth])
                lk = tok.lower()
                if lk in seen_t:
                    continue
                extra = len(tok) + (4 if chosen else 0)
                if budget - extra < 0:
                    continue
                seen_t.add(lk)
                chosen.append(tok)
                budget -= extra
        if not chosen:
            return ""
        q = f"({' OR '.join(chosen)}) (lang:hi OR lang:en) -filter:retweets"
        return f"{q} since:{date_window[0]} until:{date_window[1]}" if date_window else q

    queries: List[str] = []
    if focused:
        q1 = _pack(focused, max_terms=10)
        if q1:
            queries.append(q1)
    if broad:
        q2 = _pack(broad, max_terms=4)
        if q2:
            queries.append(q2)
    return queries or [f"(Rajasthan) -filter:retweets"]


_FOREIGN_SCRIPT_RX = re.compile(
    r"[ğışĞİŞ؀-ۿЀ-ӿ぀-ヿ一-鿿가-힯฀-๿֐-׿]"
)
_FOREIGN_WORDS_RX = re.compile(
    r"(?:^|\W)(?:vallahi|yapamıyorum|temizliği|değil|ben\s+de|çok|kardeş|güzel|tamam|böyle|şöyle|şimdi|nasıl|neden|amk|aq|porque|también|obrigado|estoy|buenas|gracias|merci|bonjour|ich\s+bin|tidak|dengan|untuk)(?:\W|$)",
    re.I,
)


def is_foreign_non_indian_tweet(text: str, author: str = "") -> bool:
    s = f"{text or ''} {author or ''}"
    if _FOREIGN_SCRIPT_RX.search(s):
        return True
    if _FOREIGN_WORDS_RX.search(text or ""):
        return True
    return False


def is_rajasthan_relevant_tweet(it: Dict[str, Any]) -> bool:
    """Ensures baseline/leader X feeds stay Rajasthan-focused and reject unrelated national/foreign chatter."""
    text = it.get("text", "")
    author = it.get("author", "")
    handle = it.get("handle", "")
    if is_foreign_non_indian_tweet(text, author):
        return False
    if it.get("leaders"):
        return True
    if it.get("district") and it["district"] != "Statewide":
        return True
    if it.get("division") and it["division"] != "Statewide":
        return True
    hay = f"{text} {author} {handle}"
    if _is_rajasthan_trend(hay):
        return True
    if matches_any_keyword(hay, DEFAULT_KEYWORDS):
        return True
    return False


def parse_tweets(tweets, kw: List[str], allow_foreign: bool = False) -> List[Dict[str, Any]]:
    out, kws = [], [k.lower().strip('"') for k in kw[:10]]
    for t in tweets or []:
        text, tid = getattr(t, "text", "") or "", str(getattr(t, "id", "") or "")
        if not text or not tid:
            continue
        user = getattr(t, "user", None)
        handle = getattr(user, "screen_name", "unknown") if user else "unknown"
        name = getattr(user, "name", handle) if user else handle
        if (not allow_foreign) and is_foreign_non_indian_tweet(text, name):
            continue
        created = getattr(t, "created_at_datetime", None) or getattr(t, "created_at", "")
        out.append(build_item(
            id_=f"x_{tid}", source="X", author=f"{name} (@{handle})", handle=f"@{handle}", text=text,
            url=f"https://x.com/{handle}/status/{tid}", ts=parse_timestamp(created),
            likes=getattr(t, "favorite_count", 0), retweets=getattr(t, "retweet_count", 0), kws=kws,
        ))
    return out


async def x_search_query(q: str, kw: List[str], count: int, force: bool = False, extra_pages: int = 0, allow_foreign: bool = False):
    global cookie_turn
    if is_x_search_paused():
        raise RuntimeError("X search is paused by Super Admin")
    pool = get_cookie_pool()
    if not pool:
        raise RuntimeError("no_cookies")
    now = time.time()
    if X_CF_PAUSE_UNTIL > now:
        rem = int(X_CF_PAUSE_UNTIL - now)
        raise RuntimeError(f"Cloudflare temporary pause (auto-retry in {rem}s)")

    n, last_err = len(pool), None
    # Prioritize healthy/active cookies first and skip DEAD cookies so working accounts respond immediately
    ordered_indices = []
    for step in range(n):
        i_c = (cookie_turn + step) % n
        st_c = _cookie_stat(i_c, pool[i_c])
        cd_u, is_rl_c = X_COOLDOWN.get(i_c, (0.0, False))
        if st_c.get("status") == "DEAD" and cd_u > time.time():
            continue
        if cd_u > time.time() and (is_rl_c or not force):
            continue
        prio = 0 if int(st_c.get("calls_ok", 0)) > 0 and st_c.get("status") in ("ACTIVE", "IDLE") else 1
        ordered_indices.append((prio, step, i_c))
    ordered_indices.sort()
    max_tries = min(len(ordered_indices), 4)
    for _prio, _step, idx in ordered_indices:
        if max_tries <= 0:
            break
        item = pool[idx]
        max_tries -= 1
        try:
            await _pace_x_call()
            if X_CF_PAUSE_UNTIL > time.time():
                raise RuntimeError(f"Cloudflare pause ({int(X_CF_PAUSE_UNTIL - time.time())}s)")
            client = X_CLIENTS.get(idx)
            if client is None:
                client = Client("en-US")
                client.set_cookies({"auth_token": item["auth_token"], "ct0": item["ct0"]})
                X_CLIENTS[idx] = client
            res = await asyncio.wait_for(client.search_tweet(q, "Latest", count=count), timeout=12)
            items = parse_tweets(res, kw, allow_foreign=allow_foreign)
            cur = res
            for _ in range(extra_pages):
                if not cur or not hasattr(cur, "next"):
                    break
                try:
                    await _pace_x_call()
                    nxt = await asyncio.wait_for(cur.next(), timeout=15)
                    more = parse_tweets(nxt, kw, allow_foreign=allow_foreign)
                    if not more:
                        break
                    items.extend(more)
                    cur = nxt
                except Exception:
                    break
            _mark_cookie_ok(idx, item)
            cookie_turn = (idx + 1) % n
            return items
        except Exception as e:
            last_err = e
            X_CLIENTS.pop(idx, None)
            kind = _mark_cookie_fail(idx, item, e)
            log.warning("X account #%d (%s) %s: %s", item["slot"], item["env"], kind, str(e)[:120])
            if kind == "cloudflare":
                # Stop immediately! Trying other cookies on same IP within 1s triggers Cloudflare on all of them
                raise RuntimeError("Cloudflare temporary challenge (auto-retry in 75s)")
    raise last_err or RuntimeError("All X API accounts are currently on cooldown")


async def x_search(kw: List[str], date_window: Optional[Tuple[str, str]], count: int,
                   force: bool = False, raw_terms: bool = False, extra_pages: int = 0):
    if raw_terms:
        joined = " OR ".join(kw)
        q = f"({joined}) (lang:hi OR lang:en) -filter:retweets"
        if date_window:
            q = f"{q} since:{date_window[0]} until:{date_window[1]}"
        return await x_search_query(q, kw, count, force=force, extra_pages=extra_pages)

    queries = build_x_queries_split(kw, date_window)
    all_out: List[Dict[str, Any]] = []
    last_err = None
    for i, q in enumerate(queries):
        try:
            # Priority focused query gets full count + backfill; broad geo query gets capped count
            c = count if i == 0 else min(15, count)
            ep = extra_pages if i == 0 else 0
            all_out.extend(await x_search_query(q, kw, c, force=force, extra_pages=ep))
        except Exception as e:
            last_err = e
    if not all_out and last_err:
        raise last_err
    return all_out


def all_recent_tweets(now_ts: float, hours_back: int = 24) -> List[Dict[str, Any]]:
    cutoff = now_ts - hours_back * 3600
    rows = [t for b in DAY_STORES.values() for t in b["tweets"].values() if t.get("ts", 0) >= cutoff]
    return sorted(rows, key=lambda x: x["ts"], reverse=True)


def all_recent_media(now_ts: float, hours_back: int = 24) -> List[Dict[str, Any]]:
    cutoff = now_ts - hours_back * 3600
    rows = [m for b in DAY_STORES.values() for m in b["media"].values() if m.get("ts", 0) >= cutoff]
    return sorted(rows, key=lambda x: x["ts"], reverse=True)


def stored_tweets_for(kw: List[str], now_ts: float, include_leaders: bool = True) -> List[Dict[str, Any]]:
    want = {k.lower() for k in kw[:8]}
    return [
        t for t in all_recent_tweets(now_ts, hours_back=24)
        if not t.get("kws")
        or (want & set(t.get("kws", [])))
        or (include_leaders and bool(t.get("leaders")))
        or matches_any_keyword(f"{t.get('text', '')} {t.get('author', '')} {t.get('handle', '')}", kw[:8])
    ]


def _needs_today_backfill() -> bool:
    today = datetime.now(IST).strftime("%Y-%m-%d")
    if today in _backfill_done_dates:
        return False
    b = DAY_STORES.get(today)
    if not b:
        return True
    x_hours = {t.get("hour_ist") for t in b["tweets"].values()}
    return len(x_hours) < 3 and datetime.now(IST).hour >= 3


async def get_x_live(kw: List[str], force: bool):
    if is_x_search_paused():
        return stored_tweets_for(kw, time.time(), include_leaders=True), "paused", "X search is manually paused by Super Admin (showing saved posts)."
    if not get_cookie_pool():
        return [], "no_cookies", "Please configure X_AUTH_TOKEN and X_CT0 in Render Environment settings."
    key = "x:" + "|".join(sorted(k.lower() for k in kw[:8]))

    async def factory():
        try:
            do_bf = _needs_today_backfill()
            items = await x_search(kw, None, 30 if do_bf else 22, force=force, extra_pages=2 if do_bf else 0)
            items = [it for it in items if is_rajasthan_relevant_tweet(it)]
            if do_bf:
                _backfill_done_dates.add(datetime.now(IST).strftime("%Y-%m-%d"))
            ingest_items(items)
            health_ok("X", len(items))
            return {"status": "live", "error": ""}
        except Exception as e:
            health_fail("X", e)
            return {"status": "warning", "error": f"Temporary X API error (cached posts preserved): {str(e)[:120]}"}

    res = await swr(key, 120, factory, force=force, min_gap=15)
    return stored_tweets_for(kw, time.time(), include_leaders=True), res["status"], res["error"]


async def get_x_leaders_live(force: bool = False):
    if is_x_search_paused():
        rows = [t for t in all_recent_tweets(time.time(), hours_back=24) if t.get("leaders")]
        return rows, "paused", ""
    if not get_cookie_pool():
        return [], "no_cookies", ""

    async def factory():
        try:
            items = await x_search(LEADER_X_QUERY_TERMS, None, 28, force=force, raw_terms=True, extra_pages=1 if _needs_today_backfill() else 0)
            items = [it for it in items if is_rajasthan_relevant_tweet(it)]
            ingest_items(items)
            health_ok("X Leaders", len(items))
            return {"status": "live", "error": ""}
        except Exception as e:
            health_fail("X Leaders", e)
            return {"status": "warning", "error": str(e)[:100]}

    res = await swr("x:leaders_stream", 180, factory, force=force, min_gap=25)
    rows = [t for t in all_recent_tweets(time.time(), hours_back=24) if t.get("leaders")]
    return rows, res["status"], res["error"]

FB_AUTO_FEED_TTL: int = max(300, int(os.getenv("FB_AUTO_FEED_SECONDS", "600")))  # 10 min automatic FB refresh!
_FB_AUTO_QUERY_ROTATION: List[str] = [
    "Bhajanlal Sharma Rajasthan",
    "RajCMO Rajasthan government",
    "Rajasthan BJP Congress news",
    "RPSC Jaipur Rajasthan news",
    "Ashok Gehlot Sachin Pilot Rajasthan",
    "Rajasthan police cabinet news",
]
_FB_AUTO_TURN: int = 0


async def get_fb_live(kw: List[str], force: bool = False) -> List[Dict[str, Any]]:
    """
    Automatic 10-minute Facebook Live Feed (exact counterpart of get_x_live!).
    Rotates Rajasthan political/news queries across ALL healthy FB accounts automatically
    without requiring manual search, filters out junk, expands truncated snippets, and ingests into DAY_STORES.
    """
    async def factory():
        global _FB_AUTO_TURN
        now_t = time.time()
        pool_cnt = len(fb_gql_module.get_fb_cookie_pool())
        collected: List[Dict[str, Any]] = []
        q_pick_primary = _FB_AUTO_QUERY_ROTATION[_FB_AUTO_TURN % len(_FB_AUTO_QUERY_ROTATION)]
        _FB_AUTO_TURN += 1

        if fb_gql_module.FGS_INSTALLED and pool_cnt > 0 and not is_fb_gql_paused():
            # Run 1 focused GQL query per 10-min cycle (2 if 3+ healthy cookies) to avoid overlapping timeouts on Render IP
            queries_batch = [q_pick_primary]
            if pool_cnt >= 3:
                queries_batch.append(_FB_AUTO_QUERY_ROTATION[_FB_AUTO_TURN % len(_FB_AUTO_QUERY_ROTATION)])
                _FB_AUTO_TURN += 1

            for q_run in queries_batch:
                try:
                    its, err = await fb_gql_module.search_fb_gql(
                        q_run, scope="all", rajasthan_only=False, max_items=14, force=force,
                        ttl_override=FB_AUTO_FEED_TTL,
                        build_item_fn=build_item, parse_ts_fn=parse_timestamp,
                        health_ok_fn=health_ok, health_fail_fn=health_fail,
                    )
                    for it in its:
                        if fb_gql_module.is_political_or_news_fb(it.get("text", ""), it.get("author", "")):
                            collected.append(it)
                    if err and ("paused" in err.lower() or "timeout" in err.lower()):
                        break
                except Exception as e:
                    log.debug("FB auto feed query(%s) skip: %s", q_run, e)

        # Automatic Date-Verified Crawler FB Engine: runs BOTH EN + HI queries so FB feed stays rich with ZERO 'Date unverified'!
        if len(collected) < 18:
            hi_fb_queries = [
                "भजनलाल शर्मा राजस्थान",
                "राजस्थान सरकार भाजपा कांग्रेस",
                "जयपुर राजस्थान समाचार",
                "अशोक गहलोत सचिन पायलट राजस्थान",
            ]
            q_hi_fb = hi_fb_queries[_FB_AUTO_TURN % len(hi_fb_queries)]
            try:
                cr_en_res, cr_hi_res = await asyncio.gather(
                    crawl_module.search_fb_via_crawler(
                        q_pick_primary, _sem_get, _sem_post, scope="all", rajasthan_only=False,
                        max_items=14, force=force, window="7d", build_item_fn=build_item, enrich_fn=enrich_item,
                        health_ok_fn=health_ok, health_fail_fn=health_fail,
                    ),
                    crawl_module.search_fb_via_crawler(
                        q_hi_fb, _sem_get, _sem_post, scope="all", rajasthan_only=False,
                        max_items=12, force=force, window="7d", build_item_fn=build_item, enrich_fn=enrich_item,
                        health_ok_fn=health_ok, health_fail_fn=health_fail,
                    ),
                    return_exceptions=True,
                )
                for cr_r in (cr_en_res, cr_hi_res):
                    if isinstance(cr_r, tuple) and isinstance(cr_r[0], list):
                        for it in cr_r[0]:
                            if it.get("ts_approx"):
                                continue
                            if fb_gql_module.is_political_or_news_fb(it.get("text", ""), it.get("author", "")):
                                collected.append(it)
            except Exception as e_cr:
                log.debug("FB auto crawler fallback skip: %s", e_cr)

        # Primary Cookie-Free Layer: Serper Google FB Index (EN + HI strict recent) + 0-credit og:image photo enrichment!
        if len(collected) < 10 and get_serper_keys():
            try:
                serp_its = await get_fb_serper(kw or DEFAULT_KEYWORDS, force=False, ttl_override=1800)
                s_en, _, _ = await _fb_search_serper_direct(
                    q_pick_primary, scope="posts", window="24h", rajasthan_only=True, force=force, page_num=1, hl_lang="en"
                )
                s_hi, _, _ = await _fb_search_serper_direct(
                    "राजस्थान OR भजनलाल OR भाजपा OR कांग्रेस", scope="posts", window="24h", rajasthan_only=True, force=force, page_num=1, hl_lang="hi"
                )
                serp_combo = list(serp_its or []) + list(s_en or []) + list(s_hi or [])
                if serp_combo:
                    await crawl_module.expand_truncated_posts(serp_combo, _sem_get, _sem_post, max_expand=3, enrich_fn=enrich_item)
                    collected.extend(serp_combo)
            except Exception:
                pass

        # Official Meta Ad Library Political Ads (100% official Meta API, zero ban risk!)
        if META_AD_TOKEN:
            try:
                ads_its = await get_meta_political_ads(force=False)
                if ads_its:
                    collected.extend(ads_its[:10])
            except Exception:
                pass

        if collected:
            ingest_items(collected)
            health_ok("FB Auto Feed (10m)", len(collected))
        fb_gql_module.LAST_AUTO_FEED_TS = time.time()
        fb_gql_module.NEXT_AUTO_FEED_TS = fb_gql_module.LAST_AUTO_FEED_TS + FB_AUTO_FEED_TTL
        return {"count": len(collected), "ts": now_t}

    await swr("fb:auto_live_10m", FB_AUTO_FEED_TTL, factory, force=force, min_gap=60)
    return [m for m in all_recent_media(time.time(), hours_back=24) if m.get("source") in ("FACEBOOK", "INSTAGRAM")]


async def get_fb_filter_live(filter_kw: List[str], force: bool = False) -> List[Dict[str, Any]]:
    """
    Live Facebook keyword search when a user applies/searches filters (exact counterpart of get_x_filter_live!).
    Uses multi-ID FB GraphQL + Serper FB + integrated Crawler full-text expansion, and caches results for 10 min.
    """
    if not filter_kw:
        return []
    key = "fbf:" + "|".join(sorted(k.lower() for k in filter_kw[:4]))

    async def factory():
        global _FB_BACKUP_LAST_TS
        found: List[Dict[str, Any]] = []
        # 1) Active FB Cookies run directly in parallel when configured & unpaused
        use_active = bool(fb_gql_module.FGS_INSTALLED and fb_gql_module.get_fb_cookie_pool() and not is_fb_gql_paused())
        if use_active:
            for kw_item in filter_kw[:2]:
                try:
                    gql_its, _ = await fb_gql_module.search_fb_gql(
                        kw_item, scope="all", rajasthan_only=True, max_items=14, force=force,
                        ttl_override=FB_AUTO_FEED_TTL,
                        build_item_fn=build_item, parse_ts_fn=parse_timestamp,
                        health_ok_fn=health_ok, health_fail_fn=health_fail,
                    )
                    found.extend(gql_its)
                except Exception:
                    pass
        # 2) Supplement with Serper FB + Crawler FB Fallback
        if len(found) < 10 and get_serper_keys():
            try:
                s_its, _, _ = await _fb_search_serper_direct(
                    filter_kw[0], scope="all", window="7d", rajasthan_only=True, force=force, page_num=1, hl_lang="en"
                )
                if s_its:
                    await crawl_module.expand_truncated_posts(s_its, _sem_get, _sem_post, max_expand=3, enrich_fn=enrich_item)
                    found.extend(s_its)
            except Exception:
                pass
        if len(found) < 8:
            try:
                cr_its, _ = await crawl_module.search_fb_via_crawler(
                    filter_kw[0], _sem_get, _sem_post, scope="all", rajasthan_only=True,
                    max_items=10, force=force, window="7d", build_item_fn=build_item, enrich_fn=enrich_item,
                    health_ok_fn=health_ok, health_fail_fn=health_fail,
                )
                found.extend(cr_its)
            except Exception:
                pass
        if found:
            ingest_items(found)
            health_ok("FB Filter Live", len(found))
        return found

    return await swr(key, FB_AUTO_FEED_TTL, factory, force=force, min_gap=20)



async def get_x_archive(kw: List[str], force: bool, date_window: Tuple[str, str]):
    if is_x_search_paused():
        return [], "paused", "X search is manually paused by Super Admin."
    if not get_cookie_pool():
        return [], "no_cookies", "Please configure X_AUTH_TOKEN and X_CT0 in Render Environment settings."
    key = f"xa:{'|'.join(sorted(k.lower() for k in kw[:8]))}:{date_window[0]}"

    async def factory():
        prev = (CACHE.get(key) or {}).get("val", {}).get("items", [])
        try:
            items = await x_search(kw, date_window, 35, force=force, extra_pages=1)
            ingest_items(items)
            health_ok("X", len(items))
            return {"items": items or prev, "status": "live", "error": ""}
        except Exception as e:
            health_fail("X", e)
            return {"items": prev, "status": "warning", "error": f"X temporary error: {str(e)[:120]}"}

    res = await swr(key, 600, factory, force=force, min_gap=20)
    return res["items"], res["status"], res["error"]


# ---- News / Papers / YouTube / Live TV (4-Tier 429-Bypass Engine: Paced GN -> Bing News RSS -> Direct Publisher RSS -> Serper News) ----
_GN_COOLDOWN_UNTIL: float = 0.0
_GN_LAST_CALL_TS: float = 0.0
_GN_LOCK: Optional[asyncio.Lock] = None
_GN_UA_TURN: int = 0
_GN_UAS: List[str] = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64; rv:132.0) Gecko/20100101 Firefox/132.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36 Edg/129.0.0.0",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Mobile Safari/537.36",
]

DIRECT_NEWS_FEEDS: Dict[str, List[Tuple[str, str, bool]]] = {
    "hi": [
        ("Amar Ujala", "https://www.amarujala.com/rss/rajasthan.xml", True),
        ("Live Hindustan", "https://www.livehindustan.com/rss/rajasthan/news", True),
        ("Navbharat Times", "https://navbharattimes.indiatimes.com/state/rajasthan/rssfeedsection/21236867.cms", True),
        ("Zee News Rajasthan", "https://zeenews.india.com/hindi/india/rajasthan/rss.xml", True),
        ("News18 Rajasthan", "https://hindi.news18.com/rss/khabar/rajasthan/rajasthan.xml", True),
        ("ABP Live Rajasthan", "https://www.abplive.com/states/rajasthan/feed", True),
        ("OneIndia Rajasthan", "https://hindi.oneindia.com/rss/feeds/rajasthan-fb.xml", True),
        ("First India News", "https://firstindianews.com/rss", True),
        ("Aaj Tak Rajasthan", "https://www.aajtak.in/rssfeeds/?id=home", False),
        ("Dainik Jagran", "https://rss.jagran.com/rss/news/national.xml", False),
        ("News24 Hindi", "https://hindi.news24online.com/feed/", False),
    ],
    "en": [
        ("Times of India", "https://timesofindia.indiatimes.com/rssfeeds/-2128830812.cms", True),
        ("Hindustan Times", "https://www.hindustantimes.com/feeds/rss/cities/jaipur-news/rssfeed.xml", True),
        ("Indian Express", "https://indianexpress.com/section/cities/jaipur/feed/", True),
        ("The Hindu", "https://www.thehindu.com/news/national/rajasthan/feeder/default.rss", True),
        ("NDTV", "https://feeds.feedburner.com/ndtvnews-india-news", False),
    ],
}

DIRECT_PAPER_TARGETS: List[Tuple[str, str, str]] = [
    ("Dainik Bhaskar", "bhaskar.com", "https://www.bhaskar.com/rss-v1--category-1740.xml"),
    ("Rajasthan Patrika", "patrika.com", "https://www.patrika.com/rss/rajasthan-news"),
    ("Zee News Rajasthan", "zeenews.india.com", "https://zeenews.india.com/hindi/india/rajasthan/rss.xml"),
]

_DOMAIN_PUBLISHER_MAP: Dict[str, str] = {
    "bhaskar.com": "Dainik Bhaskar",
    "patrika.com": "Rajasthan Patrika",
    "zeenews.india.com": "Zee News Rajasthan",
    "amarujala.com": "Amar Ujala",
    "livehindustan.com": "Live Hindustan",
    "navbharattimes.indiatimes.com": "Navbharat Times",
    "timesofindia.indiatimes.com": "Times of India",
    "hindustantimes.com": "Hindustan Times",
    "indianexpress.com": "Indian Express",
    "thehindu.com": "The Hindu",
    "ndtv.com": "NDTV",
    "news18.com": "News18 Rajasthan",
    "abplive.com": "ABP Live",
    "aajtak.in": "Aaj Tak",
    "oneindia.com": "OneIndia",
    "firstindianews.com": "First India News",
    "etvbharat.com": "ETV Bharat",
    "jagran.com": "Dainik Jagran",
    "news24online.com": "News24",
    "youtube.com": "YouTube",
}


def _next_news_headers(lang: str = "en") -> Dict[str, str]:
    global _GN_UA_TURN
    ua = _GN_UAS[_GN_UA_TURN % len(_GN_UAS)]
    _GN_UA_TURN += 1
    return {
        "User-Agent": ua,
        "Accept": "application/rss+xml, application/xml, text/xml;q=0.9, */*;q=0.8",
        "Accept-Language": "hi-IN,hi;q=0.9,en-IN;q=0.8,en;q=0.7" if lang == "hi" else "en-IN,en;q=0.9,hi;q=0.6",
        "Cookie": "CONSENT=YES+cb; SOCS=CAI",
    }


def _unwrap_bing_news_url(url: str) -> str:
    raw = (url or "").strip()
    if not raw:
        return ""
    if "bing.com/news/apiclick" in raw.lower():
        try:
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(raw).query)
            if qs.get("url") and qs["url"][0].startswith("http"):
                return qs["url"][0]
        except Exception:
            pass
    return raw


def _publisher_from_url(url: str, default: str = "Rajasthan News") -> str:
    try:
        host = (urllib.parse.urlparse(url or "").netloc or "").lower().lstrip("www.")
        for dom, name in _DOMAIN_PUBLISHER_MAP.items():
            if host == dom or host.endswith("." + dom):
                return name
        if host:
            return host.split(".")[0].title()
    except Exception:
        pass
    return default


def _extract_query_date_window(q: str) -> Optional[Tuple[str, str]]:
    ma = re.search(r"\bafter:(\d{4}-\d{2}-\d{2})\b", q or "")
    mb = re.search(r"\bbefore:(\d{4}-\d{2}-\d{2})\b", q or "")
    if ma:
        d1 = ma.group(1)
        d2 = mb.group(1) if mb else d1
        return (d1, d2)
    return None


def _clean_query_for_bing(q: str, lang: str = "en") -> str:
    s = re.sub(r"\b(?:when:\S+|after:\d{4}-\d{2}-\d{2}|before:\d{4}-\d{2}-\d{2})\b", " ", q or "")
    s = re.sub(r"\s+", " ", s).strip()
    # Keep Bing query focused so it doesn't reject overly verbose 10-way OR strings
    m_or = re.search(r"\(([^()]+)\)", s)
    if m_or and " OR " in m_or.group(1):
        parts = [p.strip() for p in m_or.group(1).split(" OR ") if p.strip()]
        if len(parts) > 5:
            s = s.replace(m_or.group(0), "(" + " OR ".join(parts[:5]) + ")", 1)
    if not s:
        s = "राजस्थान समाचार" if lang == "hi" else "Rajasthan news"
    return s[:180]


def _parse_rss_entries_common(
    entries: List[Any],
    source: str,
    author_override: str,
    limit: int,
    date_window: Optional[Tuple[str, str]] = None,
    max_age_days: float = 4.0,
) -> List[Dict[str, Any]]:
    now_ts = time.time()
    items: List[Dict[str, Any]] = []
    seen_ids: Set[str] = set()
    for e in (entries or [])[:max(limit * 2, 40)]:
        title = clean_text(e.get("title", ""))
        link = _unwrap_bing_news_url(e.get("link", ""))
        if not title:
            continue
        src = ""
        if isinstance(e.get("source"), dict):
            src = clean_text(str(e["source"].get("title") or ""))
        if not src and e.get("news_source"):
            src = clean_text(str(e.get("news_source") or ""))
        if " - " in title:
            t_head, t_tail = [p.strip() for p in title.rsplit(" - ", 1)]
            if (not src or author_override) and len(t_head) >= 10 and len(t_tail) <= 45:
                title = t_head
                if not src:
                    src = t_tail
        final_author = author_override or src or _publisher_from_url(link, "Rajasthan News")
        prefix = "gn" if source == "NEWS" else source.lower()
        vid = ""
        if source == "YOUTUBE":
            m_v = re.search(r"(?:v=|youtu\.be/|shorts/)([A-Za-z0-9_-]{11})", link or "")
            vid = m_v.group(1) if m_v else ""
            prefix = "yt"
        it_id = f"yt_{vid}" if (source == "YOUTUBE" and vid) else f"{prefix}_{hid(link or title)}"
        if it_id in seen_ids:
            continue
        parsed_ts = parse_timestamp(e.get("published") or e.get("updated") or e.get("published_parsed") or e.get("updated_parsed") or "")
        if parsed_ts is None and source in ("YOUTUBE", "NEWS", "NEWSPAPER", "FACEBOOK", "INSTAGRAM"):
            continue
        if parsed_ts is not None:
            if date_window:
                d_ist = datetime.fromtimestamp(parsed_ts, tz=IST).strftime("%Y-%m-%d")
                if d_ist < date_window[0] or d_ist > date_window[1]:
                    continue
            elif (now_ts - parsed_ts) > max_age_days * 86400:
                continue
        seen_ids.add(it_id)
        items.append(build_item(
            id_=it_id, source=source, author=final_author[:80], text=title[:400], url=link,
            ts=parsed_ts, video_id=vid,
        ))
        if len(items) >= limit:
            break
    items.sort(key=lambda x: x.get("ts", 0), reverse=True)
    return items


async def _fetch_bing_news_rss(
    q: str,
    lang: str,
    source: str = "NEWS",
    author_override: str = "",
    limit: int = 35,
    date_window: Optional[Tuple[str, str]] = None,
) -> List[Dict[str, Any]]:
    """Free, unlimited Bing News RSS bypass (zero 429 on Render IPs, supports HI/EN, site: & OR queries)."""
    bq = _clean_query_for_bing(q, lang=lang)
    mkt = "hi-IN" if lang == "hi" else "en-IN"
    setlang = "hi" if lang == "hi" else "en"
    base_url = f"https://www.bing.com/news/search?q={urllib.parse.quote(bq)}&format=rss&mkt={mkt}&setlang={setlang}&cc=IN"
    # Use 24h interval filter for live queries; retry without interval if sparse
    urls_to_try = [base_url + "&qft=interval%3d%227%22", base_url] if not date_window else [base_url]
    for u in urls_to_try:
        try:
            r = await _sem_get(u, kind="news", headers=_next_news_headers(lang), timeout=9)
            if r.status_code != 200 or not r.content:
                continue
            parsed = await asyncio.to_thread(feedparser.parse, r.content)
            items = _parse_rss_entries_common(
                parsed.entries, source=source, author_override=author_override,
                limit=limit, date_window=date_window, max_age_days=3.0 if not date_window else 30.0,
            )
            if items:
                return items
        except Exception as e:
            log.debug("Bing News RSS skip (%s): %s", lang, e)
    return []


async def get_direct_rj_news(lang: str, force: bool = False) -> List[Dict[str, Any]]:
    """Fetches fresh Rajasthan Hindi/English news directly from native publisher RSS feeds (0% Google dependency!)."""
    lng = "hi" if lang == "hi" else "en"
    feeds = DIRECT_NEWS_FEEDS.get(lng, [])
    cache_key = f"direct_rj_rss:{lng}"

    async def factory():
        prev = (CACHE.get(cache_key) or {}).get("val", [])
        now_ts = time.time()

        async def _one(pub_name: str, url: str, is_rj_feed: bool) -> List[Dict[str, Any]]:
            try:
                r = await _sem_get(url, kind="news", headers=_next_news_headers(lng), timeout=8)
                if r.status_code != 200 or not r.content:
                    return []
                parsed = await asyncio.to_thread(feedparser.parse, r.content)
                out: List[Dict[str, Any]] = []
                for e in parsed.entries[:18]:
                    title = clean_text(e.get("title", ""))
                    link = safe_url(e.get("link", ""))
                    if not title or len(title) < 8:
                        continue
                    ts_v = parse_timestamp(e.get("published") or e.get("updated") or e.get("published_parsed") or e.get("updated_parsed") or "")
                    if ts_v is None or (now_ts - ts_v) > 3 * 86400:
                        continue
                    if not is_rj_feed and not _is_rajasthan_trend(title):
                        continue
                    out.append(build_item(
                        id_=f"gn_{hid(link or title)}", source="NEWS",
                        author=pub_name, text=title[:400], url=link, ts=ts_v,
                    ))
                return out
            except Exception as e:
                log.debug("Direct RSS(%s) skip: %s", pub_name, e)
                return []

        results = await asyncio.gather(*(_one(n, u, rj) for n, u, rj in feeds), return_exceptions=True)
        merged: List[Dict[str, Any]] = []
        seen: Set[str] = set()
        for res in results:
            if isinstance(res, list):
                for it in res:
                    if it["id"] not in seen:
                        seen.add(it["id"])
                        merged.append(it)
        merged.sort(key=lambda x: x.get("ts", 0), reverse=True)
        return merged if merged else prev

    return await swr(cache_key, 300, factory, force=force, min_gap=30)


async def _fetch_serper_news_fallback(
    q: str,
    lang: str,
    source: str = "NEWS",
    author_override: str = "",
    limit: int = 15,
    date_window: Optional[Tuple[str, str]] = None,
) -> List[Dict[str, Any]]:
    """Low-volume Serper /news emergency backup (30m cached) — ONLY fires if Google + Bing + Direct RSS all return < 4 items."""
    keys = get_serper_keys()
    if not keys:
        return []
    clean_q = _clean_query_for_bing(q, lang=lang)
    cache_key = f"serp_news:{lang}:{source}:{clean_q.lower()[:90]}"

    async def factory():
        global SERPER_CALLS_SESSION, SERPER_KEY_TURN
        body: Dict[str, Any] = {"q": clean_q, "gl": "in", "hl": "hi" if lang == "hi" else "en", "num": min(10, limit)}
        if not date_window:
            body["tbs"] = "qdr:d"
        for step in range(len(keys)):
            idx = (SERPER_KEY_TURN + step) % len(keys)
            try:
                r = await _sem_post(
                    "https://google.serper.dev/news", kind="news",
                    headers={"X-API-KEY": keys[idx], "Content-Type": "application/json"},
                    json=body, timeout=11,
                )
                if r.status_code != 200:
                    continue
                SERPER_CALLS_SESSION += 1
                SERPER_KEY_TURN = (idx + 1) % len(keys)
                data = _json_loads(r.content)
                out: List[Dict[str, Any]] = []
                for row in (data.get("news") or [])[:limit]:
                    title = clean_text(row.get("title") or "")
                    link = safe_url(row.get("link") or "")
                    if not title:
                        continue
                    src_n = author_override or clean_text(row.get("source") or "") or _publisher_from_url(link)
                    ts_v = _parse_relative_date(str(row.get("date") or ""))
                    if source == "YOUTUBE" and ts_v is None:
                        continue
                    vid = ""
                    prefix = "gn" if source == "NEWS" else source.lower()
                    if source == "YOUTUBE":
                        m_v = re.search(r"(?:v=|youtu\.be/|shorts/)([A-Za-z0-9_-]{11})", link or "")
                        vid = m_v.group(1) if m_v else ""
                        prefix = "yt"
                    it_id = f"yt_{vid}" if (source == "YOUTUBE" and vid) else f"{prefix}_{hid(link or title)}"
                    out.append(build_item(id_=it_id, source=source, author=src_n[:80], text=title[:400], url=link, ts=ts_v, video_id=vid))
                out.sort(key=lambda x: x.get("ts", 0), reverse=True)
                return out
            except Exception:
                continue
        return []

    return await swr(cache_key, 1800, factory, force=False, min_gap=180)


async def _fetch_gn_rss_items(
    q: str,
    lang: str,
    source: str = "NEWS",
    author_override: str = "",
    limit: int = 35,
    date_window: Optional[Tuple[str, str]] = None,
    kw_hint: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """
    429-Proof Multi-Engine News Fetcher:
      1) Paced Google News RSS (0.7s gap + 4-min circuit breaker on 429/503)
      2) Automatic Bing News RSS bypass (zero 429 on Render!)
      3) Direct Rajasthan Publisher RSS feeds (Amar Ujala, Hindustan, NBT, Zee, News18, TOI, HT, IE, The Hindu)
      4) Serper /news emergency fallback (only if Tiers 1-3 return < 4 items)
    """
    global _GN_COOLDOWN_UNTIL, _GN_LAST_CALL_TS, _GN_LOCK
    eff_dw = date_window or _extract_query_date_window(q)
    hl = "hi&gl=IN&ceid=IN:hi" if lang == "hi" else "en-IN&gl=IN&ceid=IN:en"
    gn_url = f"https://news.google.com/rss/search?q={urllib.parse.quote(q)}&hl={hl}"

    # Tier 1: Try Google News RSS ONLY when not in 429 cooldown, strictly paced to prevent burst bans
    now_t = time.time()
    if now_t >= _GN_COOLDOWN_UNTIL:
        if _GN_LOCK is None:
            _GN_LOCK = asyncio.Lock()
        try:
            async with _GN_LOCK:
                if time.time() >= _GN_COOLDOWN_UNTIL:
                    wait = 0.70 - (time.time() - _GN_LAST_CALL_TS)
                    if wait > 0:
                        await asyncio.sleep(wait)
                    _GN_LAST_CALL_TS = time.time()
                    r = await _sem_get(gn_url, kind="news", headers=_next_news_headers(lang), timeout=8)
                else:
                    r = None
            if r is not None:
                if r.status_code in (429, 503) or (r.status_code == 200 and b"<html" in (r.content or b"")[:300].lower()):
                    _GN_COOLDOWN_UNTIL = time.time() + 240
                    log.warning("Google News RSS %s -> 4m circuit breaker engaged; switching to Bing/Direct RSS bypass!", r.status_code)
                elif r.status_code == 200 and r.content:
                    parsed = await asyncio.to_thread(feedparser.parse, r.content)
                    gn_items = _parse_rss_entries_common(
                        parsed.entries, source=source, author_override=author_override,
                        limit=limit, date_window=eff_dw, max_age_days=4.0 if not eff_dw else 30.0,
                    )
                    if gn_items:
                        return gn_items
        except Exception as e:
            low_e = str(e).lower()
            if "429" in low_e or "too many" in low_e or "503" in low_e:
                _GN_COOLDOWN_UNTIL = time.time() + 240
                log.warning("Google News RSS rate-limited -> 4m circuit breaker engaged; using Bing/Direct RSS!")

    # Tier 2: Bing News RSS Bypass (100% free, unlimited, no Render IP 429!)
    combined: List[Dict[str, Any]] = []
    seen_ids: Set[str] = set()
    bing_items = await _fetch_bing_news_rss(
        q, lang=lang, source=source, author_override=author_override, limit=limit, date_window=eff_dw,
    )
    for it in bing_items:
        if it["id"] not in seen_ids:
            seen_ids.add(it["id"])
            combined.append(it)

    # Tier 3: Direct Rajasthan Publisher RSS Feeds (for NEWS when live or if Bing returned few items)
    if source == "NEWS" and not eff_dw and len(combined) < min(limit, 15):
        direct_pool = await get_direct_rj_news(lang, force=False)
        terms = kw_hint or [
            w for w in re.findall(r"[A-Za-z]{3,}|[\u0900-\u097F]{2,}", _clean_query_for_bing(q, lang))
            if w.lower() not in ("or", "and", "site", "rajasthan", "राजस्थान", "news", "समाचार")
        ][:8]
        matched_direct: List[Dict[str, Any]] = []
        general_direct: List[Dict[str, Any]] = []
        for it in direct_pool:
            if it["id"] in seen_ids:
                continue
            if terms and matches_any_keyword(f"{it.get('text', '')} {it.get('author', '')}", terms):
                matched_direct.append(it)
            else:
                general_direct.append(it)
        for it in matched_direct:
            seen_ids.add(it["id"])
            combined.append(it)
            if len(combined) >= limit:
                break
        # If this is a broad Rajasthan/default query (not a narrow site: query), fill with fresh state headlines
        if "site:" not in (q or "").lower() and len(combined) < min(limit, 15):
            for it in general_direct:
                seen_ids.add(it["id"])
                combined.append(it)
                if len(combined) >= limit:
                    break

    # Tier 4: Emergency Serper /news backup (ONLY when Tiers 1-3 returned < 4 items)
    if len(combined) < 4 and source in ("NEWS", "NEWSPAPER"):
        serp_items = await _fetch_serper_news_fallback(
            q, lang=lang, source=source, author_override=author_override, limit=min(10, limit), date_window=eff_dw,
        )
        for it in serp_items:
            if it["id"] not in seen_ids:
                seen_ids.add(it["id"])
                combined.append(it)

    combined.sort(key=lambda x: x.get("ts", 0), reverse=True)
    return combined[:limit]


async def get_news(kw: List[str], lang: str, date_window: Optional[Tuple[str, str]], force: bool = False):
    top = kw[:5] or ["Rajasthan government", "Bhajanlal Sharma", "Jaipur"]
    expanded: List[str] = []
    seen_gn: Set[str] = set()
    for k in top:
        vars_k = expand_keyword_variants(k, include_bilingual=True, max_variants=4)
        if lang == "hi":
            # Put Devanagari Hindi variants FIRST for Hindi news search, plus English fallback
            hi_v = [v for v in vars_k if DEVANAGARI.search(v)]
            en_v = [v for v in vars_k if not DEVANAGARI.search(v)]
            ordered_v = (hi_v[:2] + en_v[:1]) if hi_v else vars_k[:2]
        else:
            en_v = [v for v in vars_k if not DEVANAGARI.search(v)]
            hi_v = [v for v in vars_k if DEVANAGARI.search(v)]
            ordered_v = (en_v[:2] + hi_v[:1]) if en_v else vars_k[:2]
        for v in ordered_v:
            vl = v.lower()
            if vl not in seen_gn:
                seen_gn.add(vl)
                expanded.append(_fmt_x_term(v))
    geo_suf = "राजस्थान" if lang == "hi" else "Rajasthan"
    kw_part = "(" + " OR ".join(expanded[:8]) + f") {geo_suf}"
    q = f"{kw_part} after:{date_window[0]} before:{date_window[1]}" if date_window else f"{kw_part} when:1d"
    key, name = f"gn:{lang}:{q}", f"Google News {lang.upper()}"

    async def factory():
        prev = (CACHE.get(key) or {}).get("val", [])
        try:
            items = await _fetch_gn_rss_items(q, lang=lang, source="NEWS", limit=35, date_window=date_window, kw_hint=top)
            # Also blend fresh Direct Publisher RSS headlines on live default feed so EN & HI news stay rich even during GN cooldown!
            if not date_window and len(items) < 25:
                direct_items = await get_direct_rj_news(lang, force=False)
                seen_k = {it["id"] for it in items}
                for d_it in direct_items:
                    if d_it["id"] not in seen_k:
                        seen_k.add(d_it["id"])
                        items.append(d_it)
                        if len(items) >= 35:
                            break
                items.sort(key=lambda x: x.get("ts", 0), reverse=True)
            if items:
                health_ok(name, len(items))
                return items
            if prev:
                health_ok(name, len(prev))
                return prev
            health_fail(name, "No recent items returned by news sources")
            return prev
        except Exception as e:
            health_fail(name, e)
            return prev

    return await swr(key, 900 if date_window else 300, factory, force=force, min_gap=25)


async def _read_rss(name: str, url: str, source: str, limit: int = 12) -> List[Dict[str, Any]]:
    r = await _sem_get(url, kind="news", headers=_next_news_headers("hi"), timeout=8)
    r.raise_for_status()
    parsed = await asyncio.to_thread(feedparser.parse, r.content)
    out = []
    for e in parsed.entries[:limit]:
        title = clean_text(e.get("title", ""))
        if "news.google.com" in url and " - " in title:
            title = title.rsplit(" - ", 1)[0].strip()
        if title:
            link = e.get("link", "")
            pub = e.get("published") or e.get("updated") or e.get("published_parsed") or e.get("updated_parsed") or ""
            ts_val = parse_timestamp(pub)
            if ts_val is None:
                continue
            out.append(build_item(id_=f"{source.lower()}_{hid(link or title)}", source=source, author=name, text=title, url=link, ts=ts_val))
    return out


async def get_papers(force: bool):
    async def factory():
        prev = (CACHE.get("papers") or {}).get("val", [])

        async def _one_default_paper(pname: str, dom: str, direct_rss: str) -> List[Dict[str, Any]]:
            # 1) Try Direct Publisher RSS first (0% Google 429 risk!)
            items: List[Dict[str, Any]] = []
            if direct_rss:
                try:
                    items = await _read_rss(pname, direct_rss, "NEWSPAPER", limit=15)
                except Exception:
                    items = []
            # 2) Supplement / fallback via 429-proof _fetch_gn_rss_items (Google -> Bing News site:domain -> Serper)
            if len(items) < 6:
                try:
                    extra_p = await _fetch_gn_rss_items(
                        f"site:{dom} राजस्थान when:1d", lang="hi", source="NEWSPAPER",
                        author_override=pname, limit=15,
                    )
                    seen_p = {it["id"] for it in items}
                    for it in extra_p:
                        if it["id"] not in seen_p:
                            seen_p.add(it["id"])
                            items.append(it)
                except Exception as e:
                    if not items:
                        health_fail(pname, e)
                        return [i for i in prev if i["author"] == pname]
            items.sort(key=lambda x: x.get("ts", 0), reverse=True)
            if items:
                health_ok(pname, len(items))
                return items[:15]
            prev_p = [i for i in prev if i["author"] == pname]
            if prev_p:
                health_ok(pname, len(prev_p))
            return prev_p

        async def _one_env_paper(n: str, u: str) -> List[Dict[str, Any]]:
            try:
                items = await _read_rss(n, u, "NEWSPAPER")
                health_ok(n, len(items))
                return items
            except Exception as e:
                health_fail(n, e)
                return [i for i in prev if i["author"] == n]

        tasks: List[Awaitable[Any]] = [_one_default_paper(n, d, u) for n, d, u in DIRECT_PAPER_TARGETS]
        for n, u in parse_feed_env("PAPER_FEEDS"):
            tasks.append(_one_env_paper(n, u))
        tasks.append(
            asyncio.wait_for(
                crawl_module.scrape_rajasthan_papers_via_crawler(
                    _sem_get, _sem_post, force=force, build_item_fn=build_item, health_ok_fn=health_ok,
                ),
                timeout=9.0,
            )
        )
        res_all = await asyncio.gather(*tasks, return_exceptions=True)
        merged: List[Dict[str, Any]] = []
        seen_pid: Set[str] = set()
        for b in res_all:
            if isinstance(b, list):
                for it in b:
                    if isinstance(it, dict) and it.get("id") and it["id"] not in seen_pid:
                        seen_pid.add(it["id"])
                        merged.append(it)
        merged.sort(key=lambda x: float(x.get("ts", 0)), reverse=True)
        return merged

    return await swr("papers", 420, factory, force=force, min_gap=45)


async def get_extra(force: bool):
    if not EXTRA_FEEDS:
        return []
    async def factory():
        prev = (CACHE.get("extra") or {}).get("val", [])
        async def one(n, u):
            src, label = ("FACEBOOK", n[3:].strip()) if n.upper().startswith("FB:") else (("INSTAGRAM", n[3:].strip()) if n.upper().startswith("IG:") else ("NEWS", n))
            try:
                items = await _read_rss(label, u, src)
                health_ok(n, len(items))
                return items
            except Exception as e:
                health_fail(n, e)
                return [i for i in prev if i["author"] == label]
        return [i for b in await asyncio.gather(*(one(n, u) for n, u in EXTRA_FEEDS)) for i in b]
    return await swr("extra", 600, factory, force=force, min_gap=60)


def _extract_yt_channel_videos_html(html_text: str, channel_name: str, max_items: int = 15, max_age_s: float = 4 * 86400) -> List[Dict[str, Any]]:
    """Extracts recent videos directly from a YouTube channel /videos page (ytInitialData) when videos.xml returns 503."""
    m = re.search(r"var ytInitialData\s*=\s*(\{.*?\});\s*</script>", html_text or "", re.S)
    if not m:
        m = re.search(r'ytInitialData"\s*\]\s*=\s*(\{.*?\});', html_text or "", re.S)
    if not m:
        return []
    try:
        data = _json_loads(m.group(1))
    except Exception:
        return []

    now_ts = time.time()
    out: List[Dict[str, Any]] = []
    seen: Set[str] = set()

    def _walk(node: Any):
        if len(out) >= max_items:
            return
        if isinstance(node, dict):
            vr = node.get("videoRenderer") or node.get("gridVideoRenderer")
            if isinstance(vr, dict):
                vid = str(vr.get("videoId") or "").strip()
                if len(vid) == 11 and vid not in seen and not vr.get("upcomingEventData"):
                    title = clean_text(_yt_text(vr.get("title")))
                    if title:
                        pub_txt = _yt_text(vr.get("publishedTimeText"))
                        ts_val = _parse_relative_date(pub_txt) if pub_txt else None
                        if ts_val is None:
                            a11y_lbl = (((vr.get("title") or {}).get("accessibility") or {}).get("accessibilityData") or {}).get("label") or ""
                            ts_val = _yt_parse_a11y_date(str(a11y_lbl), channel_name)
                        is_live = _yt_is_live_renderer(vr)
                        if ts_val is None and is_live:
                            ts_val = now_ts
                        if ts_val is not None and (now_ts - ts_val) <= max_age_s:
                            seen.add(vid)
                            it = build_item(
                                id_=f"yt_{vid}", source="YOUTUBE", author=channel_name,
                                text=title[:400], url=f"https://www.youtube.com/watch?v={vid}",
                                ts=ts_val, video_id=vid,
                            )
                            if is_live:
                                it["is_live"] = True
                            out.append(it)
            for v in node.values():
                if isinstance(v, (dict, list)):
                    _walk(v)
        elif isinstance(node, list):
            for x in node:
                if isinstance(x, (dict, list)):
                    _walk(x)

    _walk(data)
    out.sort(key=lambda x: x.get("ts", 0), reverse=True)
    return out


async def get_youtube(force: bool):
    async def factory():
        prev = (CACHE.get("yt") or {}).get("val", [])

        async def one(name, cid):
            last_err = None
            max_age_s = max(RETENTION_DAYS, 3) * 86400

            # Tier 1: Official YouTube Atom Feed (with YT consent headers)
            try:
                r = await _sem_get(f"https://www.youtube.com/feeds/videos.xml?channel_id={cid}", kind="yt", headers=YT_LIVE_HEADERS, timeout=8)
                if r.status_code == 200 and r.content and b"<entry>" in r.content:
                    parsed = await asyncio.to_thread(feedparser.parse, r.content)
                    out = []
                    for e in parsed.entries[:15]:
                        vid, link = str(e.get("yt_videoid", "") or ""), e.get("link", "")
                        yt_ts = parse_timestamp(e.get("published") or e.get("updated"))
                        if yt_ts is None or (time.time() - yt_ts) > max_age_s:
                            continue
                        out.append(build_item(id_=f"yt_{vid or hid(link)}", source="YOUTUBE", author=name, text=e.get("title", ""), url=link, ts=yt_ts, video_id=vid))
                    if out:
                        health_ok(f"YT {name}", len(out))
                        return out
                else:
                    last_err = f"RSS HTTP {r.status_code}"
            except Exception as e:
                last_err = e

            # Tier 2: Direct YouTube Channel /videos HTML parser (bypasses videos.xml 503 outages!)
            try:
                r2 = await _sem_get(f"https://www.youtube.com/channel/{cid}/videos?hl=en&gl=IN", kind="yt", headers=YT_LIVE_HEADERS, timeout=10)
                if r2.status_code == 200 and r2.text:
                    html_vids = _extract_yt_channel_videos_html(r2.text, name, max_items=15, max_age_s=max_age_s)
                    if html_vids:
                        health_ok(f"YT {name}", len(html_vids))
                        return html_vids
            except Exception as e2:
                last_err = last_err or e2

            # Tier 3: Zero-503 Bing News / YouTube Search fallback (EN + HI unquoted)
            for b_lang, b_q in (
                ("en", f"site:youtube.com {name} Rajasthan"),
                ("hi", f"site:youtube.com {name} राजस्थान"),
            ):
                try:
                    bing_vids = await _fetch_bing_news_rss(
                        b_q, lang=b_lang, source="YOUTUBE", author_override=name, limit=12,
                    )
                    if bing_vids:
                        health_ok(f"YT {name}", len(bing_vids))
                        return bing_vids
                except Exception as e3:
                    last_err = last_err or e3

            # Tier 4: YouTube Search page fallback for channel name (Today)
            try:
                u_srch = f"https://www.youtube.com/results?search_query={urllib.parse.quote(name + ' Rajasthan news')}&sp=EgIIAg%3D%3D&hl=en&gl=IN"
                r4 = await _sem_get(u_srch, kind="yt", headers=YT_LIVE_HEADERS, timeout=9)
                if r4.status_code == 200 and r4.text:
                    ver_vids, _ = _extract_yt_search_videos(r4.text, max_items=10, max_age_s=max_age_s)
                    for it in ver_vids:
                        it["author"] = name
                    if ver_vids:
                        health_ok(f"YT {name}", len(ver_vids))
                        return ver_vids
            except Exception as e4:
                last_err = last_err or e4

            cached_c = [i for i in prev if i["author"] == name]
            if cached_c:
                health_ok(f"YT {name}", len(cached_c))
                return cached_c
            health_fail(f"YT {name}", last_err or "YouTube feed temporarily unavailable")
            return []

        return [i for b in await asyncio.gather(*(one(n, c) for n, c in YOUTUBE_CHANNELS)) for i in b]
    return await swr("yt", 360, factory, force=force, min_gap=45)


_YT_WATCH_DATE_CACHE: Dict[str, Tuple[float, Optional[float]]] = {}  # vid -> (fetched_at, publish_ts_or_None)


def _yt_text(obj: Any) -> str:
    """Safely extracts text from YouTube JSON nodes ({simpleText} or {runs:[{text}]} or {content})."""
    if not obj:
        return ""
    if isinstance(obj, str):
        return obj.strip()
    if isinstance(obj, dict):
        if obj.get("simpleText"):
            return str(obj["simpleText"]).strip()
        if obj.get("content"):
            return str(obj["content"]).strip()
        runs = obj.get("runs")
        if isinstance(runs, list):
            return "".join(str(r.get("text") or "") for r in runs if isinstance(r, dict)).strip()
    return ""


def _yt_parse_a11y_date(label: str, author: str = "") -> Optional[float]:
    """Extracts relative publish time ('5 hours ago', '1 day ago', etc.) from YouTube accessibility labels."""
    s = clean_text(label or "")
    if not s:
        return None
    tail = s
    if author and author.lower() in s.lower():
        idx = s.lower().rfind(author.lower())
        tail = s[idx + len(author):]
    m_ago = re.search(
        r"\b(\d+|a|an)\s*(sec|secs|second|seconds|min|mins|minute|minutes|hr|hrs|hour|hours|day|days|wk|wks|week|weeks|mo|mos|month|months|yr|yrs|year|years|s|m|h|d|w)\s+ago\b",
        tail, re.I,
    )
    if m_ago:
        return _parse_relative_date(m_ago.group(0))
    m_hi = _FB_REL_HI_RX.search(tail)
    if m_hi:
        return _parse_relative_date(m_hi.group(0))
    return None


def _yt_is_live_renderer(vr: Dict[str, Any]) -> bool:
    for b in (vr.get("badges") or []):
        mb = (b.get("metadataBadgeRenderer") or {}) if isinstance(b, dict) else {}
        st = str(mb.get("style") or "").upper()
        lbl = str(mb.get("label") or "").upper()
        if "LIVE_NOW" in st or lbl == "LIVE":
            return True
    for ov in (vr.get("thumbnailOverlays") or []):
        tsr = (ov.get("thumbnailOverlayTimeStatusRenderer") or {}) if isinstance(ov, dict) else {}
        if str(tsr.get("style") or "").upper() == "LIVE":
            return True
    vc = _yt_text(vr.get("viewCountText")).lower()
    if "watching" in vc or "देख रहे" in vc:
        return True
    return False


def _extract_yt_search_videos(html_text: str, max_items: int = 16, max_age_s: float = 4 * 86400) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Extracts verified-date YouTube videos + undated candidates from YouTube search HTML (ytInitialData).
    Returns (verified_items, undated_candidates) so undated videos are verified via watch page and NEVER shown as 'Date unverified'!
    """
    m = re.search(r"var ytInitialData\s*=\s*(\{.*?\});\s*</script>", html_text or "", re.S)
    if not m:
        m = re.search(r'ytInitialData"\s*\]\s*=\s*(\{.*?\});', html_text or "", re.S)
    if not m:
        return [], []
    try:
        data = _json_loads(m.group(1))
    except Exception:
        return [], []

    now_ts = time.time()
    verified: List[Dict[str, Any]] = []
    undated: List[Dict[str, Any]] = []
    seen_vids: Set[str] = set()

    def _walk(node: Any):
        if len(verified) >= max_items and len(undated) >= 8:
            return
        if isinstance(node, dict):
            vr = node.get("videoRenderer")
            if isinstance(vr, dict):
                vid = str(vr.get("videoId") or "").strip()
                if len(vid) == 11 and vid not in seen_vids and not vr.get("upcomingEventData"):
                    title = clean_text(_yt_text(vr.get("title")))
                    author = clean_text(_yt_text(vr.get("ownerText") or vr.get("longBylineText"))) or "YouTube News"
                    if title:
                        seen_vids.add(vid)
                        pub_txt = _yt_text(vr.get("publishedTimeText"))
                        ts_val = _parse_relative_date(pub_txt) if pub_txt else None
                        if ts_val is None:
                            a11y_lbl = (((vr.get("title") or {}).get("accessibility") or {}).get("accessibilityData") or {}).get("label") or ""
                            ts_val = _yt_parse_a11y_date(str(a11y_lbl), author)
                        is_live_now = _yt_is_live_renderer(vr)
                        if ts_val is None and is_live_now:
                            ts_val = now_ts

                        if ts_val is not None:
                            if (now_ts - ts_val) <= max_age_s:
                                it = build_item(
                                    id_=f"yt_{vid}", source="YOUTUBE", author=author[:80],
                                    text=title[:400], url=f"https://www.youtube.com/watch?v={vid}",
                                    ts=ts_val, video_id=vid,
                                )
                                if is_live_now:
                                    it["is_live"] = True
                                verified.append(it)
                        elif len(undated) < 10:
                            undated.append({"vid": vid, "author": author[:80], "title": title[:400]})
            for v in node.values():
                if isinstance(v, (dict, list)):
                    _walk(v)
        elif isinstance(node, list):
            for x in node:
                if isinstance(x, (dict, list)):
                    _walk(x)

    _walk(data)
    verified.sort(key=lambda x: x.get("ts", 0), reverse=True)
    return verified, undated


async def _verify_yt_watch_date(vid: str) -> Optional[float]:
    """Fetches exact ISO datePublished / uploadDate from YouTube watch page (cached 24h) so dates are 100% verified."""
    if not vid or len(vid) != 11:
        return None
    ent = _YT_WATCH_DATE_CACHE.get(vid)
    if ent and (time.time() - ent[0]) < 86400:
        return ent[1]
    try:
        r = await _sem_get(f"https://www.youtube.com/watch?v={vid}&hl=en", kind="yt", headers=YT_LIVE_HEADERS, timeout=6)
        if r.status_code == 200 and r.text:
            body = r.text
            for pat in (
                r'<meta\s+itemprop="datePublished"\s+content="([^"]+)"',
                r'<meta\s+itemprop="uploadDate"\s+content="([^"]+)"',
                r'"publishDate"\s*:\s*"([^"]+)"',
                r'"uploadDate"\s*:\s*"([^"]+)"',
            ):
                m = re.search(pat, body)
                if m:
                    ts_v = parse_timestamp(m.group(1))
                    if ts_v is not None:
                        _YT_WATCH_DATE_CACHE[vid] = (time.time(), ts_v)
                        if len(_YT_WATCH_DATE_CACHE) > 600:
                            for old_k in list(_YT_WATCH_DATE_CACHE)[:150]:
                                _YT_WATCH_DATE_CACHE.pop(old_k, None)
                        return ts_v
    except Exception as e:
        log.debug("YT watch date verify(%s) skip: %s", vid, e)
    _YT_WATCH_DATE_CACHE[vid] = (time.time(), None)
    return None


async def get_division_web_news(div_key: str, date_window: Optional[Tuple[str, str]], force: bool = False) -> List[Dict[str, Any]]:
    """On-demand latest Hindi & English Web News across ALL districts of the selected Division."""
    en_terms, hi_terms = division_district_aliases(div_key)
    if not en_terms and not hi_terms:
        return []
    win_tag = f"{date_window[0]}:{date_window[1]}" if date_window else "live"
    cache_key = f"div_web:{div_key}:{win_tag}"

    async def factory():
        prev = (CACHE.get(cache_key) or {}).get("val", [])
        time_q = f"after:{date_window[0]} before:{date_window[1]}" if date_window else "when:1d"
        queries: List[Tuple[str, str]] = []
        hi_chunk = [_fmt_x_term(t) for t in hi_terms[:6]]
        en_chunk = [_fmt_x_term(t) for t in en_terms[:6]]
        if hi_chunk:
            queries.append(("hi", f"({' OR '.join(hi_chunk)}) राजस्थान {time_q}"))
        if en_chunk:
            queries.append(("en", f"({' OR '.join(en_chunk)}) Rajasthan {time_q}"))
        pol_hi_dists = " OR ".join(_fmt_x_term(t) for t in (hi_terms[:4] or [div_key]))
        queries.append(("hi", f"({pol_hi_dists}) (भाजपा OR कांग्रेस OR विधायक OR सांसद OR मंत्री OR सरकार) {time_q}"))
        # Multi-portal sweep across major Rajasthan Hindi & English news portals!
        queries.append(("hi", f"({pol_hi_dists}) (site:amarujala.com OR site:livehindustan.com OR site:news18.com OR site:etvbharat.com OR site:abplive.com OR site:navbharattimes.indiatimes.com) {time_q}"))
        en_top3 = " OR ".join(_fmt_x_term(t) for t in (en_terms[:3] or [div_key]))
        queries.append(("en", f"({en_top3}) (site:timesofindia.indiatimes.com OR site:hindustantimes.com OR site:indianexpress.com OR site:firstindianews.com OR site:ndtv.com) {time_q}"))

        results = await asyncio.gather(
            *(_fetch_gn_rss_items(q, lang=lng, source="NEWS", limit=25) for lng, q in queries),
            return_exceptions=True,
        )
        items: List[Dict[str, Any]] = []
        for res in results:
            if isinstance(res, list):
                items.extend(res)
        # Blend matching live items from direct Rajasthan portal RSS caches (Amar Ujala, Hindustan, NBT, News18, Zee, ABP, TOI, HT, IE, The Hindu, First India)
        if not date_window:
            try:
                d_hi, d_en = await asyncio.gather(get_direct_rj_news("hi", force=False), get_direct_rj_news("en", force=False), return_exceptions=True)
                for dp in (d_hi, d_en):
                    if isinstance(dp, list):
                        for dit in dp:
                            if item_matches_division(dit, div_key) and not dit.get("ts_approx"):
                                items.append(dit)
            except Exception:
                pass

        if not date_window and len(items) < 6 and hi_terms:
            fb_q = f"({' OR '.join(_fmt_x_term(t) for t in hi_terms[:4])}) राजस्थान when:2d"
            try:
                items.extend(await _fetch_gn_rss_items(fb_q, lang="hi", source="NEWS", limit=25))
            except Exception:
                pass

        tagged = _tag_division_items(items, div_key)
        if tagged:
            health_ok(f"Div Web ({div_key})", len(tagged))
            return tagged
        return prev

    return await swr(cache_key, 900 if date_window else 360, factory, force=force, min_gap=12)


async def get_division_papers(div_key: str, date_window: Optional[Tuple[str, str]], force: bool = False) -> List[Dict[str, Any]]:
    """On-demand Division Newspaper search across Dainik Bhaskar, Rajasthan Patrika & Zee News Rajasthan."""
    en_terms, hi_terms = division_district_aliases(div_key)
    if not hi_terms and not en_terms:
        return []
    win_tag = f"{date_window[0]}:{date_window[1]}" if date_window else "live"
    cache_key = f"div_paper:{div_key}:{win_tag}"

    async def factory():
        prev = (CACHE.get(cache_key) or {}).get("val", [])
        time_q = f"after:{date_window[0]} before:{date_window[1]}" if date_window else "when:1d"
        hi_part = " OR ".join(_fmt_x_term(t) for t in (hi_terms[:6] or en_terms[:5]))
        paper_targets = [
            ("Dainik Bhaskar", "bhaskar.com"),
            ("Rajasthan Patrika", "patrika.com"),
            ("Zee News Rajasthan", "zeenews.india.com"),
        ]

        async def _one_paper(pname: str, dom: str) -> List[Dict[str, Any]]:
            q1 = f"site:{dom} ({hi_part}) {time_q}"
            rows = await _fetch_gn_rss_items(q1, lang="hi", source="NEWSPAPER", author_override=pname, limit=20)
            if not date_window and len(rows) < 3:
                q2 = f"site:{dom} ({hi_part}) when:2d"
                rows = await _fetch_gn_rss_items(q2, lang="hi", source="NEWSPAPER", author_override=pname, limit=20)
            return rows

        paper_tasks: List[Awaitable[Any]] = [_one_paper(n, d) for n, d in paper_targets]
        if not date_window:
            paper_tasks.append(
                asyncio.wait_for(
                    crawl_module.scrape_rajasthan_papers_via_crawler(
                        _sem_get, _sem_post, division=div_key, hi_terms=hi_terms, en_terms=en_terms,
                        force=force, build_item_fn=build_item, health_ok_fn=health_ok,
                    ),
                    timeout=8.0,
                )
            )
        results = await asyncio.gather(*paper_tasks, return_exceptions=True)
        items: List[Dict[str, Any]] = []
        for res in results:
            if isinstance(res, list):
                items.extend(res)
        tagged = _tag_division_items(items, div_key)
        if tagged:
            health_ok(f"Div Papers ({div_key})", len(tagged))
            return tagged
        return prev

    return await swr(cache_key, 900 if date_window else 480, factory, force=force, min_gap=15)


async def get_division_youtube(div_key: str, date_window: Optional[Tuple[str, str]], force: bool = False) -> List[Dict[str, Any]]:
    """On-demand Division YouTube videos via direct YouTube Today search + site:youtube.com RSS + Rajasthan channels."""
    en_terms, hi_terms = division_district_aliases(div_key)
    if not en_terms and not hi_terms:
        return []
    win_tag = f"{date_window[0]}:{date_window[1]}" if date_window else "live"
    cache_key = f"div_yt:{div_key}:{win_tag}"

    async def factory():
        prev = (CACHE.get(cache_key) or {}).get("val", [])
        items: List[Dict[str, Any]] = []

        async def _yt_direct_search(query_str: str, sp_code: str, max_age_s: float = 48 * 3600) -> List[Dict[str, Any]]:
            try:
                url = f"https://www.youtube.com/results?search_query={urllib.parse.quote(query_str)}&sp={sp_code}&hl=en&gl=IN"
                r = await _sem_get(url, kind="yt", headers=YT_LIVE_HEADERS, timeout=9)
                if r.status_code == 200:
                    verified, undated = _extract_yt_search_videos(r.text, max_items=12, max_age_s=max_age_s)
                    # If search cards omitted publishedTimeText, verify exact uploadDate from watch page (and drop old/undated!)
                    if undated and len(verified) < 10:
                        cands = undated[:6]
                        dts = await asyncio.gather(*(_verify_yt_watch_date(c["vid"]) for c in cands), return_exceptions=True)
                        now_v = time.time()
                        for c, ts_v in zip(cands, dts):
                            if isinstance(ts_v, (int, float)) and ts_v > 0 and (now_v - ts_v) <= max_age_s:
                                verified.append(build_item(
                                    id_=f"yt_{c['vid']}", source="YOUTUBE", author=c["author"],
                                    text=c["title"], url=f"https://www.youtube.com/watch?v={c['vid']}",
                                    ts=float(ts_v), video_id=c["vid"],
                                ))
                    verified.sort(key=lambda x: x.get("ts", 0), reverse=True)
                    return verified
            except Exception as e:
                log.debug("YT direct div search(%s) skip: %s", div_key, e)
            return []

        async def _yt_rss_search() -> List[Dict[str, Any]]:
            time_q = f"after:{date_window[0]} before:{date_window[1]}" if date_window else "when:2d"
            terms_mix = list(dict.fromkeys((hi_terms[:3] or []) + (en_terms[:3] or [])))
            q_yt = f"site:youtube.com ({' OR '.join(_fmt_x_term(t) for t in terms_mix)}) news {time_q}"
            try:
                return await _fetch_gn_rss_items(q_yt, lang="hi", source="YOUTUBE", limit=18)
            except Exception:
                return []

        tasks: List[Awaitable[Any]] = [_yt_rss_search()]
        if not date_window:
            tasks.append(_yt_direct_search(f"{div_key} news Rajasthan", "EgIIAg%3D%3D"))
            if hi_terms:
                tasks.append(_yt_direct_search(f"{hi_terms[0]} ताजा खबर राजस्थान", "EgIIAg%3D%3D"))

        results = await asyncio.gather(*tasks, return_exceptions=True)
        for res in results:
            if isinstance(res, list):
                items.extend(res)

        if not date_window and len(items) < 3:
            items.extend(await _yt_direct_search(f"{div_key} news Rajasthan", "EgIIAw%3D%3D", max_age_s=4 * 86400))

        seen_v: Set[str] = set()
        dedup_yt: List[Dict[str, Any]] = []
        for it in sorted(items, key=lambda x: x.get("ts", 0), reverse=True):
            if it["id"] not in seen_v:
                seen_v.add(it["id"])
                dedup_yt.append(it)

        tagged = _tag_division_items(dedup_yt, div_key)
        if tagged:
            health_ok(f"Div YT ({div_key})", len(tagged))
            return tagged
        return prev

    return await swr(cache_key, 900 if date_window else 480, factory, force=force, min_gap=20)


async def get_division_fb(div_key: str, force: bool = False) -> List[Dict[str, Any]]:
    """On-demand Division Facebook search via Serper (EN+HI 24h -> 7d fallback) + ScrapeCreators Reels."""
    en_terms, hi_terms = division_district_aliases(div_key)
    if not en_terms and not hi_terms:
        return []
    cache_key = f"div_fb:{div_key}"

    async def factory():
        prev = (CACHE.get(cache_key) or {}).get("val", [])
        items: List[Dict[str, Any]] = []
        if fb_gql_module.FGS_INSTALLED and fb_gql_module.get_fb_cookie_pool() and not is_fb_gql_paused():
            div_ldr_top = [ld.get("name", "") for ld in get_division_leaders(div_key)[:2] if ld.get("name")]
            fb_div_queries = [f"{div_key} BJP Congress MLA news Rajasthan"]
            if div_ldr_top:
                fb_div_queries.append(f"{div_ldr_top[0]} {div_key} Rajasthan")
            for fq in fb_div_queries:
                try:
                    gql_items, _ = await fb_gql_module.search_fb_gql(
                        fq,
                        scope="posts", rajasthan_only=False, max_items=14, force=force,
                        build_item_fn=build_item, parse_ts_fn=parse_timestamp,
                        health_ok_fn=health_ok, health_fail_fn=health_fail,
                    )
                    items.extend(gql_items)
                except Exception:
                    pass
        if get_serper_keys():
            q_en = f"({' OR '.join(en_terms[:4])}) (news OR BJP OR Congress OR CM OR MLA OR govt OR police)"
            q_hi = f"({' OR '.join(hi_terms[:4])}) (समाचार OR भाजपा OR कांग्रेस OR सरकार OR विधायक OR पुलिस)"
            res_en, res_hi = await asyncio.gather(
                _fb_search_serper_direct(q_en, scope="all", window="24h", rajasthan_only=True, force=force, page_num=1, hl_lang="en"),
                _fb_search_serper_direct(q_hi, scope="all", window="24h", rajasthan_only=True, force=force, page_num=1, hl_lang="hi"),
                return_exceptions=True,
            )
            for r in (res_en, res_hi):
                if isinstance(r, tuple) and r[0]:
                    items.extend(r[0])
            if len(items) < 3:
                try:
                    r7, _, _ = await _fb_search_serper_direct(q_en, scope="all", window="7d", rajasthan_only=True, force=force, page_num=1, hl_lang="en")
                    items.extend(r7)
                except Exception:
                    pass
        if len(items) < 12:
            try:
                hi_div_q = f"{hi_terms[0] if hi_terms else div_key} राजस्थान समाचार"
                cr_en_d, cr_hi_d = await asyncio.gather(
                    crawl_module.search_fb_via_crawler(
                        f"{div_key} news BJP Congress", _sem_get, _sem_post, scope="all", rajasthan_only=True,
                        max_items=12, force=force, window="7d", build_item_fn=build_item, enrich_fn=enrich_item,
                        health_ok_fn=health_ok, health_fail_fn=health_fail,
                    ),
                    crawl_module.search_fb_via_crawler(
                        hi_div_q, _sem_get, _sem_post, scope="all", rajasthan_only=False,
                        max_items=10, force=force, window="7d", build_item_fn=build_item, enrich_fn=enrich_item,
                        health_ok_fn=health_ok, health_fail_fn=health_fail,
                    ),
                    return_exceptions=True,
                )
                for cr_r in (cr_en_d, cr_hi_d):
                    if isinstance(cr_r, tuple) and isinstance(cr_r[0], list):
                        items.extend(it for it in cr_r[0] if not it.get("ts_approx"))
            except Exception:
                pass
        if SCRAPECREATORS_API_KEY:
            try:
                rsc, _, _ = await _fb_search_scrapecreators_videos(f"{div_key} Rajasthan", window="7d", rajasthan_only=True, force=force)
                items.extend(rsc)
            except Exception:
                pass

        seen_fb: Set[str] = set()
        dedup_fb: List[Dict[str, Any]] = []
        for it in sorted(items, key=lambda x: x.get("ts", 0), reverse=True):
            if it.get("ts_approx") and not it.get("manual") and it.get("fb_kind") != "clipped":
                continue
            if fb_gql_module.is_fb_page_description_junk(it.get("text", ""), it.get("url", "")):
                continue
            if it["id"] not in seen_fb:
                # Filter out random non-political/non-news junk posts on Division FB!
                if not fb_gql_module.is_political_or_news_fb(it.get("text", ""), it.get("author", "")):
                    continue
                seen_fb.add(it["id"])
                dedup_fb.append(it)
        tagged = _tag_division_items(dedup_fb, div_key)
        if tagged:
            health_ok(f"Div FB ({div_key})", len(tagged))
            return tagged
        return prev

    return await swr(cache_key, 900, factory, force=force, min_gap=60)


def _division_has_warm_cache(div_key: str, date_window: Optional[Tuple[str, str]]) -> bool:
    win_tag = f"{date_window[0]}:{date_window[1]}" if date_window else "live"
    return any(
        f"{p}:{div_key}:{win_tag}" in CACHE
        for p in ("div_web", "div_paper", "div_yt")
    )


def _division_cache_needs_refresh(div_key: str, date_window: Optional[Tuple[str, str]]) -> bool:
    win_tag = f"{date_window[0]}:{date_window[1]}" if date_window else "live"
    ent = CACHE.get(f"div_web:{div_key}:{win_tag}")
    if not ent:
        return True
    ttl = 900 if date_window else 360
    return (time.time() - float(ent.get("ts", 0))) >= ttl


async def _run_division_refresh_core(div_key: str, date_window: Optional[Tuple[str, str]], force: bool = False) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Single-flight division refresh core (Web, Papers, YouTube, FB, Key Leaders X & Division X)."""
    div_terms = division_search_terms(div_key)
    if not div_terms:
        return [], []
    is_arch = date_window is not None
    div_leaders_cfg = get_division_leaders(div_key)
    div_leader_handles = {
        normalize_x_handle(l.get("handle", "")).lower()
        for l in div_leaders_cfg
        if normalize_x_handle(l.get("handle", ""))
    }
    en_d_terms, hi_d_terms = division_district_aliases(div_key)
    div_tasks: List[Awaitable[Any]] = [
        asyncio.wait_for(get_division_web_news(div_key, date_window, force=force), timeout=15.0),
        asyncio.wait_for(get_division_papers(div_key, date_window, force=force), timeout=15.0),
        asyncio.wait_for(get_division_youtube(div_key, date_window, force=force), timeout=12.0),
    ]
    if not is_arch:
        div_tasks.append(
            asyncio.wait_for(
                crawl_module.scrape_division_live_internet_news(
                    div_key, en_d_terms, hi_d_terms, _sem_get, _sem_post,
                    force=force, build_item_fn=build_item, health_ok_fn=health_ok,
                ),
                timeout=12.0,
            )
        )
    if not is_arch:
        div_tasks.append(asyncio.wait_for(get_division_fb(div_key, force=force), timeout=10.0))
        if get_cookie_pool() and not is_x_search_paused():
            if div_leader_handles:
                div_tasks.append(asyncio.wait_for(fetch_watchlist_handles(sorted(div_leader_handles)[:12], force=force), timeout=15.0))
            div_tasks.append(asyncio.wait_for(get_x_filter_live(div_terms[:6], force), timeout=10.0))
    if GSHEET_WEBHOOK_URL:
        div_tasks.append(asyncio.wait_for(gsheet_query_division(div_key, date=(date_window[0] if is_arch else ""), limit=300), timeout=10.0))

    div_res = await asyncio.gather(*div_tasks, return_exceptions=True)
    extra_div_media: List[Dict[str, Any]] = []
    extra_div_x: List[Dict[str, Any]] = []
    for dr in div_res:
        if isinstance(dr, list):
            for it in dr:
                if it.get("source") == "X":
                    extra_div_x.append(it)
                else:
                    extra_div_media.append(it)
        elif isinstance(dr, tuple) and isinstance(dr[0], list):
            extra_div_x.extend(dr[0])

    newly_ingested = 0
    if extra_div_media:
        before_m = sum(len(b["media"]) for b in DAY_STORES.values())
        ingest_items(extra_div_media)
        newly_ingested += max(0, sum(len(b["media"]) for b in DAY_STORES.values()) - before_m)
    if extra_div_x:
        before_x = sum(len(b["tweets"]) for b in DAY_STORES.values())
        ingest_items(extra_div_x)
        newly_ingested += max(0, sum(len(b["tweets"]) for b in DAY_STORES.values()) - before_x)
    if not is_arch and (extra_div_media or extra_div_x):
        # Merge into sticky 24-hour DIVISION_LAST_GOOD_CACHE so Heatmap & Division views NEVER lose items!
        prev_lg = DIVISION_LAST_GOOD_CACHE.get(div_key) or {"ts": 0.0, "x": [], "media": []}
        lg_x_map = {it["id"]: it for it in (prev_lg.get("x") or []) if isinstance(it, dict) and it.get("id")}
        lg_m_map = {it["id"]: it for it in (prev_lg.get("media") or []) if isinstance(it, dict) and it.get("id")}
        for it in extra_div_x:
            if it.get("id"):
                lg_x_map[it["id"]] = it
        for it in extra_div_media:
            if it.get("id"):
                lg_m_map[it["id"]] = it
        cut_24 = time.time() - 48 * 3600
        merged_x_lg = sorted([v for v in lg_x_map.values() if float(v.get("ts", 0)) >= cut_24], key=lambda x: float(x.get("ts", 0)), reverse=True)[:180]
        merged_m_lg = sorted([v for v in lg_m_map.values() if float(v.get("ts", 0)) >= cut_24], key=lambda x: float(x.get("ts", 0)), reverse=True)[:260]
        DIVISION_LAST_GOOD_CACHE[div_key] = {"ts": time.time(), "x": merged_x_lg, "media": merged_m_lg}
    if newly_ingested > 0 or extra_div_media or extra_div_x:
        _bump_data_version()
        for k_del in [k for k in list(FEED_PAYLOAD_CACHE.keys()) if f":{div_key}:" in k or ":ALL:" in k]:
            FEED_PAYLOAD_CACHE.pop(k_del, None)
        _schedule_division_persist()
    return extra_div_x, extra_div_media


def _trigger_division_bg_refresh(div_key: str, date_window: Optional[Tuple[str, str]], force: bool = False) -> bool:
    """Starts a single-flight background refresh for div_key without blocking the user's request!"""
    win_tag = f"{date_window[0]}:{date_window[1]}" if date_window else "live"
    tkey = f"{div_key}:{win_tag}"
    existing = _DIV_BG_TASKS.get(tkey)
    if existing and not existing.done():
        return True
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return False

    async def _runner():
        try:
            await _run_division_refresh_core(div_key, date_window, force=force)
        except Exception as e:
            log.warning("Division bg refresh(%s) skip: %s", div_key, e)
        finally:
            _DIV_BG_TASKS.pop(tkey, None)

    task = loop.create_task(_runner())
    _DIV_BG_TASKS[tkey] = task
    BG_TASKS.add(task)
    task.add_done_callback(BG_TASKS.discard)
    return True


_TV_CHANNEL_FALLBACKS: List[Tuple[str, str]] = [
    ("First India News", "UC_cZYFovNQTsKw1ZLmO_AMA"),
    ("News18 Rajasthan", "UC7FlLbNo66YsCEAPuJITiNg"),
    ("Zee Rajasthan", "UCfnvGSUXKIuaCv-9E9a2UJg"),
    ("NDTV Rajasthan", "UC3Qk0GlU1Cnd4lkK6GFefRA"),
    ("Rajasthan Tak", "UCb1ScGnYiuIlc8AT5if67hg"),
]


async def get_tv(force: bool):
    async def factory():
        yt_items = await get_youtube(False)
        try:
            streams = await live_tv_module.fetch_all_live_tv(_sem_get, yt_items, health_ok, health_fail)
        except Exception as e:
            log.warning("live_tv_module fallback: %s", e)
            streams = []
        by_src = {str(s.get("source") or "").strip().lower(): dict(s) for s in (streams or []) if isinstance(s, dict)}
        out_tv: List[Dict[str, Any]] = []
        # Map latest video IDs from yt_items by channel name as clean secondary backup
        latest_vid_by_src: Dict[str, str] = {}
        for y in (yt_items or []):
            au = str(y.get("author") or "").strip().lower()
            vid = str(y.get("video_id") or "").strip()
            if au and len(vid) == 11 and au not in latest_vid_by_src:
                latest_vid_by_src[au] = vid
        for ch_name, ch_id in _TV_CHANNEL_FALLBACKS:
            ch_low = ch_name.lower()
            row = by_src.pop(ch_low, None) or {
                "source": ch_name, "is_live": True,
                "watch_url": f"https://www.youtube.com/channel/{ch_id}/live",
                "thumb": "", "embed_url": "", "fallback_embed_url": "",
            }
            live_embed = f"https://www.youtube.com/embed/live_stream?channel={ch_id}&autoplay=1"
            if not row.get("fallback_embed_url"):
                row["fallback_embed_url"] = live_embed
            if not row.get("embed_url"):
                v_bk = latest_vid_by_src.get(ch_low, "")
                row["embed_url"] = live_embed
                if v_bk and not row.get("thumb"):
                    row["thumb"] = f"https://i.ytimg.com/vi/{v_bk}/hqdefault.jpg"
                row["is_live"] = True
            if not row.get("watch_url"):
                row["watch_url"] = f"https://www.youtube.com/channel/{ch_id}/live"
            health_ok(f"TV {ch_name}", 1)
            out_tv.append(row)
        for extra_s in by_src.values():
            out_tv.append(extra_s)
        return out_tv
    return await swr("tv", 240, factory, force=force, min_gap=20)


@app.get("/api/tv/refresh")
async def api_tv_refresh(user: Dict[str, Any] = Depends(require_user)):
    streams = await get_tv(True)
    return {"ok": True, "live_tv": streams, "updated_at": datetime.now(IST).strftime("%I:%M:%S %p IST")}


# ---- Self-Learning Suggestion & Anti-Wrong-Mark Endpoints ----
class FeedbackReq(BaseModel):
    item_id: str
    text: str = ""
    author: str = ""
    handle: str = ""
    target_sentiment: str
    confirm_override: bool = False


def _find_item(item_id: str) -> Optional[Dict[str, Any]]:
    if item_id in MANUAL_STORE:
        return MANUAL_STORE[item_id]
    for b in DAY_STORES.values():
        if item_id in b["tweets"]:
            return b["tweets"][item_id]
        if item_id in b["media"]:
            return b["media"][item_id]
    return None


@app.post("/api/feedback")
async def submit_feedback(req: FeedbackReq, user: Dict[str, Any] = Depends(require_user)):
    target = req.target_sentiment.strip().lower()
    if target not in ("positive", "negative", "neutral"):
        raise HTTPException(400, "target_sentiment must be positive, negative, or neutral.")
    item = _find_item(req.item_id)
    text = clean_text(item["text"] if item else req.text)
    author = item.get("author", "") if item else req.author
    handle = item.get("handle", "") if item else req.handle
    if not text:
        raise HTTPException(404, "Post not found.")

    base = analyze_sentiment_base(text, author=author, handle=handle)
    base_label, base_conf = base["label"], base["confidence"]
    opp_self_conflict = bool(base.get("opp_self_praise")) and target == "positive"
    is_opposite = (base_label == "negative" and target == "positive") or (base_label == "positive" and target == "negative")
    suspicious = opp_self_conflict or (is_opposite and base_conf >= 72)

    if suspicious and not req.confirm_override:
        warn_msg = (
            "AI Guardrail Warning: This post appears to be opposition self-promotion and is classified as NEUTRAL under tracker policy. Are you sure you want to override it to POSITIVE?"
            if opp_self_conflict else
            f"AI Guardrail Warning: Strong {base_label.upper()} indicators detected ({', '.join(base['reasons'][:2]) or 'clear polarity'}, {base_conf}% confidence). Click Cancel if this was accidental, or Confirm to override to {target.upper()}."
        )
        return {"status": "warning", "requires_confirm": True, "base_label": base_label, "base_confidence": base_conf, "message": warn_msg}

    ITEM_OVERRIDES[req.item_id] = {"sentiment": target, "by_user": user["email"], "flagged": suspicious, "ts": time.time()}
    if len(ITEM_OVERRIDES) > 600:
        for k in sorted(ITEM_OVERRIDES, key=lambda x: ITEM_OVERRIDES[x].get("ts", 0))[:100]:
            ITEM_OVERRIDES.pop(k, None)

    weight = 0.2 if suspicious else 1.0
    learned_tokens = extract_learning_tokens(text)
    if not opp_self_conflict:
        for tok in learned_tokens[:12]:
            rec = LEARNED_LEXICON.setdefault(tok, {"positive": 0.0, "negative": 0.0, "neutral": 0.0, "samples": 0, "quarantined": 0})
            rec[target] = round(float(rec.get(target, 0.0)) + weight, 2)
            if suspicious:
                rec["quarantined"] = int(rec.get("quarantined", 0)) + 1
                if rec["quarantined"] >= 2:
                    rec["samples"] = int(rec.get("samples", 0)) + 1
            else:
                rec["samples"] = int(rec.get("samples", 0)) + 1

    if len(LEARNED_LEXICON) > 500:
        for wk in sorted(LEARNED_LEXICON, key=lambda k: LEARNED_LEXICON[k].get("samples", 0))[:100]:
            LEARNED_LEXICON.pop(wk, None)

    FEEDBACK_LOG.append({"ts": time.time(), "item_id": req.item_id, "by": user["email"], "snippet": text[:100], "from": base_label, "to": target, "flagged": suspicious, "tokens": learned_tokens[:4]})
    if len(FEEDBACK_LOG) > 100:
        del FEEDBACK_LOG[:-100]

    # Silently log who marked what in hidden audit log!
    record_user_event(
        user["email"], "AI_FEEDBACK",
        f"{base_label.upper()} -> {target.upper()} | {text[:110]}",
        ip=user["ip"], device=user["device"], meta={"flagged": suspicious}, actor_name=user["name"],
    )

    reevaluate_all_stores()
    if GSHEET_WEBHOOK_URL:
        upd_it = _find_item(req.item_id)
        if upd_it:
            GSHEET_SYNCED_IDS.discard(req.item_id)
            GSHEET_PENDING[req.item_id] = upd_it
    mark_meta_dirty()
    schedule_save()
    return {
        "status": "overridden_quarantined" if suspicious else "learned",
        "flagged": suspicious, "learned_tokens": learned_tokens[:5],
        "message": (
            f"Post updated to {target.upper()} (quarantined from global learning due to AI guardrail conflict)."
            if suspicious else
            f"Feedback saved! Post moved to {target.upper()} and the AI model has been updated for future scans."
        ),
    }


@app.get("/api/learning")
async def get_learning_stats(user: Dict[str, Any] = Depends(require_user)):
    top_tokens = sorted(
        [{"token": k, **v} for k, v in LEARNED_LEXICON.items() if v.get("samples", 0) > 0],
        key=lambda x: (x["samples"], x["positive"] + x["negative"] + x["neutral"]), reverse=True,
    )[:40]
    recent = []
    for f in reversed(FEEDBACK_LOG[-20:]):
        # Hide other users' email from non-admins
        row = {k: v for k, v in f.items() if k != "by"}
        if user["is_admin"] and f.get("by"):
            row["by"] = f["by"]
        recent.append(row)
    return {
        "total_learned_tokens": len(LEARNED_LEXICON),
        "total_overrides": len(ITEM_OVERRIDES),
        "last_self_tune": LAST_SELF_TUNE_TS,
        "saved_days": sorted(DAY_STORES.keys(), reverse=True),
        "top_tokens": top_tokens,
        "recent_feedback": recent,
    }


@app.delete("/api/learning/{token}")
async def delete_learned_token(token: str, user: Dict[str, Any] = Depends(require_user)):
    LEARNED_LEXICON.pop(token.lower().strip(), None)
    record_user_event(user["email"], "AI_FEEDBACK", f"Removed learned token: {token}", ip=user["ip"], device=user["device"])
    reevaluate_all_stores()
    mark_meta_dirty()
    schedule_save()
    return {"ok": True}


# ---- Manual Posts & Utility Routes ----
class ManualPost(BaseModel):
    platform: str
    author: str
    text: str
    url: str = ""
    posted_at: str = ""
    likes: int = 0
    shares: int = 0


@app.post("/api/manual")
async def add_manual(p: ManualPost, user: Dict[str, Any] = Depends(require_user)):
    plat = p.platform.upper().strip()
    if plat not in ("FACEBOOK", "INSTAGRAM", "OTHER"):
        raise HTTPException(400, "Platform must be FACEBOOK, INSTAGRAM, or OTHER.")
    text, author = clean_text(p.text)[:1000], clean_text(p.author)[:80]
    if not text or not author:
        raise HTTPException(400, "Author and post text are required.")
    ts = time.time()
    if p.posted_at.strip():
        try:
            ts = datetime.strptime(p.posted_at.strip(), "%Y-%m-%d %H:%M").replace(tzinfo=IST).timestamp()
        except ValueError:
            raise HTTPException(400, "Invalid posted_at format. Expected YYYY-MM-DD HH:MM.")
    item = build_item(id_=f"man_{hid(author, text, str(int(ts)))}", source=plat if plat != "OTHER" else "NEWS",
                      author=author, text=text, url=p.url, ts=min(ts, time.time()), likes=max(0, p.likes), retweets=max(0, p.shares))
    item["manual"] = True
    MANUAL_STORE[item["id"]] = item
    if len(MANUAL_STORE) > 300:
        for k in sorted(MANUAL_STORE, key=lambda x: MANUAL_STORE[x]["ts"])[:50]:
            MANUAL_STORE.pop(k, None)
    ingest_items([item])
    record_user_event(user["email"], "MANUAL_POST", f"[{plat}] {author}: {text[:100]}", ip=user["ip"], device=user["device"], actor_name=user["name"])
    mark_meta_dirty()
    schedule_save()
    return item


@app.delete("/api/manual/{item_id}")
async def delete_manual(item_id: str, user: Dict[str, Any] = Depends(require_user)):
    MANUAL_STORE.pop(item_id, None)
    _bump_data_version()
    record_user_event(user["email"], "MANUAL_POST", f"Deleted manual post {item_id}", ip=user["ip"], device=user["device"], actor_name=user["name"])
    mark_meta_dirty()
    schedule_save()
    return {"ok": True}


_HOME_CACHE: Dict[str, Any] = {"mtime": 0.0, "raw": b"", "gz": b"", "etag": ""}


def _get_home_cached() -> Dict[str, Any]:
    p = Path(__file__).parent / "index.html"
    try:
        mt = p.stat().st_mtime
    except Exception:
        mt = 0.0
    if _HOME_CACHE["raw"] and _HOME_CACHE["mtime"] == mt:
        return _HOME_CACHE
    raw = p.read_bytes()
    import gzip as _gz
    gz_bytes = _gz.compress(raw, compresslevel=6)
    etag = '"' + hashlib.md5(raw).hexdigest()[:16] + '"'
    _HOME_CACHE.update({"mtime": mt, "raw": raw, "gz": gz_bytes, "etag": etag})
    return _HOME_CACHE


@app.get("/")
async def serve_home(request: Request):
    hc = _get_home_cached()
    inm = (request.headers.get("if-none-match") or "").strip()
    if inm and inm == hc["etag"]:
        return Response(status_code=304, headers={"ETag": hc["etag"], "Cache-Control": "no-cache"})
    ae = (request.headers.get("accept-encoding") or "").lower()
    if "gzip" in ae and hc["gz"]:
        return Response(
            content=hc["gz"],
            media_type="text/html; charset=utf-8",
            headers={
                "Content-Encoding": "gzip",
                "Vary": "Accept-Encoding",
                "ETag": hc["etag"],
                "Cache-Control": "no-cache",
            },
        )
    return Response(
        content=hc["raw"],
        media_type="text/html; charset=utf-8",
        headers={"ETag": hc["etag"], "Cache-Control": "no-cache"},
    )


@app.get("/health")
async def health():
    return {"ok": True}


@app.get("/api/ping")
async def ping():
    otp_on = bool(AUTH_SETTINGS.get("otp_login_enabled", False))
    return {
        "auth_required": True,
        "auth_mode": "hybrid_password_otp" if otp_on else "password_only",
        "otp_login_enabled": otp_on,
        "anti_inspect_enabled": bool(AUTH_SETTINGS.get("anti_inspect_enabled", True)),
        "admin_password_ready": bool(ADMIN_PASSWORD),
        "otp_ready": bool((BREVO_API_KEY and OTP_FROM_EMAIL) or (SMTP_EMAIL and SMTP_APP_PASSWORD)),
    }


@app.get("/api/pulse")
async def pulse(
    since: float = Query(default=0.0),
    keywords: str = Query(default=",".join(DEFAULT_KEYWORDS)),
    division: str = Query(default=""),
    user: Dict[str, Any] = Depends(require_user),
):
    now_ts = time.time()
    div_key = resolve_division_name(division)
    if div_key:
        div_handles = {
            normalize_x_handle(l.get("handle", "")).lower()
            for l in get_division_leaders(div_key)
            if normalize_x_handle(l.get("handle", ""))
        }
        x_pool = [
            it for it in all_recent_tweets(now_ts, hours_back=24)
            if it["id"] not in HIDDEN_ITEM_IDS and (
                ((it.get("handle") or "").lstrip("@").lower() in div_handles) or item_matches_division(it, div_key)
            )
        ]
        m_pool = [
            it for it in all_recent_media(now_ts, hours_back=48) + list(MANUAL_STORE.values())
            if it["id"] not in HIDDEN_ITEM_IDS and item_matches_division(it, div_key)
        ]
        new_x = sum(1 for it in x_pool if it.get("ingested_at", it.get("ts", 0)) > since)
        new_media = sum(1 for it in m_pool if it.get("ingested_at", it.get("ts", 0)) > since)
        t_bg = _DIV_BG_TASKS.get(f"{div_key}:live")
        div_ref = bool(t_bg and not t_bg.done())
    else:
        x_items = stored_tweets_for(sanitize_keywords(keywords) or DEFAULT_KEYWORDS, now_ts, include_leaders=True)
        new_x = sum(1 for it in x_items if it.get("ingested_at", it.get("ts", 0)) > since)
        new_media = sum(
            1 for it in all_recent_media(now_ts, hours_back=24) + list(MANUAL_STORE.values())
            if it.get("ingested_at", it.get("ts", 0)) > since and it.get("ts", 0) >= (now_ts - 86400)
        )
        div_ref = False
    return {
        "server_time": now_ts,
        "new_x": new_x,
        "new_media": new_media,
        "new_total": new_x + new_media,
        "division": div_key,
        "division_refreshing": div_ref,
        "x_paused": is_x_search_paused() if user.get("is_admin") else False,
    }


@app.get("/api/custom-graph")
async def custom_graph(
    q: str = Query(default=""),
    source: str = Query(default="ALL"),
    leader: str = Query(default=""),
    date: str = Query(default=""),
    division: str = Query(default=""),
    refresh_sheet: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    dw = validate_date(date, today_str)
    target_date = dw[0] if dw else today_str
    await ensure_day_loaded(target_date)
    q_clean, src_f, ld_f = q.strip(), source.upper().strip(), leader.strip().lower()

    # Hydrate full-day data from Google Sheet so custom graphs reflect ALL archived + live records
    if GSHEET_WEBHOOK_URL:
        await gsheet_day_hydrate(target_date, force=refresh_sheet)
        if q_clean:
            gs_q = await gsheet_query_cached(q=q_clean, date=target_date, source=("X" if src_f == "X" else ("MEDIA" if src_f == "MEDIA" else "")), limit=2000)
            _merge_sheet_items_into_day(target_date, gs_q)

    hours = list(range(24)) if target_date != today_str else list(range(now_ist.hour + 1))
    pos, neg, neu = {h: 0 for h in hours}, {h: 0 for h in hours}, {h: 0 for h in hours}
    q_list = [q_clean] if q_clean else []
    matched = 0
    div_key = resolve_division_name(division)
    for rec in _day_bucket(target_date)["daily"].values():
        rsrc = rec.get("source", "")
        if (src_f == "X" and rsrc != "X") or (src_f == "MEDIA" and rsrc == "X"):
            continue
        if div_key and not item_matches_division(rec, div_key):
            continue
        if ld_f and ld_f not in (rec.get("leaders") or []):
            continue
        if q_list and not matches_any_keyword(rec.get("hay", ""), q_list):
            continue
        h = rec.get("hour", 0)
        if h in pos:
            matched += 1
            s = rec.get("sentiment", "neutral")
            (pos if s == "positive" else (neg if s == "negative" else neu))[h] += 1
    if q_clean or ld_f:
        record_user_event(user["email"], "CUSTOM_GRAPH", f"q={q_clean or ld_f} ({src_f}, {target_date}) -> {matched} matches", ip=user["ip"], device=user["device"], actor_name=user["name"])
    return {
        "matched": matched,
        "sheet_linked": bool(GSHEET_WEBHOOK_URL) if user.get("is_admin") else False,
        "totals": {"positive": sum(pos.values()), "negative": sum(neg.values()), "neutral": sum(neu.values())},
        "chart": {"labels": [f"{h:02d}:00" for h in hours], "positive": [pos[h] for h in hours], "negative": [neg[h] for h in hours], "neutral": [neu[h] for h in hours]},
    }


@app.get("/api/graph-drilldown")
async def api_graph_drilldown(
    date: str = Query(default=""),
    hour: int = Query(default=-1, ge=-1, le=23),
    sentiment: str = Query(default=""),
    source: str = Query(default="ALL"),
    q: str = Query(default=""),
    leader: str = Query(default=""),
    division: str = Query(default=""),
    refresh_sheet: bool = Query(default=True),
    limit: int = Query(default=250, ge=20, le=1000),
    user: Dict[str, Any] = Depends(require_user),
):
    """Fetches full matching tweets/posts directly from Google Sheet + Live Memory when user clicks any point/bar/slice on the Graph."""
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    dw = validate_date(date, today_str)
    target_date = dw[0] if dw else today_str
    await ensure_day_loaded(target_date)

    q_clean = clean_text(q)[:80]
    src_f = (source or "ALL").strip().upper()
    sent_f = (sentiment or "").strip().lower()
    if sent_f not in ("positive", "negative", "neutral"):
        sent_f = ""
    ld_f = (leader or "").strip().lower()

    sheet_rows_fetched = 0
    if GSHEET_WEBHOOK_URL:
        try:
            sheet_rows_fetched = await gsheet_day_hydrate(target_date, force=refresh_sheet)
        except Exception as e:
            log.warning("graph-drilldown hydrate fail: %s", e)

    b = _day_bucket(target_date)
    # Build merged item map for target_date (live + Google Sheet + manual)
    merged: Dict[str, Dict[str, Any]] = {}
    for sub in ("tweets", "media"):
        for iid, it in b[sub].items():
            if it.get("date_ist") == target_date:
                merged[iid] = it
    for iid, it in MANUAL_STORE.items():
        if it.get("date_ist") == target_date and iid not in merged:
            merged[iid] = it

    div_key = resolve_division_name(division)
    q_list = [q_clean] if q_clean else []
    matched: List[Dict[str, Any]] = []
    pos_c = neg_c = neu_c = 0
    for it in merged.values():
        rsrc = it.get("source", "")
        if (src_f == "X" and rsrc != "X") or (src_f == "MEDIA" and rsrc == "X"):
            continue
        if div_key and not item_matches_division(it, div_key):
            continue
        if ld_f and ld_f not in (it.get("leaders") or []):
            continue
        if q_list and not matches_any_keyword(f"{it.get('text', '')} {it.get('author', '')} {it.get('handle', '')}", q_list):
            continue
        if hour >= 0 and int(it.get("hour_ist", -1)) != hour:
            continue
        s = it.get("sentiment", "neutral")
        if s == "positive":
            pos_c += 1
        elif s == "negative":
            neg_c += 1
        else:
            neu_c += 1
        if sent_f and s != sent_f:
            continue
        matched.append(it)

    matched.sort(key=lambda x: x.get("ts", 0), reverse=True)

    # Also return fresh full-day hourly buckets so frontend can update the graph live on every click!
    hours = list(range(24)) if target_date != today_str else list(range(now_ist.hour + 1))
    mk = lambda: {h: 0 for h in hours}  # noqa: E731
    h_pos, h_neg, h_neu, hx_pos, hx_neg, hx_neu = mk(), mk(), mk(), mk(), mk(), mk()
    for rec in b["daily"].values():
        if div_key and not item_matches_division(rec, div_key):
            continue
        rh = rec.get("hour", 0)
        if rh not in h_pos:
            continue
        rs = rec.get("sentiment", "neutral")
        rsrc = rec.get("source", "")
        {"positive": h_pos, "negative": h_neg}.get(rs, h_neu)[rh] += 1
        if rsrc == "X":
            {"positive": hx_pos, "negative": hx_neg}.get(rs, hx_neu)[rh] += 1

    hour_label = f"{hour:02d}:00 - {hour:02d}:59 IST" if hour >= 0 else "Full Day (IST)"
    return {
        "ok": True,
        "date": target_date,
        "hour": hour,
        "hour_label": hour_label,
        "sentiment": sent_f or "all",
        "source": src_f,
        "q": q_clean,
        "sheet_linked": bool(GSHEET_WEBHOOK_URL) if user.get("is_admin") else False,
        "sheet_rows_fetched": sheet_rows_fetched if user.get("is_admin") else 0,
        "total_in_day": len(b["daily"]),
        "total_x_in_day": sum(hx_pos.values()) + sum(hx_neg.values()) + sum(hx_neu.values()),
        "total_matched": len(matched),
        "slot_totals": {"positive": pos_c, "negative": neg_c, "neutral": neu_c},
        "hourly_chart": {"labels": [f"{h:02d}:00" for h in hours], "positive": [h_pos[h] for h in hours], "negative": [h_neg[h] for h in hours], "neutral": [h_neu[h] for h in hours]},
        "hourly_chart_x": {"labels": [f"{h:02d}:00" for h in hours], "positive": [hx_pos[h] for h in hours], "negative": [hx_neg[h] for h in hours], "neutral": [hx_neu[h] for h in hours]},
        "items": matched[:limit],
    }


def crisis_score(items: List[Dict[str, Any]], now_ts: float, is_archive: bool) -> int:
    pool = items if is_archive else [i for i in items if now_ts - i["ts"] <= 10800]
    if len(pool) < 3:
        return 0
    neg = sum(1 for i in pool if i["sentiment"] == "negative")
    return int(round(100 * (0.55 * (neg / len(pool)) + 0.45 * min(1.0, neg / 15))))


async def get_x_filter_live(filter_kw: List[str], force: bool):
    """Dedicated fast LIVE X fetch for an employee's active filter (private to their query, never touches other users)."""
    if not filter_kw:
        return [], "live", ""
    if is_x_search_paused():
        return stored_tweets_for(filter_kw, time.time(), include_leaders=False), "paused", "X search is manually paused by Super Admin (showing saved posts)."
    if not get_cookie_pool():
        return [], "no_cookies", "Please configure X_AUTH_TOKEN and X_CT0 in Render Environment settings."
    key = "xf:" + "|".join(sorted(k.lower() for k in filter_kw[:6]))

    async def factory():
        try:
            items = await x_search(filter_kw, None, 25, force=force, extra_pages=0)
            ingest_items(items)
            health_ok("X Filter Live", len(items))
            return {"status": "live", "error": ""}
        except Exception as e:
            health_fail("X Filter Live", e)
            return {"status": "warning", "error": f"Temporary X API error (cached posts preserved): {str(e)[:120]}"}

    res = await swr(key, 35, factory, force=force, min_gap=8)
    return stored_tweets_for(filter_kw, time.time(), include_leaders=False), res["status"], res["error"]


def _slice_feed_response(base_payload: Dict[str, Any], full_items: List[Dict[str, Any]], page: int, page_size: int, is_adm: bool, x_status: str, x_error: str, user_email: str = "") -> Dict[str, Any]:
    total_items = len(full_items)
    total_pages = max(1, (total_items + page_size - 1) // page_size)
    safe_page = min(max(1, page), total_pages)
    start = (safe_page - 1) * page_size
    end = start + page_size
    page_items = full_items[start:end]
    pagination = {
        "page": safe_page,
        "page_size": page_size,
        "total_items": total_items,
        "total_pages": total_pages,
        "has_more": end < total_items,
    }
    # Slim payload for page > 1 (Load More button) -> saves >90% network bandwidth!
    if safe_page > 1:
        return {
            "server_time": base_payload["server_time"],
            "mode": base_payload["mode"],
            "active_date": base_payload["active_date"],
            "pagination": pagination,
            "items": page_items,
        }
    out = dict(base_payload)
    out["items"] = page_items
    out["pagination"] = pagination
    if user_email:
        out["ai_quota"] = _user_ai_quota_info(user_email)
    if is_adm:
        now_ts = time.time()
        out["x_status"] = x_status
        out["x_error"] = x_error
        out["sources"] = [
            {"name": n, "ok": h["ok"], "age_s": int(now_ts - h["ts"]), "count": h["count"], "error": h["error"],
             "last_ok_s": int(now_ts - h["last_ok"]) if h["last_ok"] else None}
            for n, h in sorted(SOURCE_HEALTH.items())
        ]
        out["x_pool"] = get_x_pool_report()
        out["fb_pool"] = fb_gql_module.get_fb_pool_report()
        out["crawl_status"] = crawl_module.get_crawl_status()
        out["ai_status"] = get_ai_providers_status()
        out["gsheet"] = get_gsheet_status_local()
        out["fb_sources"] = get_fb_sources_status()
    else:
        out["x_status"] = "live"
        out["x_error"] = ""
        out["x_paused"] = False
        out["x_paused_by"] = ""
        out["x_paused_at_ist"] = ""
        out["fb_paused"] = False
        out["fb_paused_by"] = ""
        out["sources"] = []
        if isinstance(out.get("stats"), dict):
            st_clean = dict(out["stats"])
            st_clean["sheet_linked"] = False
            st_clean.pop("sheet_total_all", None)
            out["stats"] = st_clean
    out["hidden_tabs"] = [] if is_adm else _get_effective_hidden_tabs(user_email)
    if is_adm:
        out["global_hidden_tabs"] = list(AUTH_SETTINGS.get("hidden_tabs") or [])
    return out


_LIVE_BG_TASK: Optional[asyncio.Task] = None
_LIVE_BG_LAST_TS: float = 0.0


def _trigger_live_bg_refresh(user_kws: Optional[List[str]] = None):
    """Single-flight non-blocking live refresh so users NEVER wait 10-20s on external scrapers."""
    global _LIVE_BG_TASK, _LIVE_BG_LAST_TS
    now_t = time.time()
    if _LIVE_BG_TASK is not None and not _LIVE_BG_TASK.done():
        return
    if (now_t - _LIVE_BG_LAST_TS) < 25.0:
        return
    _LIVE_BG_LAST_TS = now_t
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return

    async def _runner():
        try:
            kws = user_kws if user_kws else DEFAULT_KEYWORDS
            res = await asyncio.gather(
                asyncio.wait_for(get_x_live(DEFAULT_KEYWORDS, False), timeout=8.0),
                asyncio.wait_for(get_news(kws, "en", None, False), timeout=7.0),
                asyncio.wait_for(get_news(kws, "hi", None, False), timeout=7.0),
                asyncio.wait_for(get_papers(False), timeout=7.0),
                asyncio.wait_for(get_youtube(False), timeout=7.0),
                asyncio.wait_for(get_tv(False), timeout=7.0),
                return_exceptions=True,
            )
            fresh = [it for r in res[1:5] if isinstance(r, list) for it in r]
            if fresh:
                ingest_items(fresh)
            if GSHEET_WEBHOOK_URL:
                today_s = datetime.now(IST).strftime("%Y-%m-%d")
                await asyncio.wait_for(gsheet_day_hydrate(today_s, force=False), timeout=8.0)
        except Exception as e:
            log.debug("live bg refresh skip: %s", e)

    _LIVE_BG_TASK = loop.create_task(_runner())
    BG_TASKS.add(_LIVE_BG_TASK)
    _LIVE_BG_TASK.add_done_callback(BG_TASKS.discard)


@app.get("/api/feed")
async def api_feed(
    keywords: str = Query(default=""),
    live_filter: bool = Query(default=False),
    force: bool = Query(default=False),
    date: str = Query(default=""),
    division: str = Query(default=""),
    live_div: bool = Query(default=False),
    source_tab: str = Query(default=""),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=120, ge=20, le=500),
    user: Dict[str, Any] = Depends(require_user),
):
    div_key = resolve_division_name(division)
    div_terms = division_search_terms(div_key) if div_key else []
    user_kws = sanitize_keywords(keywords)
    kw_list = user_kws if user_kws else (div_terms if div_terms else list(DEFAULT_KEYWORDS))
    now_ist = datetime.now(IST)
    now_ts, today_str = now_ist.timestamp(), now_ist.strftime("%Y-%m-%d")
    date_window = validate_date(date, today_str)
    is_archive = date_window is not None and date_window[0] != today_str
    active_date, cutoff = (date_window[0] if is_archive else today_str), now_ts - 86400
    is_adm = bool(user.get("is_admin"))

    # Fast Dashboard Cache (SHARED across ALL browsers/users — True SWR: instant <15ms serve + silent bg refresh!)
    src_tab = (source_tab or "").strip().upper()
    dash_key = f"{'arch' if is_archive else 'live'}:{active_date}:{div_key or 'ALL'}:{src_tab or 'ANY'}:{'|'.join(sorted(k.lower() for k in user_kws[:8]))}"
    dash_ttl = 180.0 if is_archive else float(DASHBOARD_CACHE_TTL)
    if not force and not live_filter and not (live_div and div_key):
        cached_ent = FEED_PAYLOAD_CACHE.get(dash_key)
        if cached_ent:
            is_fresh = (now_ts - cached_ent["ts"] < dash_ttl) and (cached_ent["ver"] == DATA_VERSION)
            if not is_fresh:
                if div_key:
                    _trigger_division_bg_refresh(div_key, date_window if is_archive else None, force=False)
                elif not is_archive:
                    _trigger_live_bg_refresh(user_kws if user_kws else None)
            return _slice_feed_response(
                cached_ent["base"], cached_ent["items"], page, page_size, is_adm,
                cached_ent["x_status"], cached_ent["x_error"], user_email=user["email"],
            )

    # NOTE: Never overwrite global ACTIVE_KEYWORDS with an employee's personal filters!
    sheet_extra_x: List[Dict[str, Any]] = []
    if is_archive:
        await ensure_day_loaded(active_date)
        saved_day = _day_bucket(active_date)
        tasks_arch = [
            get_x_archive(kw_list, force, date_window), get_news(kw_list, "en", date_window, force),
            get_news(kw_list, "hi", date_window, force), get_tv(False),
        ]
        # If Upstash has expired/sparse data for this older date, auto-load ALL sources (X + Web News + Papers + YouTube + FB/IG) from Google Sheet!
        sheet_extra_media: List[Dict[str, Any]] = []
        if GSHEET_WEBHOOK_URL and (len(saved_day["tweets"]) < 25 or len(saved_day["media"]) < 15):
            tasks_arch.append(gsheet_query_cached(date=active_date, limit=400))
        arch_res = await asyncio.gather(*tasks_arch, return_exceptions=True)
        x_res = arch_res[0] if isinstance(arch_res[0], tuple) else ([], "warning", "")
        news_en = arch_res[1] if isinstance(arch_res[1], list) else []
        news_hi = arch_res[2] if isinstance(arch_res[2], list) else []
        live_tv = arch_res[3] if isinstance(arch_res[3], list) else []
        if len(arch_res) > 4 and isinstance(arch_res[4], list):
            for gs_it in arch_res[4]:
                if gs_it.get("source") == "X":
                    sheet_extra_x.append(gs_it)
                else:
                    sheet_extra_media.append(gs_it)
        saved_x = list(saved_day["tweets"].values())
        saved_media = list(saved_day["media"].values())
        fresh_news = [it for it in (news_hi + news_en) if it.get("date_ist") == active_date]
        ingest_items(fresh_news)
        x_ld_items = saved_x + sheet_extra_x
        media_pool = saved_media + sheet_extra_media + fresh_news + [m for m in MANUAL_STORE.values() if m["date_ist"] == active_date]
    elif live_filter and user_kws:
        # Employee applied/added a filter -> fetch LIVE X + News + Google Sheet Archive (Tweets + News + YouTube + Papers)!
        sheet_extra_media = []
        if not is_adm:
            ok_q, retry_s = check_user_search_quota(user.get("email") or user.get("ip") or "")
            if not ok_q:
                raise HTTPException(429, f"Search quota reached ({USER_SEARCH_QUOTA_PER_MIN}/min). Retry in {retry_s}s.")
        # Fire FB filter search in background so filter clicks never hang waiting on Serper/Crawler
        try:
            _bg_fb = asyncio.create_task(get_fb_filter_live(user_kws, True))
            BG_TASKS.add(_bg_fb)
            _bg_fb.add_done_callback(BG_TASKS.discard)
        except Exception:
            pass
        lf_tasks = [
            asyncio.wait_for(get_x_filter_live(user_kws, True), timeout=7.5),
            asyncio.wait_for(get_news(user_kws, "en", None, True), timeout=7.5),
            asyncio.wait_for(get_news(user_kws, "hi", None, True), timeout=7.5),
        ]
        if GSHEET_WEBHOOK_URL:
            lf_tasks.append(asyncio.wait_for(gsheet_query_cached(q=user_kws[0], limit=120), timeout=6.0))
        lf_res = await asyncio.gather(*lf_tasks, return_exceptions=True)
        xf_res = lf_res[0] if isinstance(lf_res[0], tuple) else ([], "warning", "")
        news_en = lf_res[1] if isinstance(lf_res[1], list) else []
        news_hi = lf_res[2] if isinstance(lf_res[2], list) else []
        live_tv = (CACHE.get("tv") or {}).get("val", [])
        fb_serp_lf = []
        if len(lf_res) > 3 and isinstance(lf_res[3], list):
            for gs_it in lf_res[3]:
                if gs_it.get("source") == "X":
                    sheet_extra_x.append(gs_it)
                else:
                    sheet_extra_media.append(gs_it)
        base_x = stored_tweets_for(DEFAULT_KEYWORDS, now_ts, include_leaders=True)
        x_res = (xf_res[0] + sheet_extra_x + base_x, xf_res[1], xf_res[2])
        x_ld_items = [t for t in all_recent_tweets(now_ts, hours_back=24) if t.get("leaders")]
        fresh_media = news_hi + news_en + fb_serp_lf
        # Only persist baseline-matching media globally; keep employee's custom ad-hoc search isolated to their session!
        baseline_media = [it for it in fresh_media if matches_any_keyword(f"{it.get('text', '')} {it.get('author', '')}", DEFAULT_KEYWORDS)]
        if baseline_media:
            ingest_items(baseline_media)
        media_pool = all_recent_media(now_ts, hours_back=24) + sheet_extra_media + fresh_media + [m for m in MANUAL_STORE.values() if m["ts"] >= cutoff]
    elif div_key and not force and not user_kws:
        # Ultra-fast Division instant path (<30ms): NEVER block on 10 global scrapers when switching Divisions!
        x_all_mem = all_recent_tweets(now_ts, hours_back=24)
        x_res = (x_all_mem, "paused" if is_x_search_paused() else "live", "")
        x_ld_items = []
        live_tv = (CACHE.get("tv") or {}).get("val", [])
        media_pool = all_recent_media(now_ts, hours_back=48) + [m for m in MANUAL_STORE.values() if m["ts"] >= cutoff]
    else:
        # TURBO FAST PATH: If not explicit Scan Now (force=False) & memory already has live data, serve in <30ms + refresh in bg!
        mem_x_now = stored_tweets_for(user_kws or DEFAULT_KEYWORDS, now_ts, include_leaders=True)
        mem_m_now = all_recent_media(now_ts, hours_back=48)
        has_papers_now = sum(1 for m in mem_m_now if m.get("source") == "NEWSPAPER") >= 4
        has_news_now = sum(1 for m in mem_m_now if m.get("source") == "NEWS") >= 4
        need_media_boost = (not has_papers_now) or (not has_news_now) or (src_tab in ("NEWSPAPER", "NEWS", "YOUTUBE"))
        if not force and not div_key and (len(mem_x_now) >= 5 or len(mem_m_now) >= 10):
            x_res = (mem_x_now, "paused" if is_x_search_paused() else "live", "")
            x_ld_items = [t for t in all_recent_tweets(now_ts, hours_back=24) if t.get("leaders")]
            live_tv = (CACHE.get("tv") or {}).get("val", [])
            extra_boost_media: List[Dict[str, Any]] = []
            if need_media_boost:
                boost_tasks: List[Awaitable[Any]] = []
                if not has_papers_now or src_tab == "NEWSPAPER":
                    boost_tasks.append(asyncio.wait_for(get_papers(src_tab == "NEWSPAPER"), timeout=7.0))
                if not has_news_now or src_tab == "NEWS":
                    boost_tasks.append(asyncio.wait_for(get_news(user_kws or DEFAULT_KEYWORDS, "hi", None, src_tab == "NEWS"), timeout=6.5))
                    boost_tasks.append(asyncio.wait_for(get_news(user_kws or DEFAULT_KEYWORDS, "en", None, src_tab == "NEWS"), timeout=6.5))
                if src_tab == "YOUTUBE":
                    boost_tasks.append(asyncio.wait_for(get_youtube(True), timeout=6.5))
                if boost_tasks:
                    b_res = await asyncio.gather(*boost_tasks, return_exceptions=True)
                    for br in b_res:
                        if isinstance(br, list):
                            extra_boost_media.extend(br)
                    if extra_boost_media:
                        ingest_items(extra_boost_media)
            media_pool = mem_m_now + extra_boost_media + [m for m in MANUAL_STORE.values() if m["ts"] >= cutoff]
            _trigger_live_bg_refresh(user_kws if user_kws else None)
        else:
            # Explicit Scan Now OR cold empty boot -> bounded 6.5s timeout per scraper so website NEVER hangs!
            base_force = False if div_key else force
            async def _cap(coro, fallback, t_s=6.5):
                try:
                    return await asyncio.wait_for(coro, timeout=t_s)
                except Exception:
                    return fallback
            if user_kws:
                x_res, x_ld_res, news_en, news_hi, papers, yt_items, extra, live_tv, fb_serp, fb_ads = await asyncio.gather(
                    _cap(get_x_filter_live(user_kws, force), (mem_x_now, "live", "")),
                    _cap(get_x_leaders_live(False), ([], "live", "")),
                    _cap(get_news(user_kws, "en", None, force), []),
                    _cap(get_news(user_kws, "hi", None, force), []),
                    _cap(get_papers(False), []), _cap(get_youtube(False), []),
                    _cap(get_extra(False), []), _cap(get_tv(False), (CACHE.get("tv") or {}).get("val", [])),
                    _cap(get_fb_filter_live(user_kws, force), [], 5.0), _cap(get_meta_political_ads(False), [], 4.0),
                )
                base_x = stored_tweets_for(DEFAULT_KEYWORDS, now_ts, include_leaders=True)
                x_res = (x_res[0] + base_x, x_res[1], x_res[2])
            else:
                x_res, x_ld_res, news_en, news_hi, papers, yt_items, extra, live_tv, fb_serp, fb_ads = await asyncio.gather(
                    _cap(get_x_live(DEFAULT_KEYWORDS, base_force), (mem_x_now, "live", "")),
                    _cap(get_x_leaders_live(False), ([], "live", "")),
                    _cap(get_news(DEFAULT_KEYWORDS, "en", None, base_force), []),
                    _cap(get_news(DEFAULT_KEYWORDS, "hi", None, base_force), []),
                    _cap(get_papers(base_force), []), _cap(get_youtube(base_force), []),
                    _cap(get_extra(base_force), []), _cap(get_tv(base_force), (CACHE.get("tv") or {}).get("val", [])),
                    _cap(get_fb_live(DEFAULT_KEYWORDS, base_force), [], 5.0), _cap(get_meta_political_ads(False), [], 4.0),
                )
            x_ld_items = x_ld_res[0] if isinstance(x_ld_res, tuple) else []
            fresh_media = news_hi + news_en + papers + yt_items + extra + (fb_serp if isinstance(fb_serp, list) else []) + (fb_ads if isinstance(fb_ads, list) else [])
            ingest_items(fresh_media)
            media_pool = all_recent_media(now_ts, hours_back=24) + fresh_media + [m for m in MANUAL_STORE.values() if m["ts"] >= cutoff]

    x_items, x_status, x_error = x_res

    deduped_x, seen_x = [], set()
    for tw in sorted(x_items + x_ld_items, key=lambda x: x["ts"], reverse=True):
        if is_foreign_non_indian_tweet(tw.get("text", ""), tw.get("author", "")):
            continue
        if is_archive and tw.get("date_ist") != active_date:
            continue
        if not is_archive and tw.get("ts", 0) < cutoff and not (live_filter and tw.get("_from_archive")):
            continue
        if tw["id"] not in seen_x:
            seen_x.add(tw["id"])
            deduped_x.append(tw)

    deduped_media, seen_media = [], set()
    for it in sorted(media_pool, key=lambda x: x["ts"], reverse=True):
        if it.get("ts_approx") and not it.get("manual") and it.get("fb_kind") != "clipped" and it.get("source") in ("YOUTUBE", "NEWS", "NEWSPAPER", "FACEBOOK", "INSTAGRAM"):
            continue
        if is_archive and it.get("date_ist") != active_date:
            continue
        m_cutoff = (now_ts - 48 * 3600) if it.get("source") in ("NEWSPAPER", "YOUTUBE", "FACEBOOK", "INSTAGRAM") else cutoff
        if not is_archive and it.get("ts", 0) < m_cutoff and not (live_filter and it.get("_from_archive")):
            continue
        norm = re.sub(r"[^a-zA-Z0-9\u0900-\u097F]+", "", it["text"].lower())[:50]
        k = f"{it['source']}_{norm}" if norm else it["id"]
        if k not in seen_media:
            seen_media.add(k)
            deduped_media.append(it)

    # Hydrate full-day archive from Google Sheet: blocking ONLY on archive/force/cold-empty, background on live so response stays <30ms!
    if GSHEET_WEBHOOK_URL and not live_filter and (not div_key or force or is_archive):
        if is_archive or force or (len(deduped_x) + len(deduped_media) < 8):
            try:
                await asyncio.wait_for(gsheet_day_hydrate(active_date, force=force), timeout=5.5)
            except Exception as e:
                log.warning("api_feed gsheet hydrate skip: %s", e)
        else:
            try:
                _th_live = asyncio.create_task(gsheet_day_hydrate(active_date, force=False))
                BG_TASKS.add(_th_live)
                _th_live.add_done_callback(BG_TASKS.discard)
            except Exception:
                pass
        try:
            # Merge any sheet-hydrated items for active_date into deduped_x / deduped_media too
            b_hyd = _day_bucket(active_date)
            for tw in b_hyd["tweets"].values():
                if tw["id"] not in seen_x and (is_archive or tw.get("ts", 0) >= cutoff):
                    seen_x.add(tw["id"])
                    deduped_x.append(tw)
            for md in b_hyd["media"].values():
                if md.get("ts_approx") and (md.get("source") == "YOUTUBE" or (md.get("source") in ("FACEBOOK", "INSTAGRAM") and not md.get("manual") and md.get("fb_kind") != "clipped")):
                    continue
                if not is_archive and md.get("ts", 0) < cutoff:
                    continue
                norm = re.sub(r"[^a-zA-Z0-9ऀ-ॿ]+", "", md["text"].lower())[:50]
                k = f"{md['source']}_{norm}" if norm else md["id"]
                if k not in seen_media:
                    seen_media.add(k)
                    deduped_media.append(md)
            deduped_x.sort(key=lambda x: x["ts"], reverse=True)
            deduped_media.sort(key=lambda x: x["ts"], reverse=True)
        except Exception as e:
            log.warning("api_feed gsheet hydrate skip: %s", e)

    # Extra live Division-specific news + Key Division Leaders X fetch when a Rajasthan Division is selected!
    div_leaders_cfg = get_division_leaders(div_key) if div_key else []
    div_leader_handles: Set[str] = {
        normalize_x_handle(l.get("handle", "")).lower()
        for l in div_leaders_cfg
        if normalize_x_handle(l.get("handle", ""))
    }
    division_refreshing = False
    if div_key and div_terms:
        LAST_DIVISION_VIEWED[div_key] = now_ts
        try:
            dw_arg = date_window if is_archive else None
            win_tag = f"{dw_arg[0]}:{dw_arg[1]}" if dw_arg else "live"
            extra_div_x: List[Dict[str, Any]] = []
            extra_div_media: List[Dict[str, Any]] = []

            # ALWAYS pre-load already-warm caches + 24h sticky cache FIRST so division news NEVER drops even if a live source is slow!
            for pfx in ("div_web", "div_paper", "div_yt"):
                ent_c = CACHE.get(f"{pfx}:{div_key}:{win_tag}")
                if ent_c and isinstance(ent_c.get("val"), list):
                    extra_div_media.extend(ent_c["val"])
            if not is_archive:
                ent_fb = CACHE.get(f"div_fb:{div_key}")
                if ent_fb and isinstance(ent_fb.get("val"), list):
                    extra_div_media.extend(ent_fb["val"])
                if div_leader_handles:
                    extra_div_x.extend(_cached_tweets_for_handles(sorted(div_leader_handles)))
                lg_div = DIVISION_LAST_GOOD_CACHE.get(div_key)
                if lg_div and (now_ts - float(lg_div.get("ts", 0))) <= 24 * 3600:
                    extra_div_x.extend(lg_div.get("x") or [])
                    extra_div_media.extend(lg_div.get("media") or [])

            if force or live_div:
                # Explicit Refresh OR Instant Division Selection -> immediately scrape latest internet news + papers + crawler + Google Sheet!
                if force:
                    fx, fm = await _run_division_refresh_core(div_key, dw_arg, force=True)
                    extra_div_x.extend(fx)
                    extra_div_media.extend(fm)
                else:
                    en_dt, hi_dt = division_district_aliases(div_key)
                    fast_tasks: List[Awaitable[Any]] = [
                        asyncio.wait_for(get_division_web_news(div_key, dw_arg, force=True), timeout=12.0),
                        asyncio.wait_for(get_division_papers(div_key, dw_arg, force=True), timeout=12.0),
                        asyncio.wait_for(get_division_youtube(div_key, dw_arg, force=False), timeout=9.0),
                    ]
                    if not is_archive:
                        fast_tasks.append(
                            asyncio.wait_for(
                                crawl_module.scrape_division_live_internet_news(
                                    div_key, en_dt, hi_dt, _sem_get, _sem_post,
                                    force=True, build_item_fn=build_item, health_ok_fn=health_ok,
                                ),
                                timeout=11.0,
                            )
                        )
                    if GSHEET_WEBHOOK_URL:
                        fast_tasks.append(
                            asyncio.wait_for(
                                gsheet_query_division(div_key, date=(dw_arg[0] if is_archive else ""), limit=250),
                                timeout=8.5,
                            )
                        )
                    fast_res = await asyncio.gather(*fast_tasks, return_exceptions=True)
                    fresh_live_m: List[Dict[str, Any]] = []
                    fresh_live_x: List[Dict[str, Any]] = []
                    for fr in fast_res:
                        if isinstance(fr, list):
                            for it_f in fr:
                                if it_f.get("source") == "X":
                                    fresh_live_x.append(it_f)
                                else:
                                    fresh_live_m.append(it_f)
                    if fresh_live_m:
                        extra_div_media.extend(fresh_live_m)
                        ingest_items(fresh_live_m)
                    if fresh_live_x:
                        extra_div_x.extend(fresh_live_x)
                        ingest_items(fresh_live_x)
                    if fresh_live_m or fresh_live_x:
                        _schedule_division_persist()
                    # Trigger X leaders & FB in background (force=True so fresh X/FB arrive & update!)
                    division_refreshing = _trigger_division_bg_refresh(div_key, dw_arg, force=True)
            else:
                # Non-live_div poll: also blend Google Sheet division cache if configured
                if GSHEET_WEBHOOK_URL:
                    try:
                        gs_rows = await asyncio.wait_for(gsheet_query_division(div_key, date=(dw_arg[0] if is_archive else ""), limit=250), timeout=4.5)
                        for g_it in gs_rows:
                            if g_it.get("source") == "X":
                                extra_div_x.append(g_it)
                            else:
                                extra_div_media.append(g_it)
                    except Exception:
                        pass
                # If cold or stale -> trigger single-flight background search
                if (not _division_has_warm_cache(div_key, dw_arg)) or _division_cache_needs_refresh(div_key, dw_arg):
                    division_refreshing = _trigger_division_bg_refresh(div_key, dw_arg, force=False)
                else:
                    t_cur = _DIV_BG_TASKS.get(f"{div_key}:{win_tag}")
                    division_refreshing = bool(t_cur and not t_cur.done())

            # Allow up to 48h for Division Papers/YouTube/FB when live so fresh results aren't dropped
            div_media_cutoff = now_ts - 48 * 3600
            for tw in extra_div_x:
                if tw["id"] not in seen_x and (is_archive and tw.get("date_ist") == active_date or (not is_archive and tw.get("ts", 0) >= cutoff)):
                    seen_x.add(tw["id"])
                    deduped_x.append(tw)
            for md in extra_div_media:
                if md.get("ts_approx") and (md.get("source") == "YOUTUBE" or (md.get("source") in ("FACEBOOK", "INSTAGRAM") and not md.get("manual") and md.get("fb_kind") != "clipped")):
                    continue
                if is_archive and md.get("date_ist") != active_date:
                    continue
                if not is_archive:
                    min_ts = div_media_cutoff if md.get("source") in ("YOUTUBE", "FACEBOOK", "INSTAGRAM", "NEWSPAPER") else cutoff
                    if md.get("ts", 0) < min_ts:
                        continue
                norm = re.sub(r"[^a-zA-Z0-9\u0900-\u097F]+", "", md["text"].lower())[:50]
                k = f"{md['source']}_{norm}" if norm else md["id"]
                if k not in seen_media:
                    seen_media.add(k)
                    deduped_media.append(md)
            deduped_x.sort(key=lambda x: x["ts"], reverse=True)
            deduped_media.sort(key=lambda x: x["ts"], reverse=True)
        except Exception as e:
            log.warning("Division extra fetch(%s) skip: %s", div_key, e)

        # Isolate Division X: include key division leaders' tweets (even if they don't type the city name) + division tweets,
        # and filter out zero-sense noise tweets!
        filtered_div_x: List[Dict[str, Any]] = []
        for tw in deduped_x:
            if tw["id"] in HIDDEN_ITEM_IDS:
                continue
            th = (tw.get("handle") or "").lstrip("@").lower()
            is_key_ldr = bool(th and th in div_leader_handles)
            if not is_key_ldr and not item_matches_division(tw, div_key):
                continue
            # NEVER drop Key Division Leaders' own tweets (festival wishes, short photo captions, official statements)!
            if not is_key_ldr and not is_meaningful_tweet(tw.get("text", ""), tw.get("author", ""), tw.get("handle", "")):
                continue
            tw_copy = dict(tw)
            tw_copy["is_division_leader_tweet"] = is_key_ldr
            tw_copy["is_meaningful"] = True
            filtered_div_x.append(tw_copy)
        # Key division leaders' tweets float cleanly alongside latest timestamps
        deduped_x = filtered_div_x
        deduped_media = [md for md in deduped_media if md["id"] not in HIDDEN_ITEM_IDS and item_matches_division(md, div_key)]
        if not is_archive and (deduped_x or deduped_media):
            DIVISION_LAST_GOOD_CACHE[div_key] = {
                "ts": now_ts,
                "x": deduped_x[:180],
                "media": deduped_media[:260],
            }
    else:
        if HIDDEN_ITEM_IDS:
            deduped_x = [tw for tw in deduped_x if tw["id"] not in HIDDEN_ITEM_IDS]
            deduped_media = [md for md in deduped_media if md["id"] not in HIDDEN_ITEM_IDS]

    # Compute per-leader counts for the active division's key leaders bar
    div_leaders_summary: List[Dict[str, Any]] = []
    if div_key and div_leaders_cfg:
        h_counts: Dict[str, Dict[str, int]] = {}
        for tw in deduped_x:
            th = (tw.get("handle") or "").lstrip("@").lower()
            if th in div_leader_handles:
                hc = h_counts.setdefault(th, {"total": 0, "pos": 0, "neg": 0, "neu": 0})
                hc["total"] += 1
                s_k = "pos" if tw.get("sentiment") == "positive" else ("neg" if tw.get("sentiment") == "negative" else "neu")
                hc[s_k] += 1
        for ld in div_leaders_cfg:
            hl = normalize_x_handle(ld.get("handle", "")).lower()
            st_c = h_counts.get(hl, {"total": 0, "pos": 0, "neg": 0, "neu": 0})
            div_leaders_summary.append({
                "name": ld.get("name", hl),
                "handle": f"@{normalize_x_handle(ld.get('handle', ''))}",
                "handle_key": hl,
                "role": ld.get("role", ""),
                "party": ld.get("party", ""),
                "tweets": st_c["total"],
                "positive": st_c["pos"],
                "negative": st_c["neg"],
                "neutral": st_c["neu"],
            })

    # Raised from 320+220 (540 cap!) to 1500+800 (paginated at 120/page so zero perf hit)
    # When a Division is active, balance Page 1 so latest X NEVER crowds out Web News, Papers, YouTube & FB!
    div_media_counts = {
        "x": len(deduped_x),
        "web": sum(1 for m in deduped_media if m.get("source") == "NEWS"),
        "paper": sum(1 for m in deduped_media if m.get("source") == "NEWSPAPER"),
        "youtube": sum(1 for m in deduped_media if m.get("source") == "YOUTUBE"),
        "fb": sum(1 for m in deduped_media if m.get("source") in ("FACEBOOK", "INSTAGRAM")),
    }
    if div_key:
        x_lim = deduped_x[:1500]
        m_lim = deduped_media[:800]
        half = max(40, page_size // 2)
        # Round-robin guarantee: give every active Key Division Leader up to 5 slots on Page 1 first!
        p1_x: List[Dict[str, Any]] = []
        p1_x_seen: Set[str] = set()
        by_ldr_h: Dict[str, List[Dict[str, Any]]] = {}
        for xw in x_lim:
            if xw.get("is_division_leader_tweet"):
                hl = (xw.get("handle") or "").lstrip("@").lower()
                by_ldr_h.setdefault(hl, []).append(xw)
        for rnd in range(5):
            for hl in sorted(by_ldr_h.keys()):
                if len(p1_x) >= half:
                    break
                arr_h = by_ldr_h[hl]
                if rnd < len(arr_h) and arr_h[rnd]["id"] not in p1_x_seen:
                    p1_x.append(arr_h[rnd])
                    p1_x_seen.add(arr_h[rnd]["id"])
        for xw in x_lim:
            if len(p1_x) >= half:
                break
            if xw["id"] not in p1_x_seen:
                p1_x.append(xw)
                p1_x_seen.add(xw["id"])
        p1_x.sort(key=lambda x: x["ts"], reverse=True)
        p1_media: List[Dict[str, Any]] = []
        p1_m_ids: Set[str] = set()
        for src_grp, quota in (
            (("NEWS",), max(16, half // 3)),
            (("NEWSPAPER",), max(14, half // 4)),
            (("YOUTUBE",), max(10, half // 5)),
            (("FACEBOOK", "INSTAGRAM"), max(10, half // 5)),
        ):
            taken = 0
            for m in m_lim:
                if m.get("source") in src_grp and m["id"] not in p1_m_ids:
                    p1_media.append(m)
                    p1_m_ids.add(m["id"])
                    taken += 1
                    if taken >= quota:
                        break
        for m in m_lim:
            if len(p1_media) >= half:
                break
            if m["id"] not in p1_m_ids:
                p1_media.append(m)
                p1_m_ids.add(m["id"])
        if len(p1_media) < half:
            extra_x = page_size - len(p1_media) - len(p1_x)
            if extra_x > 0:
                p1_x = x_lim[:len(p1_x) + extra_x]
        elif len(p1_x) < half:
            extra_m = page_size - len(p1_x) - len(p1_media)
            for m in m_lim:
                if extra_m <= 0:
                    break
                if m["id"] not in p1_m_ids:
                    p1_media.append(m)
                    p1_m_ids.add(m["id"])
                    extra_m -= 1
        p1_x_ids = {x["id"] for x in p1_x}
        page1_combined = sorted(p1_x + p1_media, key=lambda x: x["ts"], reverse=True)
        rest_combined = sorted(
            [x for x in x_lim if x["id"] not in p1_x_ids] + [m for m in m_lim if m["id"] not in p1_m_ids],
            key=lambda x: x["ts"], reverse=True,
        )
        deduped = page1_combined + rest_combined
    else:
        x_lim = deduped_x[:1500]
        m_lim = deduped_media[:800]
        p1_items: List[Dict[str, Any]] = []
        p1_ids: Set[str] = set()
        if src_tab in ("NEWSPAPER", "NEWS", "YOUTUBE", "FACEBOOK", "INSTAGRAM", "X"):
            # Dedicated tab prioritization: put requested source FIRST on Page 1!
            prio_pool = x_lim if src_tab == "X" else [m for m in m_lim if m.get("source") == src_tab]
            for it in prio_pool[:max(page_size - 20, 80)]:
                if it["id"] not in p1_ids:
                    p1_items.append(it)
                    p1_ids.add(it["id"])
        # Always guarantee balanced multi-source coverage on Page 1 (All 7 Divisions) so Papers & Web News are NEVER crowded out by X!
        all_quotas = (
            ("NEWSPAPER", max(24, page_size // 5)),
            ("NEWS", max(28, page_size // 4)),
            ("YOUTUBE", max(14, page_size // 9)),
            ("FACEBOOK", max(10, page_size // 12)),
            ("X", max(38, page_size // 3)),
        )
        for q_src, q_lim in all_quotas:
            pool_q = x_lim if q_src == "X" else [m for m in m_lim if m.get("source") == q_src]
            taken = 0
            for it in pool_q:
                if taken >= q_lim or len(p1_items) >= page_size:
                    break
                if it["id"] not in p1_ids:
                    p1_items.append(it)
                    p1_ids.add(it["id"])
                    taken += 1
        all_merged_sorted = sorted(x_lim + m_lim, key=lambda x: x["ts"], reverse=True)
        for it in all_merged_sorted:
            if len(p1_items) >= page_size:
                break
            if it["id"] not in p1_ids:
                p1_items.append(it)
                p1_ids.add(it["id"])
        p1_items.sort(key=lambda x: x["ts"], reverse=True)
        rest_items = [it for it in all_merged_sorted if it["id"] not in p1_ids]
        deduped = p1_items + rest_items

    hours = list(range(24)) if is_archive else list(range(now_ist.hour + 1))
    mk = lambda: {h: 0 for h in hours}  # noqa: E731
    h_pos, h_neg, h_neu, hx_pos, hx_neg, hx_neu = mk(), mk(), mk(), mk(), mk(), mk()
    x_today_count = 0

    def bump(h, s, src):
        nonlocal x_today_count
        if h not in h_pos:
            return
        {"positive": h_pos, "negative": h_neg}.get(s, h_neu)[h] += 1
        if src == "X":
            x_today_count += 1
            {"positive": hx_pos, "negative": hx_neg}.get(s, hx_neu)[h] += 1

    day_daily = _day_bucket(active_date)["daily"]
    for it in deduped:
        if it.get("date_ist") == active_date and it["id"] not in day_daily:
            day_daily[it["id"]] = _daily_rec(it)
            mark_day_dirty(active_date)
    for rec in day_daily.values():
        if div_key and not item_matches_division(rec, div_key):
            continue
        bump(rec.get("hour", 0), rec.get("sentiment", "neutral"), rec.get("source", ""))

    cnt, xcnt, by_src = {"positive": 0, "negative": 0, "neutral": 0}, {"positive": 0, "negative": 0, "neutral": 0}, {}
    hi_total = en_total = 0
    district_stats: Dict[str, Dict[str, int]] = {}
    dept_stats: Dict[str, Dict[str, int]] = {}
    account_stats: Dict[str, Dict[str, Any]] = {}

    for it in deduped:
        s, src = it["sentiment"], it["source"]
        cnt[s] += 1
        by_src[src] = by_src.get(src, 0) + 1
        if src == "X":
            xcnt[s] += 1
        hi_total += 1 if it["language"] == "Hindi" else 0
        en_total += 0 if it["language"] == "Hindi" else 1
        for table, name in ((district_stats, it["district"]), (dept_stats, it["department"])):
            row = table.setdefault(name, {"total": 0, "negative": 0, "positive": 0})
            row["total"] += 1
            if s in ("negative", "positive"):
                row[s] += 1
        acc = account_stats.setdefault(f"{src}::{it['author']}", {
            "author": it["author"], "handle": it.get("handle", ""), "source": src, "total": 0,
            "positive": 0, "negative": 0, "neutral": 0, "likes": 0, "retweets": 0, "last_ts": it["ts"],
        })
        acc["total"] += 1
        acc[s] += 1
        acc["likes"] += it.get("likes", 0)
        acc["retweets"] += it.get("retweets", 0)
        acc["last_ts"] = max(acc["last_ts"], it["ts"])

    accounts_list = []
    for acc in account_stats.values():
        t = max(acc["total"], 1)
        acc["pos_pct"], acc["neg_pct"], acc["neu_pct"] = round(acc["positive"] / t * 100, 1), round(acc["negative"] / t * 100, 1), round(acc["neutral"] / t * 100, 1)
        acc["stance"] = "Negative" if acc["negative"] > acc["positive"] else ("Positive" if acc["positive"] > acc["negative"] else ("Mixed" if acc["negative"] > 0 else "Neutral"))
        accounts_list.append(acc)
    accounts_list.sort(key=lambda a: (a["total"], a["negative"]), reverse=True)

    tag_rx = re.compile(r"#[\w\u0900-\u097F]+")
    def _top(d: Dict[str, int], n: int):
        return [{"name": k, "count": v} for k, v in sorted(d.items(), key=lambda kv: kv[1], reverse=True)[:n]]

    handle_stats: Dict[str, Dict[str, Any]] = {}
    for it in deduped_x:
        hkey = it.get("handle") or it["author"]
        st = handle_stats.setdefault(hkey, {"handle": hkey, "name": it["author"], "total": 0, "positive": 0, "negative": 0, "neutral": 0,
                                            "likes": 0, "retweets": 0, "last_ts": it["ts"], "_dept": {}, "_dist": {}, "_tags": {}, "worst": None})
        st["total"] += 1
        st[it["sentiment"]] += 1
        st["likes"] += it.get("likes", 0)
        st["retweets"] += it.get("retweets", 0)
        st["last_ts"] = max(st["last_ts"], it["ts"])
        st["_dept"][it["department"]] = st["_dept"].get(it["department"], 0) + 1
        if it["district"] != "Statewide":
            st["_dist"][it["district"]] = st["_dist"].get(it["district"], 0) + 1
        for tg in {t.lower() for t in tag_rx.findall(it["text"])}:
            st["_tags"][tg] = st["_tags"].get(tg, 0) + 1
        if it["sentiment"] == "negative":
            eng = it.get("likes", 0) + it.get("retweets", 0)
            if st["worst"] is None or eng >= st["worst"]["eng"]:
                st["worst"] = {"text": it["text"][:160], "url": it["url"], "eng": eng}

    handles_list = []
    for st in handle_stats.values():
        t = max(st["total"], 1)
        st["pos_pct"], st["neg_pct"], st["neu_pct"] = round(st["positive"] / t * 100, 1), round(st["negative"] / t * 100, 1), round(st["neutral"] / t * 100, 1)
        dept = st.pop("_dept")
        st["topics"] = _top({k: v for k, v in dept.items() if k != "General / Admin"} or dept, 3)
        st["districts"], st["hashtags"] = _top(st.pop("_dist"), 2), _top(st.pop("_tags"), 3)
        handles_list.append(st)
    handles_list.sort(key=lambda h: (h["total"], h["negative"]), reverse=True)

    leader_map = {
        ld["id"]: {
            "id": ld["id"], "name": ld["name"], "role": ld["role"], "party": ld["party"], "handle": ld["handle"],
            "x_total": 0, "x_positive": 0, "x_negative": 0, "x_neutral": 0,
            "media_total": 0, "total_buzz": 0, "total_positive": 0, "total_negative": 0, "total_neutral": 0,
            "likes": 0, "retweets": 0, "_dept": {}, "_tags": {}, "_h_pos": mk(), "_h_neg": mk(), "_h_neu": mk(), "latest_tweet": None,
        }
        for ld in LEADERS_CONFIG
    }
    for it in deduped:
        for lid in it.get("leaders") or []:
            row = leader_map.get(lid)
            if not row:
                continue
            row["total_buzz"] += 1
            row[f"total_{it['sentiment']}"] += 1
            if it["source"] == "X":
                row["x_total"] += 1
                row[f"x_{it['sentiment']}"] += 1
                row["likes"] += it.get("likes", 0)
                row["retweets"] += it.get("retweets", 0)
                row["_dept"][it["department"]] = row["_dept"].get(it["department"], 0) + 1
                for tg in {t.lower() for t in tag_rx.findall(it["text"])}:
                    row["_tags"][tg] = row["_tags"].get(tg, 0) + 1
                if row["latest_tweet"] is None:
                    row["latest_tweet"] = {"author": it["author"], "text": it["text"][:160], "sentiment": it["sentiment"], "url": it["url"], "time_str": it["time_str"]}
            else:
                row["media_total"] += 1

    for rec in day_daily.values():
        if rec.get("source") != "X":
            continue
        if div_key and not item_matches_division(rec, div_key):
            continue
        h, s = rec.get("hour", 0), rec.get("sentiment", "neutral")
        bk = "_h_pos" if s == "positive" else ("_h_neg" if s == "negative" else "_h_neu")
        for lid in rec.get("leaders") or []:
            if lid in leader_map and h in leader_map[lid][bk]:
                leader_map[lid][bk][h] += 1

    leaders_list = []
    for row in leader_map.values():
        xt = max(row["x_total"], 1)
        row["x_pos_pct"] = round(row["x_positive"] / xt * 100, 1) if row["x_total"] else 0.0
        row["x_neg_pct"] = round(row["x_negative"] / xt * 100, 1) if row["x_total"] else 0.0
        row["x_neu_pct"] = round(row["x_neutral"] / xt * 100, 1) if row["x_total"] else 0.0
        dept = row.pop("_dept")
        row["topics"] = _top({k: v for k, v in dept.items() if k != "General / Admin"} or dept, 3)
        row["hashtags"] = _top(row.pop("_tags"), 3)
        hp, hn, hu = row.pop("_h_pos"), row.pop("_h_neg"), row.pop("_h_neu")
        row["hourly_x"] = {"labels": [f"{h:02d}:00" for h in hours], "positive": [hp[h] for h in hours], "negative": [hn[h] for h in hours], "neutral": [hu[h] for h in hours]}
        leaders_list.append(row)
    leaders_list.sort(key=lambda x: (x["total_buzz"], x["x_total"]), reverse=True)

    day_pos_tot, day_neg_tot, day_neu_tot = sum(h_pos.values()), sum(h_neg.values()), sum(h_neu.values())
    day_all_tot = day_pos_tot + day_neg_tot + day_neu_tot
    day_xpos_tot, day_xneg_tot, day_xneu_tot = sum(hx_pos.values()), sum(hx_neg.values()), sum(hx_neu.values())
    use_day_tot = day_all_tot >= len(deduped)
    stat_pos = day_pos_tot if use_day_tot else cnt["positive"]
    stat_neg = day_neg_tot if use_day_tot else cnt["negative"]
    stat_neu = day_neu_tot if use_day_tot else cnt["neutral"]
    stat_tot = day_all_tot if use_day_tot else len(deduped)
    stat_xpos = day_xpos_tot if x_today_count >= by_src.get("X", 0) else xcnt["positive"]
    stat_xneg = day_xneg_tot if x_today_count >= by_src.get("X", 0) else xcnt["negative"]
    stat_xneu = day_xneu_tot if x_today_count >= by_src.get("X", 0) else xcnt["neutral"]
    stat_x_cnt = max(by_src.get("X", 0), x_today_count)

    total = max(stat_tot, 1)
    pct = lambda n: round(n / total * 100, 1)  # noqa: E731

    base_payload = {
        "server_time": now_ts, "updated_at": now_ist.strftime("%d %b %Y, %I:%M:%S %p IST"),
        "mode": "archive" if is_archive else "live", "active_date": active_date, "today_date": today_str,
        "active_division": div_key, "divisions": get_all_divisions(), "division_leaders": div_leaders_summary, "division_media_counts": div_media_counts,
        "division_refreshing": division_refreshing, "x_paused": is_x_search_paused(),
        "x_paused_by": str(AUTH_SETTINGS.get("x_paused_by") or ""),
        "x_paused_at_ist": _fmt_ist(float(AUTH_SETTINGS.get("x_paused_at") or 0.0)),
        "saved_days": sorted(DAY_STORES.keys(), reverse=True),
        "count": len(deduped),
        "learning": {"tokens": len(LEARNED_LEXICON), "overrides": len(ITEM_OVERRIDES)},
        "stats": {
            "total": stat_tot, "feed_loaded": len(deduped), "x_count": stat_x_cnt, "x_today_count": x_today_count,
            "day_total": day_all_tot, "sheet_linked": bool(GSHEET_WEBHOOK_URL) if user.get("is_admin") else False,
            "sheet_total_all": int(GSHEET_STATE.get("sheet_total", 0)),
            "news_count": by_src.get("NEWS", 0) + by_src.get("NEWSPAPER", 0),
            "yt_count": by_src.get("YOUTUBE", 0), "fb_count": by_src.get("FACEBOOK", 0), "ig_count": by_src.get("INSTAGRAM", 0),
            "positive": stat_pos, "negative": stat_neg, "neutral": stat_neu,
            "x_positive": stat_xpos, "x_negative": stat_xneg, "x_neutral": stat_xneu,
            "positive_pct": pct(stat_pos), "negative_pct": pct(stat_neg), "neutral_pct": pct(stat_neu),
            "hindi_count": hi_total, "english_count": en_total, "crisis_score": crisis_score(deduped, now_ts, is_archive),
        },
        "hourly_chart": {"labels": [f"{h:02d}:00" for h in hours], "positive": [h_pos[h] for h in hours], "negative": [h_neg[h] for h in hours], "neutral": [h_neu[h] for h in hours]},
        "hourly_chart_x": {"labels": [f"{h:02d}:00" for h in hours], "positive": [hx_pos[h] for h in hours], "negative": [hx_neg[h] for h in hours], "neutral": [hx_neu[h] for h in hours]},
        "districts": sorted([{"name": k, **v} for k, v in district_stats.items()], key=lambda x: (x["negative"], x["total"]), reverse=True)[:10],
        "departments": sorted([{"name": k, **v} for k, v in dept_stats.items()], key=lambda x: (x["negative"], x["total"]), reverse=True),
        "accounts": accounts_list, "handles": handles_list[:200], "leaders": leaders_list,
        "live_tv": live_tv,
    }

    if (not division_refreshing) or len(deduped) > 0:
        FEED_PAYLOAD_CACHE[dash_key] = {
            "ts": now_ts, "ver": DATA_VERSION, "base": base_payload, "items": deduped,
            "x_status": x_status, "x_error": x_error,
        }
    if len(FEED_PAYLOAD_CACHE) > 40:
        for old_k in sorted(FEED_PAYLOAD_CACHE, key=lambda k: FEED_PAYLOAD_CACHE[k]["ts"])[:15]:
            FEED_PAYLOAD_CACHE.pop(old_k, None)

    return _slice_feed_response(base_payload, deduped, page, page_size, is_adm, x_status, x_error, user_email=user["email"])



# ============================================================================
# TRENDING ENGINE: INDIA TRENDING vs RAJASTHAN SPECIFIC TRENDING (SEPARATE!)
# ============================================================================
RAJASTHAN_TREND_TERMS = [
    "rajasthan", "jaipur", "jodhpur", "udaipur", "kota", "ajmer", "bikaner", "bharatpur", "sikar",
    "alwar", "barmer", "nagaur", "jhunjhunu", "bhilwara", "pali", "dausa", "churu", "ganganagar",
    "hanumangarh", "chittorgarh", "banswara", "jaisalmer", "tonk", "karauli", "dholpur", "jhalawar",
    "sawai madhopur", "bhajanlal", "bhajan lal", "rajcmo", "gehlot", "sachin pilot", "dotasra",
    "diya kumari", "bairwa", "vasundhara", "kirodi", "jully", "beniwal", "dilawar", "rathore",
    "shekhawat", "rajkumar roat", "rpsc", "reet", "rssb", "rsmssb", "jda", "ercp", "marwar",
    "mewar", "shekhawati", "hadoti", "dhundhar", "bjp4rajasthan", "incrajasthan", "ras ", "si bharti",
    "राजस्थान", "जयपुर", "जोधपुर", "उदयपुर", "कोटा", "अजमेर", "बीकानेर", "भरतपुर", "सीकर", "अलवर",
    "बाड़मेर", "नागौर", "भजनलाल", "भजन लाल", "गहलोत", "पायलट", "डोटासरा", "दिया कुमारी", "वसुंधरा",
    "किरोड़ी", "बेनीवाल", "जूली", "दिलावर", "मारवाड़", "मेवाड़", "शेखावाटी", "हाड़ौती", "पेपर लीक",
]
RAJASTHAN_TREND_RX = compile_terms(RAJASTHAN_TREND_TERMS, full=False)


def _is_rajasthan_trend(text: str) -> bool:
    return bool(RAJASTHAN_TREND_RX.search((text or "").lower()))


async def _fetch_twikit_trends() -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Fetches REAL Twitter (X) Trends directly via the authenticated Twitter Cookie API (twikit):
      - India Trends: get_place_trends(23424848) -> fallback get_trends('trending') + get_trends('news')
      - Jaipur / Rajasthan Local Trends: get_place_trends(2295401)
    """
    global cookie_turn
    if is_x_search_paused():
        return [], []
    pool = get_cookie_pool()
    if not pool:
        return [], []
    n, now = len(pool), time.time()

    def _norm_trend_obj(t: Any, src_label: str) -> Optional[Dict[str, Any]]:
        if isinstance(t, dict):
            name = clean_text(t.get("name", "") or "")
            cnt_raw = t.get("tweets_count") or t.get("tweet_volume") or t.get("volume") or ""
            ctx = clean_text(t.get("domain_context", "") or "")
        else:
            name = clean_text(getattr(t, "name", "") or "")
            cnt_raw = getattr(t, "tweets_count", None) or getattr(t, "tweet_volume", None) or ""
            ctx = clean_text(getattr(t, "domain_context", "") or "")
        if not name or len(name) > 85:
            return None
        vol = ""
        if cnt_raw:
            s_cnt = str(cnt_raw).strip()
            if s_cnt.isdigit():
                v_i = int(s_cnt)
                vol = f"{v_i / 1000:.1f}K posts" if v_i >= 1000 else f"{v_i} posts"
            else:
                vol = s_cnt
        return {
            "name": name, "volume": vol, "context": ctx, "source": src_label,
            "url": f"https://x.com/search?q={urllib.parse.quote(name)}&f=live",
        }

    if X_CF_PAUSE_UNTIL > now:
        return [], []
    for step in range(min(n, 2)):
        idx = (cookie_turn + step) % n
        item = pool[idx]
        cd_until, _ = X_COOLDOWN.get(idx, (0.0, False))
        if cd_until > time.time():
            continue
        try:
            await _pace_x_call()
            if X_CF_PAUSE_UNTIL > time.time():
                return [], []
            client = X_CLIENTS.get(idx)
            if client is None:
                client = Client("en-US")
                client.set_cookies({"auth_token": item["auth_token"], "ct0": item["ct0"]})
                X_CLIENTS[idx] = client

            india_out: List[Dict[str, Any]] = []
            jaipur_out: List[Dict[str, Any]] = []
            seen_in: Set[str] = set()

            # Method A: Place-specific Twitter Trends via WOEID (India=23424848, Jaipur=2295401)
            if hasattr(client, "get_place_trends"):
                try:
                    pt_in = await asyncio.wait_for(client.get_place_trends(23424848), timeout=14)
                    raw_in = pt_in.get("trends", []) if isinstance(pt_in, dict) else (pt_in or [])
                    for t in raw_in[:30]:
                        row = _norm_trend_obj(t, "X API · India")
                        if row and compact_text(row["name"]) not in seen_in:
                            seen_in.add(compact_text(row["name"]))
                            india_out.append(row)
                except Exception as e:
                    log.debug("get_place_trends(India) note: %s", str(e)[:100])
                try:
                    pt_jpr = await asyncio.wait_for(client.get_place_trends(2295401), timeout=12)
                    raw_jpr = pt_jpr.get("trends", []) if isinstance(pt_jpr, dict) else (pt_jpr or [])
                    for t in raw_jpr[:25]:
                        row = _norm_trend_obj(t, "X API · Jaipur")
                        if row:
                            jaipur_out.append(row)
                except Exception as e:
                    log.debug("get_place_trends(Jaipur) note: %s", str(e)[:100])

            # Method B: Explore -> Trending & News tabs via twikit client.get_trends()
            if len(india_out) < 10 and hasattr(client, "get_trends"):
                for cat in ("trending", "news"):
                    try:
                        try:
                            tr_list = await asyncio.wait_for(client.get_trends(cat, count=25), timeout=14)
                        except TypeError:
                            tr_list = await asyncio.wait_for(client.get_trends(cat), timeout=14)
                        for t in (tr_list or [])[:30]:
                            row = _norm_trend_obj(t, "X API · Trending" if cat == "trending" else "X API · News")
                            if row and compact_text(row["name"]) not in seen_in:
                                seen_in.add(compact_text(row["name"]))
                                india_out.append(row)
                    except Exception as e:
                        if cat == "trending" and not india_out:
                            raise e

            if india_out or jaipur_out:
                _mark_cookie_ok(idx, item)
                cookie_turn = (idx + 1) % n
                health_ok("X API Trends", len(india_out) + len(jaipur_out))
                return india_out, jaipur_out
        except Exception as e:
            X_CLIENTS.pop(idx, None)
            kind = _mark_cookie_fail(idx, item, e)
            health_fail("X API Trends", e)
            if kind == "cloudflare":
                return [], []
    return [], []


async def _fetch_trends24(slug: str, source_label: str) -> List[Dict[str, Any]]:
    url = f"https://trends24.in/{slug.strip('/')}/"
    try:
        r = await _sem_get(url, kind="http", headers=HEADERS, timeout=9)
        if r.status_code != 200:
            return []
        body = r.text
        m = re.search(r'<ol[^>]*class="[^"]*trend-card__list[^"]*"[^>]*>(.*?)</ol>', body, re.S | re.I)
        block = m.group(1) if m else body[:25000]
        out: List[Dict[str, Any]] = []
        seen: Set[str] = set()
        for li in re.findall(r"<li[^>]*>(.*?)</li>", block, re.S | re.I)[:30]:
            am = re.search(r'<a[^>]*>(.*?)</a>', li, re.S | re.I)
            if not am:
                continue
            name = clean_text(am.group(1))
            if not name or len(name) > 80 or name.lower() in seen:
                continue
            seen.add(name.lower())
            vm = re.search(r'class="[^"]*tweet-count[^"]*"[^>]*>(.*?)</span>', li, re.S | re.I)
            vol = clean_text(vm.group(1)) if vm else ""
            out.append({
                "name": name, "volume": vol, "context": "", "source": source_label,
                "url": f"https://x.com/search?q={urllib.parse.quote(name)}&f=live",
            })
        if out:
            health_ok(f"X Mirror ({source_label})", len(out))
        return out
    except Exception as e:
        health_fail(f"X Mirror ({source_label})", e)
        return []


async def _fetch_getdaytrends(slug: str, source_label: str) -> List[Dict[str, Any]]:
    url = f"https://getdaytrends.com/{slug.strip('/')}/"
    try:
        r = await _sem_get(url, kind="http", headers=HEADERS, timeout=9)
        if r.status_code != 200:
            return []
        body = r.text
        out: List[Dict[str, Any]] = []
        seen: Set[str] = set()
        for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", body, re.S | re.I)[:40]:
            am = re.search(r'<a[^>]*href="[^"]*/trend/[^"]*"[^>]*>(.*?)</a>', tr, re.S | re.I)
            if not am:
                continue
            name = clean_text(am.group(1))
            if not name or len(name) > 80 or name.lower() in seen:
                continue
            seen.add(name.lower())
            vm = re.search(r'<span[^>]*class="[^"]*small[^"]*"[^>]*>(.*?)</span>', tr, re.S | re.I)
            vol = clean_text(vm.group(1)) if vm else ""
            out.append({
                "name": name, "volume": vol, "context": "", "source": source_label,
                "url": f"https://x.com/search?q={urllib.parse.quote(name)}&f=live",
            })
            if len(out) >= 25:
                break
        if out:
            health_ok(f"X Mirror ({source_label})", len(out))
        return out
    except Exception:
        return []


async def _fetch_iamrohit_trends(slug: str, source_label: str) -> List[Dict[str, Any]]:
    url = f"https://twitter-trends.iamrohit.in/{slug.strip('/')}"
    try:
        r = await _sem_get(url, kind="http", headers=HEADERS, timeout=9)
        if r.status_code != 200:
            return []
        body = r.text
        out: List[Dict[str, Any]] = []
        seen: Set[str] = set()
        for am in re.findall(r'<a[^>]*class="[^"]*tweet[^"]*"[^>]*>(.*?)</a>', body, re.S | re.I)[:30]:
            name = clean_text(am)
            if not name or len(name) > 80 or name.lower() in seen:
                continue
            seen.add(name.lower())
            out.append({
                "name": name, "volume": "", "context": "", "source": source_label,
                "url": f"https://x.com/search?q={urllib.parse.quote(name)}&f=live",
            })
        if out:
            health_ok(f"X Mirror ({source_label})", len(out))
        return out
    except Exception:
        return []


def _extract_live_rajasthan_buzz() -> List[Dict[str, Any]]:
    now_ts = time.time()
    recent = all_recent_tweets(now_ts, hours_back=12) + all_recent_media(now_ts, hours_back=12)
    tag_rx = re.compile(r"#[\w\u0900-\u097F]{2,36}")
    stats: Dict[str, Dict[str, Any]] = {}

    for it in recent:
        s = it.get("sentiment", "neutral")
        src = it.get("source", "NEWS")
        found = set(tag_rx.findall(it.get("text", "")))
        for raw_tg in found:
            key = raw_tg.lower()
            rec = stats.setdefault(key, {"name": raw_tg, "count": 0, "x_count": 0, "positive": 0, "negative": 0, "neutral": 0})
            rec["count"] += 1
            if src == "X":
                rec["x_count"] += 1
            rec[s] += 1

    ranked = sorted(stats.values(), key=lambda x: (x["x_count"], x["count"]), reverse=True)[:18]
    out = []
    for r in ranked:
        out.append({
            "name": r["name"],
            "volume": f"{r['count']} posts ({r['x_count']} X)",
            "context": f"+{r['positive']} Pos · -{r['negative']} Neg · ○{r['neutral']} Neu",
            "source": "Live RJ X Radar",
            "positive": r["positive"], "negative": r["negative"], "neutral": r["neutral"],
            "is_rajasthan": True,
            "url": f"https://x.com/search?q={urllib.parse.quote(r['name'])}&f=live",
        })
    return out


async def _fetch_local_rj_news_topics() -> List[Dict[str, Any]]:
    """Local Rajasthan trending news headlines (429-proof Google -> Bing -> Direct RSS) for local column."""
    try:
        items = await _fetch_gn_rss_items("राजस्थान OR जयपुर OR भजनलाल when:12h", lang="hi", source="NEWS", limit=12)
        out = []
        seen: Set[str] = set()
        for it in items:
            title = clean_text(it.get("text", ""))
            if not title or len(title) < 8:
                continue
            k = compact_text(title)[:35]
            if k in seen:
                continue
            seen.add(k)
            out.append({
                "name": title[:72] + ("…" if len(title) > 72 else ""),
                "volume": it.get("author") or "Local Media",
                "context": "Local Rajasthan Buzz",
                "source": "Local RJ News",
                "is_rajasthan": True,
                "url": safe_url(it.get("url", "")) or f"https://x.com/search?q={urllib.parse.quote(title[:40])}&f=live",
            })
        return out[:8]
    except Exception:
        return []


async def get_trending_data(force: bool = False) -> Dict[str, Any]:
    async def factory():
        global LAST_GOOD_X_INDIA_TRENDS, LAST_GOOD_X_JAIPUR_TRENDS
        # 1. Primary: Official Twitter Cookie API (twikit) for India & Jaipur
        tw_res = await _fetch_twikit_trends()
        x_api_in, x_api_jpr = tw_res if isinstance(tw_res, tuple) else ([], [])

        # 2. Fetch Twitter-only web mirrors in parallel for Jaipur local & backup India X trends
        t24_in, gdt_in, rohit_in, t24_jpr, gdt_jpr, rohit_jpr = await asyncio.gather(
            _fetch_trends24("india", "X India") if len(x_api_in) < 12 else asyncio.sleep(0, result=[]),
            _fetch_getdaytrends("india", "X India") if len(x_api_in) < 12 else asyncio.sleep(0, result=[]),
            _fetch_iamrohit_trends("india", "X India") if len(x_api_in) < 12 else asyncio.sleep(0, result=[]),
            _fetch_trends24("india/jaipur", "X Jaipur") if len(x_api_jpr) < 8 else asyncio.sleep(0, result=[]),
            _fetch_getdaytrends("india/jaipur", "X Jaipur") if len(x_api_jpr) < 8 else asyncio.sleep(0, result=[]),
            _fetch_iamrohit_trends("india/jaipur", "X Jaipur") if len(x_api_jpr) < 8 else asyncio.sleep(0, result=[]),
            return_exceptions=True,
        )
        t24_in = t24_in if isinstance(t24_in, list) else []
        gdt_in = gdt_in if isinstance(gdt_in, list) else []
        rohit_in = rohit_in if isinstance(rohit_in, list) else []
        t24_jpr = t24_jpr if isinstance(t24_jpr, list) else []
        gdt_jpr = gdt_jpr if isinstance(gdt_jpr, list) else []
        rohit_jpr = rohit_jpr if isinstance(rohit_jpr, list) else []

        # Combine ONLY real Twitter (X) Trends for India (NO Google Trends!)
        raw_in_sources = x_api_in + t24_in + gdt_in + rohit_in
        if raw_in_sources:
            LAST_GOOD_X_INDIA_TRENDS = raw_in_sources[:30]
        elif LAST_GOOD_X_INDIA_TRENDS:
            raw_in_sources = LAST_GOOD_X_INDIA_TRENDS

        raw_jpr_sources = x_api_jpr + t24_jpr + gdt_jpr + rohit_jpr
        if raw_jpr_sources:
            LAST_GOOD_X_JAIPUR_TRENDS = raw_jpr_sources[:25]
        elif LAST_GOOD_X_JAIPUR_TRENDS:
            raw_jpr_sources = LAST_GOOD_X_JAIPUR_TRENDS

        india_list: List[Dict[str, Any]] = []
        seen_in: Set[str] = set()
        for row in raw_in_sources:
            k = compact_text(row["name"])
            if not k or k in seen_in:
                continue
            seen_in.add(k)
            is_rj = _is_rajasthan_trend(row["name"] + " " + row.get("context", ""))
            india_list.append({**row, "rank": len(india_list) + 1, "is_rajasthan": is_rj})
            if len(india_list) >= 25:
                break

        # 2. RAJASTHAN / LOCAL SPECIFIC TRENDING (Jaipur X + India RJ matches + Live RJ X Hashtags + Local RJ News)
        rj_list: List[Dict[str, Any]] = []
        seen_rj: Set[str] = set()

        def _push_rj(row: Dict[str, Any], src_override: Optional[str] = None):
            k = compact_text(row["name"])
            if not k or k in seen_rj:
                return
            seen_rj.add(k)
            item = dict(row)
            if src_override:
                item["source"] = src_override
            item["rank"] = len(rj_list) + 1
            item["is_rajasthan"] = True
            rj_list.append(item)

        # (a) Any Rajasthan-specific topic currently trending on Twitter India
        for row in india_list:
            if row.get("is_rajasthan"):
                _push_rj(row, src_override=f"{row['source']} · RJ")

        # (b) Jaipur Local Twitter Trends
        india_top10_keys = {compact_text(x["name"]) for x in india_list[:10]}
        for row in raw_jpr_sources:
            if _is_rajasthan_trend(row["name"]) or compact_text(row["name"]) not in india_top10_keys:
                _push_rj(row, src_override="X Jaipur Local")

        # (c) Live Rajasthan X Hashtags & Buzzing Topics from our real-time feed
        for row in _extract_live_rajasthan_buzz():
            _push_rj(row)

        # (d) Local Rajasthan News Buzz (if local list has space)
        if len(rj_list) < 15:
            local_news = await _fetch_local_rj_news_topics()
            for row in local_news:
                _push_rj(row)
                if len(rj_list) >= 25:
                    break

        x_source_mode = "Twitter API (Live)" if x_api_in else ("X Trends Mirror" if (t24_in or gdt_in or rohit_in) else "Cached X Trends")
        return {
            "updated_at": datetime.now(IST).strftime("%d %b %Y, %I:%M:%S %p IST"),
            "x_trend_source": x_source_mode,
            "india_trends": india_list[:25],
            "rajasthan_trends": rj_list[:25],
        }

    return await swr("trending:in_rj", 180, factory, force=force, min_gap=25)


@app.get("/api/trending")
async def api_trending(force: bool = Query(default=False), user: Dict[str, Any] = Depends(require_user)):
    data = dict(await get_trending_data(force=force))
    if not user.get("is_admin"):
        data.pop("x_trend_source", None)
    return data


# ============================================================================
# DEDICATED REALTIME HANDLE WATCHLIST (PER-USER PRIVATE + INSTANT NOTIFICATIONS)
# ============================================================================
def normalize_x_handle(raw: str) -> str:
    s = (raw or "").strip()
    m = re.search(r"(?:twitter\.com|x\.com)/([A-Za-z0-9_]{1,20})", s, re.I)
    if m:
        s = m.group(1)
    s = s.lstrip("@").strip()
    s = re.sub(r"[^A-Za-z0-9_]", "", s)
    return s[:20]


def _store_watch_tweets(items: List[Dict[str, Any]]):
    if not items:
        return
    ingest_items(items)
    for it in items:
        h = (it.get("handle") or "").lstrip("@").lower()
        if not h:
            continue
        bucket = WATCH_CACHE.setdefault(h, {})
        old = bucket.get(it["id"])
        if old:
            it["ingested_at"] = old.get("ingested_at", it["ingested_at"])
        bucket[it["id"]] = it
        if len(bucket) > 150:
            for k in sorted(bucket, key=lambda x: bucket[x].get("ts", 0))[:len(bucket) - 150]:
                bucket.pop(k, None)


def _cached_tweets_for_handles(handles: List[str]) -> List[Dict[str, Any]]:
    want = {h.lower() for h in handles if h}
    if not want:
        return []
    seen: Set[str] = set()
    out: List[Dict[str, Any]] = []
    for h in want:
        for it in (WATCH_CACHE.get(h) or {}).values():
            if it["id"] not in seen:
                seen.add(it["id"])
                out.append(it)
    for b in DAY_STORES.values():
        for it in b["tweets"].values():
            ih = (it.get("handle") or "").lstrip("@").lower()
            if ih in want and it["id"] not in seen:
                seen.add(it["id"])
                out.append(it)
    out.sort(key=lambda x: x.get("ts", 0), reverse=True)
    return out[:500]


_WATCH_HANDLE_TS: Dict[str, float] = {}
_WATCH_BG_TASKS: Dict[str, asyncio.Task] = {}


async def fetch_watchlist_handles(handles: List[str], force: bool = False) -> Tuple[List[Dict[str, Any]], str, str]:
    clean_h = [normalize_x_handle(h).lower() for h in handles if normalize_x_handle(h)]
    clean_h = list(dict.fromkeys(clean_h))
    if not clean_h:
        return [], "idle", ""
    if is_x_search_paused():
        return _cached_tweets_for_handles(clean_h), "paused", "X search is manually paused by Super Admin (showing saved tweets)."
    if not get_cookie_pool():
        return _cached_tweets_for_handles(clean_h), "no_cookies", "Please configure X API cookies in Render Environment settings."

    now_w = time.time()
    ttl_w = 10.0 if force else 45.0
    stale_h = [h for h in clean_h if (now_w - _WATCH_HANDLE_TS.get(h, 0.0)) >= ttl_w]
    if not stale_h:
        return _cached_tweets_for_handles(clean_h), "live", ""

    key = "wl:" + "|".join(sorted(stale_h))

    async def factory():
        err_msg = ""
        # Paginated Handle Watch fetch (extra_pages=2..3) so we pull 60-100+ tweets instead of stopping at ~21!
        chunks = [stale_h[i:i + 2] for i in range(0, len(stale_h), 2)]
        pages_per_batch = 3 if (force or len(stale_h) == 1) else 2
        fetched_total = 0
        seen_in_batch: Set[str] = set()
        for ch in chunks:
            q = "(" + " OR ".join(f"from:{h}" for h in ch) + ") -filter:retweets"
            try:
                items = await x_search_query(q, ch, count=40, force=force, extra_pages=pages_per_batch, allow_foreign=True)
                _store_watch_tweets(items)
                fetched_total += len(items)
                ts_done = time.time()
                for h_c in ch:
                    _WATCH_HANDLE_TS[h_c] = ts_done
                for it in items:
                    ih = (it.get("handle") or "").lstrip("@").lower()
                    if ih:
                        seen_in_batch.add(ih)
            except Exception as e:
                err_msg = str(e)[:120]
        # Targeted solo check for leaders who got <5 hits in a busy multi-handle batch (so every handle shows deep tweets!)
        missing_h = [h for h in stale_h if h not in seen_in_batch or len(WATCH_CACHE.get(h) or {}) < 5]
        if len(stale_h) > 1 and missing_h and not err_msg:
            for mh in missing_h[:8]:
                try:
                    m_items = await x_search_query(f"from:{mh} -filter:retweets", [mh], count=40, force=force, extra_pages=2, allow_foreign=True)
                    _store_watch_tweets(m_items)
                    fetched_total += len(m_items)
                    _WATCH_HANDLE_TS[mh] = time.time()
                except Exception:
                    break
        if fetched_total > 0:
            health_ok("X Handle Watch", fetched_total)
            return {"status": "live", "error": ""}
        return {"status": "warning" if err_msg else "live", "error": err_msg}

    res = await swr(key, 45, factory, force=force, min_gap=10)
    return _cached_tweets_for_handles(clean_h), res["status"], res["error"]


def _trigger_watch_bg_refresh(handles: List[str]) -> bool:
    clean_h = sorted({normalize_x_handle(h).lower() for h in handles if normalize_x_handle(h)})
    if not clean_h or is_x_search_paused() or not get_cookie_pool():
        return False
    tkey = "|".join(clean_h)
    ex = _WATCH_BG_TASKS.get(tkey)
    if ex and not ex.done():
        return True
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return False

    async def _runner():
        try:
            await fetch_watchlist_handles(clean_h, force=False)
        except Exception as e:
            log.debug("watch bg refresh skip: %s", e)
        finally:
            _WATCH_BG_TASKS.pop(tkey, None)

    t = loop.create_task(_runner())
    _WATCH_BG_TASKS[tkey] = t
    BG_TASKS.add(t)
    t.add_done_callback(BG_TASKS.discard)
    return True


class WatchlistAddReq(BaseModel):
    handle: str


@app.get("/api/watchlist")
async def api_watchlist(
    handle: str = Query(default=""),
    force: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    u = USERS_DB.get(user["email"])
    handles = list(u.get("watchlist") or []) if u else []
    target_handles = handles
    sel = normalize_x_handle(handle).lower()
    if sel:
        if sel in [h.lower() for h in handles]:
            target_handles = [sel]
        else:
            target_handles = []

    cached_now = _cached_tweets_for_handles(target_handles)
    refreshing = False
    if not force and target_handles:
        now_w = time.time()
        has_stale = any((now_w - _WATCH_HANDLE_TS.get(h.lower(), 0.0)) >= 45.0 for h in target_handles)
        if cached_now:
            # Instant response (<20ms)! Refresh stale handles non-blockingly in the background.
            if has_stale:
                refreshing = _trigger_watch_bg_refresh(target_handles)
            items, status, err = cached_now, ("paused" if is_x_search_paused() else "live"), ""
        else:
            items, status, err = await fetch_watchlist_handles(target_handles, force=False)
    else:
        items, status, err = await fetch_watchlist_handles(target_handles, force=force)

    counts_by_handle: Dict[str, int] = {h.lower(): 0 for h in handles}
    for it in _cached_tweets_for_handles(handles):
        ih = (it.get("handle") or "").lstrip("@").lower()
        if ih in counts_by_handle:
            counts_by_handle[ih] += 1

    return {
        "server_time": time.time(),
        "updated_at": datetime.now(IST).strftime("%I:%M:%S %p IST"),
        "handles": handles,
        "selected_handle": sel,
        "counts": counts_by_handle,
        "refreshing": refreshing,
        "status": status if user.get("is_admin") else "live",
        "error": err if user.get("is_admin") else "",
        "items": items,
    }


@app.post("/api/watchlist/add")
async def api_watchlist_add(req: WatchlistAddReq, user: Dict[str, Any] = Depends(require_user)):
    h = normalize_x_handle(req.handle)
    if len(h) < 2:
        raise HTTPException(400, "Please enter a valid X (Twitter) handle (e.g. @BhajanlalBjp or RajCMO).")
    u = USERS_DB.get(user["email"])
    if not u:
        raise HTTPException(401, "user_not_found")
    wl: List[str] = list(u.get("watchlist") or [])
    if h.lower() not in [x.lower() for x in wl]:
        if len(wl) >= 15:
            raise HTTPException(400, "You can monitor a maximum of 15 handles per account.")
        wl.insert(0, h)
        u["watchlist"] = wl
        mark_auth_dirty()
        record_user_event(user["email"], "WATCHLIST", f"Added @{h}", ip=user["ip"], device=user["device"], actor_name=user["name"])
        schedule_save()

    items, status, err = await fetch_watchlist_handles([h], force=True)
    return {"ok": True, "handle": h, "handles": wl, "status": status if user.get("is_admin") else "live", "error": err if user.get("is_admin") else "", "fetched": len(items)}


@app.delete("/api/watchlist/{handle}")
async def api_watchlist_delete(handle: str, user: Dict[str, Any] = Depends(require_user)):
    h = normalize_x_handle(handle).lower()
    u = USERS_DB.get(user["email"])
    if not u:
        raise HTTPException(401, "user_not_found")
    wl = [x for x in (u.get("watchlist") or []) if x.lower() != h]
    u["watchlist"] = wl
    mark_auth_dirty()
    record_user_event(user["email"], "WATCHLIST", f"Removed @{h}", ip=user["ip"], device=user["device"], actor_name=user["name"])
    schedule_save()
    return {"ok": True, "handles": wl}



# ============================================================================
# GOOGLE SHEET PERMANENT ARCHIVE — ALL SOURCES (X + WEB NEWS + PAPERS + YT + FB/IG)
# ============================================================================
def _tweet_to_sheet_row(it: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "id": str(it.get("id", "")),
        "source": str(it.get("source", "X")).upper(),
        "date_ist": str(it.get("date_ist", "")),
        "time_str": str(it.get("time_str", "")),
        "sentiment": str(it.get("sentiment", "neutral")).lower(),
        "confidence": int(it.get("confidence", 0) or 0),
        "author": str(it.get("author", ""))[:120],
        "handle": str(it.get("handle", ""))[:60],
        "district": str(it.get("district", "Statewide")),
        "department": str(it.get("department", "General / Admin")),
        "leaders": ", ".join(it.get("leaders") or []),
        "text": str(it.get("text", ""))[:800],
        "likes": int(it.get("likes", 0) or 0),
        "retweets": int(it.get("retweets", 0) or 0),
        "url": str(it.get("url", "")),
        "ts": float(it.get("ts", 0) or 0),
    }


def _sheet_row_to_item(r: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    tid = str(r.get("id") or "").strip()
    text = clean_text(str(r.get("text") or ""))
    if not text:
        return None
    if not tid:
        tid = f"gs_{hid(text[:60], str(r.get('url', '')))}"
    src_raw = str(r.get("source") or "").strip().upper()
    if src_raw not in ("X", "NEWS", "NEWSPAPER", "YOUTUBE", "FACEBOOK", "INSTAGRAM"):
        if tid.startswith("yt_"):
            src_raw = "YOUTUBE"
        elif tid.startswith("newspaper_"):
            src_raw = "NEWSPAPER"
        elif tid.startswith(("gn_", "news_")):
            src_raw = "NEWS"
        elif tid.startswith(("fbs_", "fbad_", "clip_")):
            src_raw = "FACEBOOK"
        else:
            src_raw = "X"

    ts_val = None
    try:
        if r.get("ts") and float(r["ts"]) > 1_000_000_000:
            ts_val = float(r["ts"])
    except Exception:
        pass
    if ts_val is None and r.get("date_ist"):
        try:
            d_s = str(r["date_ist"]).strip()[:10]
            t_s = str(r.get("time_str") or "12:00 PM").strip()
            dt = datetime.strptime(f"{d_s} {t_s}", "%Y-%m-%d %I:%M %p").replace(tzinfo=IST)
            ts_val = dt.timestamp()
        except Exception:
            try:
                ts_val = datetime.strptime(str(r["date_ist"]).strip()[:10], "%Y-%m-%d").replace(tzinfo=IST).timestamp() + 43200
            except Exception:
                ts_val = time.time()
    item = build_item(
        id_=tid, source=src_raw,
        author=str(r.get("author") or r.get("handle") or src_raw),
        handle=str(r.get("handle") or ""),
        text=text, url=str(r.get("url") or ""), ts=ts_val,
        likes=int(r.get("likes") or 0), retweets=int(r.get("retweets") or 0),
    )
    stored_sent = str(r.get("sentiment") or "").strip().lower()
    if stored_sent in ("positive", "negative", "neutral"):
        item["sentiment"] = stored_sent
        item["risk"] = "ALERT" if stored_sent == "negative" else ("POSITIVE" if stored_sent == "positive" else "INFO")
    item["_from_archive"] = True
    return item


def get_gsheet_status_local() -> Dict[str, Any]:
    return {
        "configured": bool(GSHEET_WEBHOOK_URL),
        "ok": bool(GSHEET_STATE.get("ok")),
        "sheet_url": GSHEET_STATE.get("sheet_url", ""),
        "export_url": GSHEET_STATE.get("export_url", ""),
        "pending_count": len(GSHEET_PENDING),
        "synced_session": int(GSHEET_STATE.get("synced_session", 0)),
        "sheet_total": int(GSHEET_STATE.get("sheet_total", 0)),
        "sheet_pos": int(GSHEET_STATE.get("sheet_pos", 0)),
        "sheet_neg": int(GSHEET_STATE.get("sheet_neg", 0)),
        "sheet_neu": int(GSHEET_STATE.get("sheet_neu", 0)),
        "sheet_media": int(GSHEET_STATE.get("sheet_media", 0)),
        "last_sync_ist": _fmt_ist(GSHEET_STATE.get("last_sync_ts", 0)),
        "last_err": GSHEET_STATE.get("last_err", ""),
    }


async def flush_gsheet_queue(batch_size: int = 150) -> Dict[str, Any]:
    if not GSHEET_WEBHOOK_URL or not GSHEET_PENDING:
        return get_gsheet_status_local()
    lock = LOCKS.setdefault("gsheet_sync", asyncio.Lock())
    async with lock:
        keys = list(GSHEET_PENDING.keys())[:batch_size]
        if not keys:
            return get_gsheet_status_local()
        rows = [_tweet_to_sheet_row(GSHEET_PENDING[k]) for k in keys if k in GSHEET_PENDING]
        payload = {"action": "append", "secret": GSHEET_SECRET, "rows": rows}
        try:
            r = await _sem_post(GSHEET_WEBHOOK_URL, kind="gsheet", json=payload, headers={"Content-Type": "application/json"}, timeout=24)
            r.raise_for_status()
            data = r.json()
            if not data.get("ok"):
                raise RuntimeError(data.get("error") or "Apps Script returned ok=false")
            for k in keys:
                GSHEET_PENDING.pop(k, None)
                GSHEET_SYNCED_IDS.add(k)
            if len(GSHEET_SYNCED_IDS) > 8000:
                for old_k in list(GSHEET_SYNCED_IDS)[:2000]:
                    GSHEET_SYNCED_IDS.discard(old_k)
            GSHEET_STATE.update({
                "configured": True, "ok": True,
                "sheet_url": data.get("sheet_url") or GSHEET_STATE.get("sheet_url", ""),
                "export_url": data.get("export_url") or GSHEET_STATE.get("export_url", ""),
                "synced_session": int(GSHEET_STATE.get("synced_session", 0)) + int(data.get("added", len(rows))),
                "sheet_total": int(data.get("total", GSHEET_STATE.get("sheet_total", 0))),
                "sheet_pos": int(data.get("positive", GSHEET_STATE.get("sheet_pos", 0))),
                "sheet_neg": int(data.get("negative", GSHEET_STATE.get("sheet_neg", 0))),
                "sheet_neu": int(data.get("neutral", GSHEET_STATE.get("sheet_neu", 0))),
                "sheet_media": int(data.get("media", GSHEET_STATE.get("sheet_media", 0))),
                "last_sync_ts": time.time(), "last_err": "",
            })
            health_ok("Google Sheet Archive", GSHEET_STATE["sheet_total"])
        except Exception as e:
            GSHEET_STATE["ok"] = False
            GSHEET_STATE["last_err"] = str(e)[:160]
            health_fail("Google Sheet Archive", e)
            log.warning("GSheet sync fail: %s", e)
        return get_gsheet_status_local()


async def gsheet_fetch_remote_stats() -> Dict[str, Any]:
    if not GSHEET_WEBHOOK_URL:
        return get_gsheet_status_local()
    try:
        params = {"action": "stats"}
        if GSHEET_SECRET:
            params["secret"] = GSHEET_SECRET
        r = await _sem_get(GSHEET_WEBHOOK_URL, kind="gsheet", params=params, timeout=15)
        r.raise_for_status()
        data = r.json()
        if data.get("ok"):
            GSHEET_STATE.update({
                "configured": True, "ok": True,
                "sheet_url": data.get("sheet_url") or GSHEET_STATE.get("sheet_url", ""),
                "export_url": data.get("export_url") or GSHEET_STATE.get("export_url", ""),
                "sheet_total": int(data.get("total", 0)),
                "sheet_pos": int(data.get("positive", 0)),
                "sheet_neg": int(data.get("negative", 0)),
                "sheet_neu": int(data.get("neutral", 0)),
                "sheet_media": int(data.get("media", 0)),
                "last_err": "",
            })
    except Exception as e:
        GSHEET_STATE["last_err"] = str(e)[:160]
    return get_gsheet_status_local()


async def gsheet_query_rows(q: str = "", date: str = "", sentiment: str = "", source: str = "", limit: int = 120) -> List[Dict[str, Any]]:
    if not GSHEET_WEBHOOK_URL:
        return []
    if "|" in (q or ""):
        # Pre-built multi-district / bilingual OR query (e.g. for a full Rajasthan Division)
        q_param = "|".join(dict.fromkeys(x.strip() for x in q.split("|") if x.strip()))[:320]
    else:
        variants = expand_keyword_variants(q, include_bilingual=True, max_variants=6) if q.strip() else []
        q_param = "|".join(variants) if variants else q.strip()
    params: Dict[str, Any] = {
        "action": "search", "q": q_param, "date": date.strip(),
        "sentiment": sentiment.strip().lower(), "source": source.strip().upper(),
        "limit": min(max(10, limit), 6000),
    }
    if GSHEET_SECRET:
        params["secret"] = GSHEET_SECRET
    try:
        r = await _sem_get(GSHEET_WEBHOOK_URL, kind="gsheet", params=params, timeout=18)
        r.raise_for_status()
        data = r.json()
        if not data.get("ok"):
            return []
        if data.get("sheet_url"):
            GSHEET_STATE["sheet_url"] = data["sheet_url"]
        if data.get("export_url"):
            GSHEET_STATE["export_url"] = data["export_url"]
        out: List[Dict[str, Any]] = []
        for row in (data.get("rows") or []):
            it = _sheet_row_to_item(row)
            if it:
                out.append(it)
        return out
    except Exception as e:
        log.warning("GSheet query fail: %s", e)
        return []


async def gsheet_query_cached(q: str = "", date: str = "", sentiment: str = "", source: str = "", limit: int = 120) -> List[Dict[str, Any]]:
    if not GSHEET_WEBHOOK_URL:
        return []
    key = f"gsq:{q.lower().strip()}:{date.strip()}:{sentiment.lower().strip()}:{source.upper().strip()}:{limit}"
    return await swr(key, 120, lambda: gsheet_query_rows(q=q, date=date, sentiment=sentiment, source=source, limit=limit), force=False, min_gap=20)


async def gsheet_query_division(div_key: str, date: str = "", limit: int = 300) -> List[Dict[str, Any]]:
    """Queries Google Sheet for ALL districts (EN + HI) of a Rajasthan Division in ONE fast call."""
    if not GSHEET_WEBHOOK_URL or not div_key:
        return []
    en_t, hi_t = division_district_aliases(div_key)
    terms = list(dict.fromkeys([div_key] + en_t[:6] + hi_t[:6]))
    q_multi = "|".join(terms[:12])
    rows = await gsheet_query_cached(q=q_multi, date=date, limit=limit)
    return _tag_division_items(rows, div_key)


def _merge_sheet_items_into_day(target_date: str, rows: List[Dict[str, Any]]) -> int:
    """Merges Google Sheet archived items into DAY_STORES[target_date] without re-queuing them for upload."""
    if not target_date or not rows:
        return 0
    b = _day_bucket(target_date)
    added = 0
    for it in rows:
        if not isinstance(it, dict) or not it.get("id"):
            continue
        if it.get("date_ist") and it.get("date_ist") != target_date:
            continue
        iid = it["id"]
        GSHEET_SYNCED_IDS.add(iid)
        sub = "tweets" if it.get("source") == "X" else "media"
        if iid not in b[sub]:
            b[sub][iid] = it
            added += 1
        if iid not in b["daily"]:
            b["daily"][iid] = _daily_rec(it)
    if added > 0:
        _bump_data_version()
    return added


async def gsheet_day_hydrate(target_date: str, force: bool = False) -> int:
    """Hydrates full-day tweets & media from Google Sheet so graphs & KPIs never get capped or lose counts after restart."""
    if not GSHEET_WEBHOOK_URL or not target_date:
        return 0
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    ttl = 120.0 if target_date == today_str else 600.0
    key = f"gs_hydrate_day:{target_date}"

    async def factory():
        try:
            rows = await asyncio.wait_for(gsheet_query_rows(date=target_date, limit=3000), timeout=12)
            added = _merge_sheet_items_into_day(target_date, rows)
            return {"count": len(rows), "added": added}
        except Exception as e:
            log.warning("gsheet_day_hydrate(%s) skip: %s", target_date, e)
            return {"count": 0, "added": 0}

    res = await swr(key, ttl, factory, force=force, min_gap=15)
    return int((res or {}).get("count", 0))


@app.get("/api/admin/sheet-archive/status")
async def admin_sheet_status(admin: Dict[str, Any] = Depends(require_admin)):
    return await gsheet_fetch_remote_stats()


@app.post("/api/admin/sheet-archive/sync")
async def admin_sheet_sync_now(admin: Dict[str, Any] = Depends(require_admin)):
    if not GSHEET_WEBHOOK_URL:
        raise HTTPException(400, "GSHEET_WEBHOOK_URL is not configured in Render Environment settings.")
    # Queue ALL unsynced Tweets + Web News + Newspapers + YouTube + FB/IG across all days!
    for b in DAY_STORES.values():
        for sub in ("tweets", "media"):
            for tid, it in b[sub].items():
                if tid not in GSHEET_SYNCED_IDS:
                    GSHEET_PENDING[tid] = it
    for tid, it in MANUAL_STORE.items():
        if tid not in GSHEET_SYNCED_IDS:
            GSHEET_PENDING[tid] = it
    for _ in range(6):
        if not GSHEET_PENDING:
            break
        await flush_gsheet_queue(batch_size=100)
    return {"ok": bool(GSHEET_STATE.get("ok")), "gsheet": get_gsheet_status_local()}


@app.get("/api/admin/sheet-archive/search")
async def admin_sheet_search(
    q: str = Query(default=""),
    date: str = Query(default=""),
    sentiment: str = Query(default=""),
    source: str = Query(default=""),
    admin: Dict[str, Any] = Depends(require_admin),
):
    if not GSHEET_WEBHOOK_URL:
        return {"ok": False, "configured": False, "items": [], "error": "GSHEET_WEBHOOK_URL not configured"}
    items = await gsheet_query_rows(q=q, date=date, sentiment=sentiment, source=source, limit=200)
    return {"ok": True, "configured": True, "count": len(items), "items": items}


@app.get("/api/admin/sheet-archive/export.xlsx")
async def admin_sheet_export_xlsx(
    date: str = Query(default=""),
    admin: Dict[str, Any] = Depends(require_admin),
):
    """Exports ALL sources (X, Web News, Papers, YouTube, FB/IG) into 5 sheets: All Archive, Positive, Negative, Neutral, News & YouTube."""
    rows_items: List[Dict[str, Any]] = []
    seen_ids: Set[str] = set()
    target_date = date.strip()

    if GSHEET_WEBHOOK_URL:
        gs_items = await gsheet_query_rows(q="", date=target_date, sentiment="", limit=3000)
        for it in gs_items:
            if it["id"] not in seen_ids:
                seen_ids.add(it["id"])
                rows_items.append(it)

    for d_key, b in DAY_STORES.items():
        if target_date and d_key != target_date:
            continue
        for sub in ("tweets", "media"):
            for it in b[sub].values():
                if it["id"] not in seen_ids:
                    seen_ids.add(it["id"])
                    rows_items.append(it)

    rows_items.sort(key=lambda x: x.get("ts", 0), reverse=True)
    header = ["Item ID", "Source", "Date (IST)", "Time (IST)", "Sentiment", "Confidence %", "Author", "Handle", "District", "Department", "Leaders", "Content / Headline", "Likes", "Retweets", "Link"]

    def _to_row(it: Dict[str, Any]) -> List[Any]:
        return [
            it.get("id", ""), str(it.get("source", "X")).upper(), it.get("date_ist", ""), it.get("time_str", ""),
            str(it.get("sentiment", "neutral")).upper(), int(it.get("confidence", 0) or 0),
            it.get("author", ""), it.get("handle", ""), it.get("district", ""),
            it.get("department", ""), ", ".join(it.get("leaders") or []),
            it.get("text", ""), int(it.get("likes", 0) or 0), int(it.get("retweets", 0) or 0), it.get("url", ""),
        ]

    s_all = [header] + [_to_row(it) for it in rows_items]
    s_pos = [header] + [_to_row(it) for it in rows_items if it.get("sentiment") == "positive"]
    s_neg = [header] + [_to_row(it) for it in rows_items if it.get("sentiment") == "negative"]
    s_neu = [header] + [_to_row(it) for it in rows_items if it.get("sentiment") == "neutral"]
    s_med = [header] + [_to_row(it) for it in rows_items if it.get("source") != "X"]

    xlsx = await asyncio.to_thread(build_xlsx_bytes, [
        ("All Archive", s_all),
        ("Positive", s_pos),
        ("Negative", s_neg),
        ("Neutral", s_neu),
        ("News & YouTube", s_med),
    ])
    fname = f"CIU_Watch_Full_Archive_{target_date or 'ALL'}.xlsx"
    return Response(
        content=xlsx,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


# ============================================================================
# TOP 10 RAJASTHAN NEWS ENGINE — DOUBLE DATE-VERIFIED CROSS-PLATFORM CONVERGENCE
# ============================================================================
_TOP5_STOP = STOPWORDS | {
    "cm", "pm", "bjp", "inc", "govt", "government", "minister", "state", "district", "city", "video",
    "watch", "latest", "big", "major", "new", "says", "said", "gets", "will", "after", "before", "amid",
    "over", "under", "near", "from", "with", "into", "more", "most", "also", "just", "here", "what",
    "first", "india", "zee", "news18", "patrika", "bhaskar", "dainik", "epaper", "tv", "channel",
    "सीएम", "पीएम", "सरकार", "मंत्री", "मुख्यमंत्री", "प्रदेश", "जिला", "जिले", "शहर", "गांव", "लोगों",
    "मामला", "मामले", "लेकर", "कहा", "बोले", "बोली", "बताया", "दिया", "दिए", "दी", "लिया", "किए",
    "बड़ा", "बड़ी", "बड़े", "नया", "नई", "नए", "देखें", "देखिए", "वीडियो", "खास", "रिपोर्ट", "समाचार",
    "रहा", "रही", "हुए", "होने", "जाएगा", "जाएगी", "क्यों", "कैसे", "क्या", "अब", "फिर", "तक", "बीच",
    "पास", "बात", "काम", "शुरू", "जारी", "सामने", "आया", "आई", "आए", "गई", "गया", "अपनी", "अपने",
}

_TOPIC_CANON_GROUPS: List[Tuple[str, List[str]]] = [
    ("T:PAPER_LEAK", ["paper leak", "paperleak", "पेपर लीक", "नकल माफिया", "ओएमआर", "omr"]),
    ("T:RPSC_EXAM", ["rpsc", "आरपीएससी", "ras ", "si bharti", "एसआई भर्ती", "सब इंस्पेक्टर"]),
    ("T:REET_TEACHER", ["reet", "रीट", "शिक्षक भर्ती", "तृतीय श्रेणी"]),
    ("T:RSSB_BHARTI", ["rssb", "rsmssb", "कर्मचारी चयन बोर्ड", "पटवारी", "सीईटी", "cet"]),
    ("T:ERCP_WATER", ["ercp", "ईआरसीपी", "pkc", "पार्वती कालीसिंध", "चंबल", "यमुना जल", "पेयजल"]),
    ("T:BUDGET_FIN", ["budget", "बजट", "वित्त", "टैक्स", "सब्सिडी", "मुआवजा"]),
    ("T:WEATHER", ["weather", "rain", "cold", "heatwave", "storm", "मौसम", "बारिश", "शीतलहर", "ठंड", "तापमान", "आंधी", "ओले", "मानसून"]),
    ("T:ACCIDENT", ["accident", "हादसा", "सड़क हादसा", "टक्कर", "पलटी", "आग लगी", "अग्निकांड", "fire"]),
    ("T:CRIME_MURDER", ["murder", "हत्या", "फायरिंग", "firing", "गैंगस्टर", "gangster", "लूट", "robbery", "दुष्कर्म", "rape", "एनकाउंटर", "encounter"]),
    ("T:ACB_CORRUPTION", ["acb", "एसीबी", "रिश्वत", "bribe", "ट्रैप", "घूस", "भ्रष्टाचार", "घोटाला", "scam"]),
    ("T:PROTEST", ["protest", "dharna", "strike", "धरना", "प्रदर्शन", "हड़ताल", "चक्का जाम", "आंदोलन", "घेराव"]),
    ("T:TRANSFER", ["transfer", "तबादला", "तबादले", "ias ", "ips ", "ras तबादला", "फेरबदल"]),
    ("T:ASSEMBLY", ["vidhan sabha", "assembly", "विधानसभा", "सत्र", "बिल", "विधेयक"]),
    ("T:LOCAL_POLLS", ["panchayat", "पंचायत", "निकाय चुनाव", "नगर निगम", "जिला प्रमुख", "सरपंच", "उपचुनाव", "bypoll"]),
    ("T:FARMER", ["farmer", "kisan", "urea", "fertilizer", "dap", "किसान", "खाद", "यूरिया", "फसल", "msp", "मंडी", "ओलावृष्टि"]),
    ("T:POWER_ENERGY", ["electricity", "discom", "power cut", "solar", "बिजली", "कटौती", "डिस्कॉम", "सोलर", "ऊर्जा"]),
    ("T:HEALTH", ["hospital", "sms hospital", "doctor", "अस्पताल", "डॉक्टर", "चिकित्सा", "स्वास्थ्य", "चिरंजीवी"]),
    ("T:METRO_ROAD", ["metro", "highway", "jda", "अतिक्रमण", "बुलडोजर", "bulldozer", "मेट्रो", "हाईवे", "जेडीए", "रिंग रोड"]),
    ("T:COURT", ["high court", "supreme court", "हाईकोर्ट", "सुप्रीम कोर्ट", "कोर्ट", "अदालत", "जमानत", "फैसला"]),
    ("T:TOURISM_FEST", ["tourism", "पर्यटन", "मेला", "महोत्सव", "उत्सव", "मंदिर", "खाटूश्याम", "पुष्कर", "रणथंभौर"]),
    ("T:CABINET", ["cabinet", "कैबिनेट", "मंत्रिमंडल", "बड़ा फैसला"]),
]
_TOPIC_CANON_RX = [(code, compile_terms(terms, full=False)) for code, terms in _TOPIC_CANON_GROUPS]

_RJ_MEDIA_OUTLETS = {"dainik bhaskar", "rajasthan patrika", "zee news rajasthan", "first india news", "zee rajasthan", "news18 rajasthan"}

_MONTH_NAME_MAP = {
    "jan": 1, "january": 1, "जनवरी": 1, "feb": 2, "february": 2, "फरवरी": 2,
    "mar": 3, "march": 3, "मार्च": 3, "apr": 4, "april": 4, "अप्रैल": 4,
    "may": 5, "मई": 5, "jun": 6, "june": 6, "जून": 6,
    "jul": 7, "july": 7, "जुलाई": 7, "aug": 8, "august": 8, "अगस्त": 8,
    "sep": 9, "sept": 9, "september": 9, "सितंबर": 9, "सितम्बर": 9,
    "oct": 10, "october": 10, "अक्टूबर": 10, "अक्तूबर": 10,
    "nov": 11, "november": 11, "नवंबर": 11, "नवम्बर": 11,
    "dec": 12, "december": 12, "दिसंबर": 12, "दिसम्बर": 12,
}
_URL_YMD_RX = re.compile(r"(?:/|[-_])(202[0-9])[-_/](\d{1,2})(?:[-_/](\d{1,2}))?(?:/|[-_.]|$)")
_TEXT_MY_RX = re.compile(
    r"\b(" + "|".join(re.escape(k) for k in _MONTH_NAME_MAP.keys()) + r")\.?\s*,?\s*(202[0-9])\b",
    re.I,
)


def _has_stale_embedded_date(url: str, text: str, target_dt: datetime) -> bool:
    """Double-verifies URL & text for stale dates (e.g., 3-4 month old re-indexed articles or old YouTube videos)."""
    # 1. Check URL path dates like /2026/08/15/ or /2025/11/
    for m in _URL_YMD_RX.finditer(url or ""):
        y, mo = int(m.group(1)), int(m.group(2))
        d = int(m.group(3)) if m.group(3) else 15
        if not (1 <= mo <= 12 and 1 <= d <= 31):
            continue
        try:
            u_dt = datetime(y, mo, min(d, 28), tzinfo=IST)
            # If URL embeds a date more than 4 days older than active_date -> stale!
            if (target_dt - u_dt).days > 4:
                return True
        except Exception:
            continue

    # 2. Check explicit "Month Year" in headline/text (e.g., "August 2026" when today is Dec 2026)
    for m in _TEXT_MY_RX.finditer(text or ""):
        mo = _MONTH_NAME_MAP.get(m.group(1).lower(), 0)
        y = int(m.group(2))
        if mo:
            months_diff = (target_dt.year - y) * 12 + (target_dt.month - mo)
            if months_diff >= 2:
                return True
    return False


def _is_verified_current_item(it: Dict[str, Any], active_date: str, now_ts: float, is_archive: bool) -> bool:
    """Strict 3-layer freshness gate so 3-4 month old news NEVER appears in Top 10."""
    # Layer 1: Reject approximate/undated items (where RSS lacked a real publication date)
    if it.get("ts_approx"):
        return False
    ts_val = float(it.get("ts") or 0.0)
    if ts_val < 1_500_000_000:
        return False

    try:
        target_dt = datetime.strptime(active_date, "%Y-%m-%d").replace(tzinfo=IST)
    except ValueError:
        target_dt = datetime.now(IST).replace(hour=0, minute=0, second=0, microsecond=0)

    # Layer 2: Exact IST calendar date match (plus short early-morning window before 06:00 IST in live mode)
    item_date = str(it.get("date_ist") or "")
    if is_archive:
        if item_date != active_date:
            return False
    else:
        age_s = now_ts - ts_val
        if age_s < -300 or age_s > 24 * 3600:
            return False
        now_ist = datetime.now(IST)
        if item_date != active_date:
            # Only allow yesterday's late-night posts during early morning hours (00:00 - 06:59 IST) & within 12h
            if not (now_ist.hour < 7 and age_s <= 12 * 3600):
                return False

    # Layer 3: Double-check URL & headline text for stale embedded dates (3-4 month old re-indexed stories)
    if _has_stale_embedded_date(it.get("url", ""), it.get("text", ""), target_dt):
        return False

    return True


def _platform_bucket(source: str) -> str:
    s = (source or "").upper()
    if s == "NEWSPAPER":
        return "Paper"
    if s == "YOUTUBE":
        return "YouTube"
    if s == "X":
        return "X"
    return "Web News"


def _is_rj_news_item(it: Dict[str, Any]) -> bool:
    if (it.get("author") or "").lower().strip() in _RJ_MEDIA_OUTLETS:
        return True
    if it.get("district") and it["district"] != "Statewide":
        return True
    if it.get("leaders"):
        return True
    return _is_rajasthan_trend(it.get("text", "") + " " + it.get("author", ""))


_GENERIC_EVENT_TOPICS = {
    "T:WEATHER", "T:ACCIDENT", "T:CRIME_MURDER", "T:PROTEST",
    "T:COURT", "T:HEALTH", "T:TOURISM_FEST", "T:CABINET", "T:TRANSFER",
}
_SPECIFIC_EVENT_TOPICS = {
    "T:PAPER_LEAK", "T:RPSC_EXAM", "T:REET_TEACHER", "T:RSSB_BHARTI",
    "T:ERCP_WATER", "T:BUDGET_FIN", "T:ACB_CORRUPTION", "T:ASSEMBLY",
    "T:LOCAL_POLLS", "T:FARMER", "T:POWER_ENERGY", "T:METRO_ROAD",
}

# Words too generic on Rajasthan news desks to link two unrelated stories by themselves
_TOP10_GENERIC_WORDS = _TOP5_STOP | {
    "bhajanlal", "sharma", "gehlot", "ashok", "sachin", "pilot", "dotasra", "diya", "kumari",
    "vasundhara", "raje", "kirodi", "meena", "jully", "tikaram", "beniwal", "hanuman",
    "dilawar", "madan", "rathore", "shekhawat", "bairwa", "prem", "chand", "roat", "rajkumar",
    "modi", "rahul", "gandhi", "congress", "bjp", "rajcmo", "cmo", "police", "court", "govt",
    "government", "sarkar", "vidhan", "sabha", "mla", "mp", "neta", "leader", "party", "worker",
    "jaipur", "jodhpur", "udaipur", "kota", "ajmer", "bikaner", "bharatpur", "sikar", "alwar",
    "barmer", "nagaur", "jhunjhunu", "bhilwara", "pali", "dausa", "churu", "tonk", "karauli",
    "dholpur", "jhalawar", "banswara", "jaisalmer", "chittorgarh", "ganganagar", "hanumangarh",
    "sawai", "madhopur", "meeting", "rally", "visit", "speech", "order", "action", "report",
    "case", "probe", "arrest", "arrested", "accused", "death", "dead", "killed", "injured",
    "viral", "photo", "photos", "exclusive", "special", "today", "update", "updates", "alert",
    "भजनलाल", "शर्मा", "गहलोत", "अशोक", "सचिन", "पायलट", "डोटासरा", "दिया", "दीया", "कुमारी",
    "वसुंधरा", "राजे", "किरोड़ी", "किरोड़ीलाल", "मीणा", "जूली", "टीकाराम", "बेनीवाल", "हनुमान",
    "दिलावर", "मदन", "राठौड़", "शेखावत", "बैरवा", "प्रेमचंद", "रोत", "राजकुमार", "मोदी", "राहुल",
    "कांग्रेस", "भाजपा", "बीजेपी", "पुलिस", "सरकार", "प्रशासन", "विभाग", "अधिकारी", "बैठक",
    "दौरा", "बयान", "आदेश", "कार्रवाई", "जांच", "गिरफ्तार", "गिरफ्तारी", "आरोपी", "मौत", "घायल",
    "जयपुर", "जोधपुर", "उदयपुर", "कोटा", "अजमेर", "बीकानेर", "भरतपुर", "सीकर", "अलवर", "बाड़मेर",
    "नागौर", "झुंझुनू", "झुंझुनूं", "भीलवाड़ा", "पाली", "दौसा", "चूरू", "टोंक", "करौली", "धौलपुर",
    "झालावाड़", "बांसवाड़ा", "जैसलमेर", "चित्तौड़गढ़", "गंगानगर", "हनुमानगढ़", "सवाई", "माधोपुर",
    "राजस्थान", "नेता", "विधायक", "सांसद", "पार्टी", "रैली", "भाषण", "फैसला", "वायरल", "तस्वीर",
}

# Cross-lingual Hindi <-> English specific story keywords so Hindi Paper + English Web + X match accurately!
_BILINGUAL_STORY_MAP: List[Tuple[str, List[str]]] = [
    ("W:SOG", ["sog", "एसओजी"]),
    ("W:ATS", ["ats", "एटीएस"]),
    ("W:ACB", ["acb", "एसीबी", "anti corruption"]),
    ("W:ED", ["enforcement directorate", "प्रवर्तन निदेशालय"]),
    ("W:CBI", ["cbi", "सीबीआई"]),
    ("W:JDA", ["jda", "जेडीए"]),
    ("W:SMS_HOSP", ["sms hospital", "एसएमएस अस्पताल", "सवाई मानसिंह अस्पताल"]),
    ("W:RPSC", ["rpsc", "आरपीएससी"]),
    ("W:RSSB", ["rssb", "rsmssb", "कर्मचारी चयन बोर्ड"]),
    ("W:REET", ["reet", "रीट"]),
    ("W:RAS", ["ras exam", "ras mains", "ras pre", "आरएएस"]),
    ("W:SI_BHARTI", ["si bharti", "sub inspector", "एसआई भर्ती", "सब इंस्पेक्टर"]),
    ("W:PATWARI", ["patwari", "पटवारी"]),
    ("W:CET", ["cet exam", "सीईटी"]),
    ("W:ERCP", ["ercp", "ईआरसीपी", "pkc-ercp", "पार्वती कालीसिंध"]),
    ("W:YAMUNA", ["yamuna", "यमुना"]),
    ("W:METRO", ["metro", "मेट्रो"]),
    ("W:RINGROAD", ["ring road", "रिंग रोड"]),
    ("W:HIGHWAY", ["highway", "expressway", "हाईवे", "एक्सप्रेसवे", "nh-"]),
    ("W:BULLDOZER", ["bulldozer", "encroachment", "बुलडोजर", "अतिक्रमण"]),
    ("W:PAPERLEAK", ["paper leak", "paperleak", "पेपर लीक", "ओएमआर", "omr"]),
    ("W:UREA", ["urea", "fertilizer", "खाद", "यूरिया", "डीएपी", "dap"]),
    ("W:MSP", ["msp", "mandi", "एमएसपी", "मंडी", "न्यूनतम समर्थन मूल्य"]),
    ("W:SOLAR", ["solar", "सोलर", "सौर ऊर्जा"]),
    ("W:DISCOM", ["discom", "power cut", "बिजली कटौती", "डिस्कॉम"]),
    ("W:KHATUSHAM", ["khatushyam", "khatu shyam", "खाटूश्याम", "खाटू श्याम"]),
    ("W:PUSHKAR", ["pushkar", "पुष्कर"]),
    ("W:RANTHAMBORE", ["ranthambore", "रणथंभौर", "tiger", "बाघ"]),
    ("W:CHIRANJEEVI", ["chiranjeevi", "maa yojana", "चिरंजीवी", "मां योजना"]),
    ("W:PANCHAYAT", ["panchayat", "sarpanch", "zila pramukh", "पंचायत", "सरपंच", "जिला प्रमुख"]),
    ("W:NIGAM", ["nagar nigam", "municipal", "नगर निगम", "निकाय"]),
    ("W:BUDGET", ["budget", "बजट"]),
    ("W:COLDWAVE", ["cold wave", "heatwave", "sheetlahar", "शीतलहर", "लू", "पारा", "कोहरा", "fog"]),
    ("W:RAIN_HAIL", ["rainfall", "hailstorm", "ओलावृष्टि", "ओले", "भारी बारिश", "मानसून", "monsoon"]),
    ("W:FIRE", ["fire broke", "massive fire", "भीषण आग", "आग लगी", "अग्निकांड", "ब्लास्ट", "blast", "धमाका"]),
    ("W:BUS_TRUCK", ["bus", "truck", "tanker", "dumper", "train", "बस", "ट्रक", "टैंकर", "डंपर", "ट्रेन"]),
    ("W:ENCOUNTER", ["encounter", "फायरिंग", "firing", "एनकाउंटर", "मुठभेड़", "गैंगस्टर", "gangster"]),
    ("W:BRIBE", ["bribe", "trap", "रिश्वत", "घूस", "ट्रैप"]),
    ("W:STRIKE", ["strike", "chakka jam", "हड़ताल", "चक्का जाम", "धरना", "प्रदर्शन", "आंदोलन"]),
    ("W:TRANSFER", ["ias", "ips", "ras", "तबादला सूची", "तबादले", "transfer list"]),
    ("W:HIGHCOURT", ["high court", "supreme court", "हाईकोर्ट", "सुप्रीम कोर्ट"]),
    ("W:CABINET", ["cabinet", "कैबिनेट", "मंत्रिमंडल"]),
]
_BILINGUAL_STORY_RX = [(code, compile_terms(terms, full=False)) for code, terms in _BILINGUAL_STORY_MAP]


def _story_signature(it: Dict[str, Any]) -> Dict[str, Any]:
    """Extracts cleanly separated (entities, topics, specific_words) with ZERO leader/district double-counting."""
    text = it.get("text", "")
    low = text.lower()
    entities: Set[str] = set()
    topics: Set[str] = set()
    specific: Set[str] = set()

    for lid in (it.get("leaders") or []):
        if lid != "cmo":
            entities.add("L:" + lid)
    dist = it.get("district", "Statewide")
    if dist and dist != "Statewide":
        entities.add("D:" + dist.lower())

    for code, rx in _TOPIC_CANON_RX:
        if rx.search(low):
            topics.add(code)

    for wcode, rx in _BILINGUAL_STORY_RX:
        if rx.search(low):
            specific.add(wcode)

    cleaned = re.sub(r"https?://\S+|[@#]\w+", " ", low)
    for w in re.findall(r"[a-z]{3,}|[\u0900-\u097F]{2,}", cleaned):
        if w in _TOP10_GENERIC_WORDS or len(w) > 26:
            continue
        # Normalize simple Hindi/English plurals & suffixes lightly
        if not DEVANAGARI.search(w) and len(w) >= 5 and w.endswith("s") and not w.endswith("ss"):
            w = w[:-1]
        specific.add(w)

    # Also capture distinctive 2+ digit numbers (e.g., NH-48, 2000 posts, ₹500 crore) excluding years 2024-2027
    for num in re.findall(r"\b\d{2,6}\b", cleaned):
        if num not in ("2024", "2025", "2026", "2027", "10", "12", "18", "24"):
            specific.add("N:" + num)

    return {"entities": entities, "topics": topics, "specific": specific}


def _same_story_score(seed_sig: Dict[str, Any], cand_sig: Dict[str, Any]) -> float:
    """
    Returns > 0 ONLY when candidate is genuinely about the SAME news event as seed.
    Prevents unrelated stories about the same leader or district from ever mixing!
    """
    s_spec, c_spec = seed_sig["specific"], cand_sig["specific"]
    s_top, c_top = seed_sig["topics"], cand_sig["topics"]
    s_ent, c_ent = seed_sig["entities"], cand_sig["entities"]

    shared_spec = s_spec & c_spec
    shared_top = s_top & c_top
    shared_ent = s_ent & c_ent
    non_jaipur_ent = {e for e in shared_ent if e != "D:jaipur"}

    n_spec = len(shared_spec)
    min_spec = max(1, min(len(s_spec), len(c_spec)))
    spec_overlap = n_spec / min_spec
    spec_jaccard = n_spec / max(1, len(s_spec | c_spec))

    # Case 1: Strong specific-word overlap (at least 3 shared specific words, OR 2+ with good overlap ratio)
    if n_spec >= 3 and spec_overlap >= 0.25:
        return 10.0 + n_spec * 3.0 + len(shared_top) * 2.0 + len(shared_ent) * 1.5 + spec_jaccard * 5.0
    if n_spec >= 2 and (spec_jaccard >= 0.16 or spec_overlap >= 0.34 or len(shared_top) >= 1 or len(non_jaipur_ent) >= 1):
        return 7.0 + n_spec * 2.5 + len(shared_top) * 2.0 + len(shared_ent) * 1.5 + spec_jaccard * 4.0

    # Case 2: Very specific canonical Rajasthan event topic (e.g., PAPER_LEAK, ERCP, RPSC, REET, ACB) + at least 1 shared specific word OR non-Jaipur entity
    shared_specific_topics = shared_top & _SPECIFIC_EVENT_TOPICS
    if shared_specific_topics and (n_spec >= 1 or (len(shared_specific_topics) >= 2 and len(shared_ent) >= 1)):
        return 6.0 + len(shared_specific_topics) * 2.5 + n_spec * 2.5 + len(non_jaipur_ent) * 1.5

    # Case 3: Cross-lingual strong keyword (W:...) + 2 shared entities (e.g. same leader + same non-Jaipur district)
    shared_bilingual = [t for t in shared_spec if t.startswith("W:")]
    if shared_bilingual and len(non_jaipur_ent) >= 2:
        return 6.0 + len(shared_bilingual) * 2.5 + len(non_jaipur_ent) * 1.5

    # Case 4: Generic topic (CRIME, ACCIDENT, WEATHER, PROTEST, COURT, HEALTH) -> MUST also share at least 1 specific word AND 1 entity (never match two random crimes/accidents!)
    if shared_top and n_spec >= 1 and len(non_jaipur_ent) >= 1:
        return 5.0 + n_spec * 2.5 + len(non_jaipur_ent) * 1.5

    return 0.0


def _story_search_term(cluster: Dict[str, Any], headline: str) -> str:
    raw_tags = re.findall(r"#[\w\u0900-\u097F]{3,30}", headline)
    if raw_tags:
        return raw_tags[0]
    words = [w for w in re.findall(r"[A-Za-z]{3,}|[\u0900-\u097F]{2,}", headline) if w.lower() not in _TOP5_STOP]
    if len(words) >= 2:
        return f"{words[0]} {words[1]}"
    return words[0] if words else headline[:30]


TOP_NEWS_HISTORY: Dict[str, Dict[str, Dict[str, Any]]] = {}


def compute_top10_rajasthan_news(items: List[Dict[str, Any]], active_date: str = "", is_archive: bool = False) -> Dict[str, Any]:
    """
    Identifies Rajasthan's Top 10 Double-Verified Current-Date Stories using strict
    anchor-centric clustering so Paper, Web News, YouTube & X inside every card
    are strictly verified to be about the EXACT same news event.
    """
    now_ts = time.time()
    if not active_date:
        active_date = datetime.now(IST).strftime("%Y-%m-%d")

    verified_rj = [
        it for it in items
        if _is_rj_news_item(it) and _is_verified_current_item(it, active_date, now_ts, is_archive)
    ]

    # Seed clusters with Paper -> Web News -> YouTube -> X so mainstream headlines anchor every story
    plat_order = {"Paper": 0, "Web News": 1, "YouTube": 2, "X": 3}
    ordered = sorted(verified_rj, key=lambda x: (plat_order.get(_platform_bucket(x.get("source", "")), 4), -float(x.get("ts", 0))))

    sig_cache: Dict[str, Dict[str, Any]] = {}
    for it in ordered:
        sig_cache[it["id"]] = _story_signature(it)

    clusters: List[Dict[str, Any]] = []
    for it in ordered:
        sig = sig_cache[it["id"]]
        if not sig["specific"] and not sig["topics"]:
            continue

        best_c = None
        best_score = 0.0
        for cl in clusters:
            # Strict anchor-centric comparison against the cluster's FIXED seed signature (zero drift!)
            sc = _same_story_score(cl["seed_sig"], sig)
            if sc > best_score:
                best_score = sc
                best_c = cl

        plat = _platform_bucket(it.get("source", ""))
        if best_c is None:
            clusters.append({
                "seed": it,
                "seed_sig": sig,
                "items": [(it, 99.0)],
                "platforms": {plat: [(it, 99.0)]},
                "latest_ts": float(it.get("ts", 0)),
            })
        else:
            best_c["items"].append((it, best_score))
            best_c["platforms"].setdefault(plat, []).append((it, best_score))
            best_c["latest_ts"] = max(best_c["latest_ts"], float(it.get("ts", 0)))

    ALL_4 = ["Paper", "Web News", "YouTube", "X"]

    def _build_story(cl: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        # Pick lead headline item: prefer Paper > Web News > YouTube > X (cluster seed already follows this order)
        rep_item = cl["seed"]
        rep_sig = cl["seed_sig"]
        headline = rep_item.get("text", "")[:175]

        # Re-verify every item in the cluster directly against the chosen headline item!
        verified_items: List[Dict[str, Any]] = []
        verified_plats: Dict[str, List[Tuple[Dict[str, Any], float]]] = {}
        for it, _ in cl["items"]:
            if it["id"] == rep_item["id"]:
                sim = 100.0
            else:
                sim = _same_story_score(rep_sig, sig_cache[it["id"]])
                if sim <= 0.0:
                    continue
            verified_items.append(it)
            p = _platform_bucket(it.get("source", ""))
            verified_plats.setdefault(p, []).append((it, sim))

        if not verified_items:
            return None

        plats_present = [p for p in ALL_4 if p in verified_plats]
        plats_missing = [p for p in ALL_4 if p not in verified_plats]
        p_cnt = len(plats_present)
        media_cnt = sum(1 for p in ("Paper", "Web News", "YouTube") if p in verified_plats)
        outlets = {x.get("author", "") for x in verified_items if x.get("author")}

        pos = sum(1 for x in verified_items if x.get("sentiment") == "positive")
        neg = sum(1 for x in verified_items if x.get("sentiment") == "negative")
        neu = sum(1 for x in verified_items if x.get("sentiment") == "neutral")
        dom_sent = "negative" if neg > max(pos, neu) else ("positive" if pos > max(neg, neu) else "neutral")

        # For each platform, pick the evidence item with the HIGHEST similarity to the headline first!
        evidence = []
        for p in plats_present:
            top_p, _sim = sorted(
                verified_plats[p],
                key=lambda pair: (round(pair[1], 1), pair[0].get("likes", 0) + pair[0].get("retweets", 0), pair[0].get("ts", 0)),
                reverse=True,
            )[0]
            evidence.append({
                "platform": p,
                "author": top_p.get("author", p),
                "text": top_p.get("text", "")[:145],
                "url": top_p.get("url", ""),
                "date_ist": top_p.get("date_ist", active_date),
                "time_str": top_p.get("time_str", ""),
                "sentiment": top_p.get("sentiment", "neutral"),
            })

        dist_counts: Dict[str, int] = {}
        dept_counts: Dict[str, int] = {}
        for x in verified_items:
            if x.get("district") and x["district"] != "Statewide":
                dist_counts[x["district"]] = dist_counts.get(x["district"], 0) + 1
            if x.get("department") and x["department"] != "General / Admin":
                dept_counts[x["department"]] = dept_counts.get(x["department"], 0) + 1
        top_dist = max(dist_counts, key=dist_counts.get) if dist_counts else "Rajasthan"
        top_dept = max(dept_counts, key=dept_counts.get) if dept_counts else "State News"

        latest_ts = max(float(x.get("ts", 0)) for x in verified_items)
        age_h = max(0.0, (now_ts - latest_ts) / 3600.0)
        recency_bonus = max(0.0, 24.0 - age_h)
        score = (p_cnt * 135.0) + (media_cnt * 45.0) + (len(outlets) * 14.0) + min(len(verified_items), 25) * 2.0 + recency_bonus

        tier = (
            "ALL 4 PLATFORMS 🔥" if p_cnt == 4 else
            ("3/4 VERIFIED ✓" if p_cnt == 3 else
             ("2/4 CROSS-MEDIA" if p_cnt == 2 else "MULTI-OUTLET MEDIA"))
        )
        return {
            "score": round(score, 1),
            "tier": tier,
            "verified_date": active_date,
            "platform_count": p_cnt,
            "media_count": media_cnt,
            "platforms": plats_present,
            "missing_platforms": plats_missing,
            "headline": headline,
            "search_query": _story_search_term(cl, headline),
            "total_mentions": len(verified_items),
            "outlet_count": len(outlets),
            "outlets": sorted(outlets)[:6],
            "district": top_dist,
            "department": top_dept,
            "positive": pos, "negative": neg, "neutral": neu, "sentiment": dom_sent,
            "latest_ts": latest_ts,
            "time_str": datetime.fromtimestamp(latest_ts, tz=IST).strftime("%I:%M %p"),
            "evidence": evidence,
        }

    built = [st for st in (_build_story(c) for c in clusters) if st is not None]
    # Tier 1: Same story verified across 3 or 4 platforms (Paper / Web News / YouTube / X)
    tier_high = sorted([s for s in built if s["platform_count"] >= 3], key=lambda x: x["score"], reverse=True)
    # Tier 2: Same story verified across 2 platforms including at least 1 mainstream media (Paper/Web/YT)
    tier_med = sorted([s for s in built if s["platform_count"] == 2 and s["media_count"] >= 1 and s["total_mentions"] >= 2], key=lambda x: x["score"], reverse=True)
    # Tier 3: Same story covered by 2+ distinct news outlets on the same date
    tier_media = sorted([s for s in built if s["platform_count"] == 1 and s["media_count"] >= 1 and s["outlet_count"] >= 2], key=lambda x: x["score"], reverse=True)
    # Tier 4 fallback: top fresh mainstream Paper/Web headlines if fewer than 10 cross-matched stories exist today
    ranked_all = tier_high + tier_med + tier_media
    used_hl = {s["headline"] for s in ranked_all}
    singles = sorted(
        [s for s in built if s["media_count"] >= 1 and s["headline"] not in used_hl],
        key=lambda x: (x["platform_count"], x["latest_ts"]), reverse=True,
    )
    for s in singles:
        s["tier"] = "LATEST MEDIA"
        ranked_all.append(s)
        used_hl.add(s["headline"])
    # Also include high-signal X/social stories after media so earlier_stories is always rich!
    social_singles = sorted(
        [s for s in built if s["headline"] not in used_hl],
        key=lambda x: (x["total_mentions"], x["latest_ts"]), reverse=True,
    )
    for s in social_singles[:25]:
        s["tier"] = "SOCIAL BUZZ"
        ranked_all.append(s)
        used_hl.add(s["headline"])

    chosen = ranked_all[:10]
    for i, st in enumerate(chosen, start=1):
        st["rank"] = i

    # Persist every story that enters Top 10 today so older stories move below when pushed out instead of vanishing!
    hist_bucket = TOP_NEWS_HISTORY.setdefault(active_date, {})
    chosen_keys: Set[str] = set()
    for st in chosen:
        skey = compact_text(st.get("headline", ""))[:42] or hid(st.get("headline", ""))
        chosen_keys.add(skey)
        snap = dict(st)
        snap["was_top10"] = True
        hist_bucket[skey] = snap
    if len(hist_bucket) > 100:
        for old_k in sorted(hist_bucket, key=lambda k: hist_bucket[k].get("latest_ts", 0))[:len(hist_bucket) - 100]:
            hist_bucket.pop(old_k, None)
    if len(TOP_NEWS_HISTORY) > 5:
        for old_d in sorted(TOP_NEWS_HISTORY.keys())[:len(TOP_NEWS_HISTORY) - 5]:
            TOP_NEWS_HISTORY.pop(old_d, None)

    earlier_map: Dict[str, Dict[str, Any]] = {}
    for st in ranked_all[10:60]:
        skey = compact_text(st.get("headline", ""))[:42] or hid(st.get("headline", ""))
        if skey in chosen_keys or skey in earlier_map:
            continue
        row_e = dict(st)
        row_e["was_top10"] = skey in hist_bucket
        earlier_map[skey] = row_e
    for skey, prev_st in hist_bucket.items():
        if skey not in chosen_keys and skey not in earlier_map:
            row_p = dict(prev_st)
            row_p["was_top10"] = True
            earlier_map[skey] = row_p

    # Also append verified 24h-48h Rajasthan media headlines below Top 10 if live pool has extra stories!
    if not is_archive and len(earlier_map) < 25:
        for it in sorted(items, key=lambda x: float(x.get("ts", 0)), reverse=True):
            if it.get("ts_approx") or it.get("source") == "X":
                continue
            if not _is_rj_news_item(it):
                continue
            ts_v = float(it.get("ts") or 0.0)
            if (now_ts - ts_v) > 48 * 3600 or ts_v < 1_500_000_000:
                continue
            hl = (it.get("text") or "")[:175]
            skey = compact_text(hl)[:42] or hid(hl)
            if not hl or skey in chosen_keys or skey in earlier_map:
                continue
            plat_b = _platform_bucket(it.get("source", ""))
            earlier_map[skey] = {
                "score": 40.0,
                "tier": "EARLIER RAJASTHAN",
                "verified_date": it.get("date_ist") or active_date,
                "platform_count": 1,
                "media_count": 1,
                "platforms": [plat_b],
                "missing_platforms": [p for p in ALL_4 if p != plat_b],
                "headline": hl,
                "search_query": _story_search_term({}, hl),
                "total_mentions": 1,
                "outlet_count": 1,
                "outlets": [it.get("author") or plat_b],
                "district": it.get("district") or "Rajasthan",
                "department": it.get("department") or "State News",
                "positive": 1 if it.get("sentiment") == "positive" else 0,
                "negative": 1 if it.get("sentiment") == "negative" else 0,
                "neutral": 1 if it.get("sentiment") == "neutral" else 0,
                "sentiment": it.get("sentiment") or "neutral",
                "latest_ts": ts_v,
                "time_str": it.get("time_str") or "",
                "was_top10": False,
                "evidence": [{
                    "platform": plat_b,
                    "author": it.get("author") or plat_b,
                    "text": hl[:145],
                    "url": it.get("url") or "",
                    "date_ist": it.get("date_ist") or active_date,
                    "time_str": it.get("time_str") or "",
                    "sentiment": it.get("sentiment") or "neutral",
                }],
            }
            if len(earlier_map) >= 40:
                break

    earlier_list = sorted(
        earlier_map.values(),
        key=lambda x: (1 if x.get("was_top10") else 0, float(x.get("latest_ts", 0))),
        reverse=True,
    )[:40]
    for idx_e, st_e in enumerate(earlier_list, start=11):
        st_e["rank"] = idx_e

    return {
        "updated_at": datetime.now(IST).strftime("%d %b %Y, %I:%M:%S %p IST"),
        "active_date": active_date,
        "is_archive": is_archive,
        "scanned_items": len(verified_rj),
        "strict_multi_count": len(tier_high),
        "stories": chosen,
        "earlier_stories": earlier_list,
    }


@app.get("/api/top-news")
async def api_top_news(
    date: str = Query(default=""),
    division: str = Query(default=""),
    force: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    dw = validate_date(date, today_str)
    is_archive = dw is not None and dw[0] != today_str
    active_date = dw[0] if is_archive else today_str

    if is_archive:
        await ensure_day_loaded(active_date)
        b = _day_bucket(active_date)
        pool = list(b["tweets"].values()) + list(b["media"].values()) + [m for m in MANUAL_STORE.values() if m.get("date_ist") == active_date]
        # If Upstash expired for this archive date, pull full date items from Google Sheet!
        if GSHEET_WEBHOOK_URL and len(pool) < 20:
            gs_rows = await gsheet_query_cached(date=active_date, limit=400)
            seen_p = {x["id"] for x in pool}
            for it in gs_rows:
                if it["id"] not in seen_p:
                    seen_p.add(it["id"])
                    pool.append(it)
    else:
        if force:
            n_hi, n_en, papers, yt = await asyncio.gather(
                get_news(DEFAULT_KEYWORDS, "hi", None, True),
                get_news(DEFAULT_KEYWORDS, "en", None, True),
                get_papers(True), get_youtube(True),
                return_exceptions=True,
            )
            fresh = [it for res in (n_hi, n_en, papers, yt) if isinstance(res, list) for it in res]
            if fresh:
                ingest_items(fresh)
        now_ts = time.time()
        # Pull 48h verified pool so Top 10 stays strictly today-first while 'Earlier & More' below Top 10 ALWAYS has 25-40+ scrollable stories!
        pool = all_recent_tweets(now_ts, hours_back=48) + all_recent_media(now_ts, hours_back=48)

    div_key = resolve_division_name(division)
    if div_key:
        pool = [it for it in pool if item_matches_division(it, div_key)]
    res = compute_top10_rajasthan_news(pool, active_date=active_date, is_archive=is_archive)
    res["division"] = div_key
    return res


# ============================================================================
# ALL-DAY RAJASTHAN HOT TOPICS & MOST DISCUSSED KEYWORDS ENGINE (/api/hot-topics)
# ============================================================================
_HOT_TOPIC_LABELS: Dict[str, str] = {
    "T:PAPER_LEAK": "Paper Leak & Exam Integrity",
    "T:RPSC_EXAM": "RPSC / RAS / SI Recruitment",
    "T:REET_TEACHER": "REET & Teacher Recruitment",
    "T:RSSB_BHARTI": "RSSB / CET / Patwari Exams",
    "T:ERCP_WATER": "ERCP & Drinking Water Supply",
    "T:BUDGET_FIN": "Rajasthan Budget & Welfare Schemes",
    "T:WEATHER": "Rajasthan Weather, Cold Wave & Rain",
    "T:ACCIDENT": "Road Accidents & Fire Incidents",
    "T:CRIME_MURDER": "Law & Order / Major Crime",
    "T:ACB_CORRUPTION": "ACB Traps & Anti-Corruption Action",
    "T:PROTEST": "Public Protests, Dharna & Strikes",
    "T:TRANSFER": "IAS / IPS / RAS Transfers",
    "T:ASSEMBLY": "Rajasthan Vidhan Sabha Session",
    "T:LOCAL_POLLS": "Panchayat & Municipal Polls",
    "T:FARMER": "Farmers, Urea/DAP & MSP Mandi",
    "T:POWER_ENERGY": "Electricity, Discom & Solar Energy",
    "T:HEALTH": "Hospitals & Medical Services",
    "T:METRO_ROAD": "Jaipur Metro, JDA & Highways",
    "T:COURT": "High Court & Legal Verdicts",
    "T:TOURISM_FEST": "Rajasthan Tourism, Temples & Fairs",
    "T:CABINET": "CM Cabinet Decisions",
}



# ============================================================================
# DEEP REGIONAL MULTI-NEWS / X SAME-STORY CLUSTERING & LIVE SPIKE ENGINE
# ============================================================================
_CITY_WORD_STOP: Set[str] = {
    "rajasthan", "राजस्थान", "india", "भारत", "district", "division", "city", "town", "village", "tehsil",
    "jila", "zila", "जिला", "जिले", "संभाग", "शहर", "ग्रामीण", "कस्बे", "क्षेत्र", "प्रदेश", "न्यूज", "न्यूज़",
    "news", "live", "breaking", "update", "today", "video", "watch", "latest", "hindi", "rajasthannews",
    "खबर", "खबरें", "समाचार", "लाइव", "ताजा", "अपडेट", "ब्रेकिंग", "रिपोर्ट", "वीडियो", "देखें", "समारोह",
}
for _dv_n, _d_lst in RAJASTHAN_DIVISIONS.items():
    _CITY_WORD_STOP.add(_dv_n.lower())
    for _dn in _d_lst:
        _CITY_WORD_STOP.add(_dn.lower())
        for _p_part in re.split(r"[\s\-]+", _dn.lower()):
            if len(_p_part) >= 3:
                _CITY_WORD_STOP.add(_p_part)
for _dn, _al_lst in DISTRICTS.items():
    _CITY_WORD_STOP.add(_dn.lower())
    for _al in _al_lst:
        _CITY_WORD_STOP.add(_al.lower())
for _dv_n, _h_lst in DIVISION_REGION_HINTS.items():
    for _hl in _h_lst:
        _CITY_WORD_STOP.add(_hl.lower())

_CITY_HASHTAG_STOP: Set[str] = {
    "#rajasthan", "#राजस्थान", "#india", "#news", "#breaking", "#rajasthannews", "#hindinews",
    "#jaipurnews", "#jodhpurnews", "#udaipurnews", "#kotanews", "#ajmernews", "#bikanernews", "#bharatpurnews",
}
for _cw in list(_CITY_WORD_STOP):
    if " " not in _cw and len(_cw) >= 3:
        _CITY_HASHTAG_STOP.add("#" + _cw)

_INCIDENT_CRISIS_RX = re.compile(
    r"(?:protest|dharna|firing|murder|lathicharge|paper\s*leak|scam|bribe|acb\s*trap|accident|road\s*accident|"
    r"fire|clash|violence|blackout|power\s*cut|water\s*crisis|curfew|encroachment|strike|rape|robbery|arrest|"
    r"blast|collapse|flood|death|killed|injured|gangster|encounter|boycott|jam|shortage|raid|seized|"
    r"धरना|प्रदर्शन|फायरिंग|हत्या|लाठीचार्ज|पेपर\s*लीक|घोटाला|रिश्वत|एसीबी|ट्रैप|हादसा|आग|अग्निकांड|बवाल|"
    r"हंगामा|झड़प|कटौती|किल्लत|संकट|चक्का\s*जाम|अतिक्रमण|गिरफ्तार|विरोध|मौत|घायल|दुष्कर्म|लूट|गैंगस्टर|छापा|सीज|हड़ताल)",
    re.I,
)
_SPORTS_ENT_RX = re.compile(
    r"(?:cricket|ipl|legend\s*league|trophy|jersey|match|bollywood|film|movie|actor|actress|concert|horoscope|rashifal|"
    r"क्रिकेट|लीजेंड\s*लीग|ट्रॉफी|जर्सी|मैच|बॉलीवुड|फिल्म|राशिफल|शुभकामनाएं|जन्मदिन)",
    re.I,
)
_PROMO_SPAM_RX = re.compile(
    r"(?:anand\s*tv|selfrealization|tantrasadhana|knowyourself|baliprathamukti|trueindia|pravachan|satsang\s*live|"
    r"astrology|numerology|vashikaran|tantrik|lottery|betting|dream11|telegram\.me|t\.me/|बलि\s*प्रथा\s*से\s*समस्याएं)",
    re.I,
)
_LEAD_CITY_STRIP_RX = re.compile(
    r"^(?:breaking\s*news|breaking|big\s*news|watch|video|live|exclusive|ब्रेकिंग\s*न्यूज|ब्रेकिंग|बड़ी\s*खबर|ताजा\s*खबर|"
    r"jaipur|jodhpur|udaipur|kota|ajmer|bikaner|bharatpur|sikar|alwar|barmer|nagaur|dausa|jhunjhunu|bhilwara|"
    r"pali|churu|tonk|bundi|baran|jhalawar|dholpur|karauli|deeg|jalore|sirohi|balotra|phalodi|beawar|chittorgarh|"
    r"banswara|dungarpur|rajsamand|pratapgarh|salumbar|ganganagar|hanumangarh|jaisalmer|kotputli|behror|khairthal|rajasthan|"
    r"जयपुर|जोधपुर|उदयपुर|कोटा|अजमेर|बीकानेर|भरतपुर|सीकर|अलवर|बाड़मेर|नागौर|दौसा|झुंझुनू|झुंझुनूं|भीलवाड़ा|पाली|चूरू|"
    r"टोंक|बूंदी|बारां|झालावाड़|धौलपुर|करौली|डीग|जालोर|सिरोही|बालोतरा|फलोदी|ब्यावर|चित्तौड़गढ़|बांसवाड़ा|डूंगरपुर|राजसमंद|"
    r"प्रतापगढ़|सलूंबर|गंगानगर|हनुमानगढ़|जैसलमेर|कोटपूतली|बहरोड़|खैरथल|राजस्थान)\s*(?:न्यूज|news|में|से|का|की|के|जिला|जिले)?\s*[:\-–—|,!]\s*",
    re.I,
)


def _strip_raw_urls(raw_text: str) -> str:
    s = re.sub(r"https?://\S+", " ", raw_text or "")
    return re.sub(r"\s+", " ", s).strip()


def _clean_story_headline(raw_text: str, canon_label: str = "", shared_words: Optional[List[str]] = None) -> str:
    """Produces a complete, readable news headline (NEVER truncated with '...' and NEVER a pure city name!)."""
    s = re.sub(r"https?://\S+", " ", raw_text or "")
    s = re.sub(r"\s+", " ", s).strip()
    for _ in range(3):
        ns = _LEAD_CITY_STRIP_RX.sub("", s).strip()
        if ns == s:
            break
        s = ns
    # Strip trailing hashtag dump blocks (4+ consecutive hashtags at the very end) to keep full news crisp
    s = re.sub(r"(?:\s+#[\w\u0900-\u097F]+){3,}\s*$", "", s).strip()
    s = s.strip(' -–—:|,."\'')
    if len(s) > 320:
        s = s[:320].rsplit(" ", 1)[0].strip()
    low_clean = re.sub(r"[^a-zA-Z\u0900-\u097F\s]", " ", s.lower()).strip()
    non_city_toks = [w for w in low_clean.split() if len(w) >= 2 and w not in _CITY_WORD_STOP]
    if len(non_city_toks) >= 2 and len(s) >= 12:
        return s
    if canon_label:
        return canon_label
    if shared_words:
        good = [w for w in shared_words if w.lower() not in _CITY_WORD_STOP and not w.startswith(("W:", "N:", "T:"))]
        if good:
            return " · ".join(w.title() if not DEVANAGARI.search(w) else w for w in good[:3])
    return s or (canon_label or "Regional Development")


def _cluster_search_query(cl_sig: Dict[str, Any], headline: str, canon_label: str = "") -> str:
    """Picks the best non-city search keyword so clicking a story loads exact matching X + News posts."""
    for code in cl_sig.get("topics") or []:
        lbl = _HOT_TOPIC_LABELS.get(code, "")
        if lbl:
            q0 = lbl.split("/")[0].split("&")[0].strip()
            if q0.lower() not in _CITY_WORD_STOP:
                return q0
    spec_words = [
        w for w in (cl_sig.get("specific") or [])
        if not w.startswith(("W:", "N:")) and len(w) >= 3 and w.lower() not in _CITY_WORD_STOP and w.lower() not in _TOP5_STOP
    ]
    if spec_words:
        spec_words.sort(key=len, reverse=True)
        return " ".join(spec_words[:2])
    words = [
        w for w in re.findall(r"[A-Za-z]{4,}|[\u0900-\u097F]{3,}", headline or "")
        if w.lower() not in _CITY_WORD_STOP and w.lower() not in _TOP5_STOP
    ]
    if words:
        return " ".join(words[:2])
    return (canon_label.split("/")[0].split("&")[0].strip() if canon_label else "")


def _is_city_only_label(label: str) -> bool:
    low = re.sub(r"[^a-zA-Z\u0900-\u097F\s]", " ", (label or "").lower()).strip()
    toks = [w for w in low.split() if len(w) >= 2]
    if not toks:
        return True
    return all(w in _CITY_WORD_STOP for w in toks)


def _strip_city_from_sig(sig: Dict[str, Any]) -> Dict[str, Any]:
    """Removes D:<district> from entity matching so two UNRELATED stories in Jaipur never get merged!"""
    return {
        "entities": {e for e in (sig.get("entities") or set()) if not e.startswith("D:")},
        "topics": set(sig.get("topics") or set()),
        "specific": {w for w in (sig.get("specific") or set()) if w.lower() not in _CITY_WORD_STOP},
    }


def _pack_stream_post(it: Dict[str, Any]) -> Dict[str, Any]:
    clean_full = _strip_raw_urls(it.get("text") or "")
    clean_full = re.sub(r"(?:\s+#[\w\u0900-\u097F]+){4,}\s*$", "", clean_full).strip()
    return {
        "id": it.get("id", ""),
        "source": it.get("source", "NEWS"),
        "platform": _platform_bucket(it.get("source", "NEWS")),
        "author": (it.get("author") or it.get("source") or "News")[:70],
        "handle": it.get("handle") or "",
        "text": clean_full[:600],
        "url": it.get("url") or "",
        "sentiment": it.get("sentiment") or "neutral",
        "district": it.get("district") or "Statewide",
        "division": it.get("division") or "Statewide",
        "time_str": it.get("time_str") or "",
        "ts": float(it.get("ts") or 0.0),
        "likes": int(it.get("likes") or 0),
        "retweets": int(it.get("retweets") or 0),
    }


def _cluster_regional_stories(items: List[Dict[str, Any]], max_clusters: int = 10) -> List[Dict[str, Any]]:
    """
    Clusters multiple X tweets, Web News, Papers, YouTube & FB posts talking about the SAME NEWS STORY.
    Filters out promo spam & single-author duplicate repeats; never uses city/district names as topics!
    """
    if not items:
        return []
    now_ts = time.time()
    # Filter promo spam & deduplicate identical repeats from the same author
    dedup_items: List[Dict[str, Any]] = []
    seen_auth_txt: Set[str] = set()
    for it in sorted(
        items,
        key=lambda x: (
            1 if x.get("source") in ("NEWSPAPER", "NEWS", "X") else 0,
            int(x.get("likes") or 0) + int(x.get("retweets") or 0),
            float(x.get("ts") or 0.0),
        ),
        reverse=True,
    )[:420]:
        raw_t = it.get("text") or ""
        if _PROMO_SPAM_RX.search(raw_t):
            continue
        ak = str(it.get("handle") or it.get("author") or "").lower().strip()
        tk = compact_text(raw_t)[:48]
        if ak and tk:
            k_at = f"{ak}|{tk}"
            if k_at in seen_auth_txt:
                continue
            seen_auth_txt.add(k_at)
        dedup_items.append(it)

    clusters: List[Dict[str, Any]] = []
    for it in dedup_items:
        sig = _strip_city_from_sig(_story_signature(it))
        if not sig["specific"] and not sig["topics"]:
            continue
        best_c = None
        best_sc = 0.0
        for cl in clusters:
            sc = _same_story_score(cl["seed_sig"], sig)
            if sc > best_sc:
                best_sc = sc
                best_c = cl
        if best_c is None:
            clusters.append({
                "seed": it,
                "seed_sig": sig,
                "items": [it],
                "shared_spec": Counter(sig["specific"]),
                "topics": Counter(sig["topics"]),
            })
        else:
            best_c["items"].append(it)
            best_c["shared_spec"].update(sig["specific"])
            best_c["topics"].update(sig["topics"])

    out: List[Dict[str, Any]] = []
    for cl in clusters:
        c_items = cl["items"]
        tot = len(c_items)
        if tot < 2 and len(dedup_items) >= 8:
            continue
        x_cnt = sum(1 for x in c_items if x.get("source") == "X")
        pos = sum(1 for x in c_items if x.get("sentiment") == "positive")
        neg = sum(1 for x in c_items if x.get("sentiment") == "negative")
        neu = max(0, tot - pos - neg)
        r45 = sum(1 for x in c_items if 0 <= (now_ts - float(x.get("ts") or 0.0)) <= 2700)
        r2h = sum(1 for x in c_items if 0 <= (now_ts - float(x.get("ts") or 0.0)) <= 7200)
        r3h = sum(1 for x in c_items if 0 <= (now_ts - float(x.get("ts") or 0.0)) <= 10800)
        authors = {str(x.get("handle") or x.get("author") or "").lower() for x in c_items if (x.get("handle") or x.get("author"))}
        plats: Dict[str, int] = {}
        dists: Dict[str, int] = {}
        inc_hits = 0
        sports_hits = 0
        eng = 0
        latest_ts = 0.0
        for x in c_items:
            pb = _platform_bucket(x.get("source", "NEWS"))
            plats[pb] = plats.get(pb, 0) + 1
            d = x.get("district") or "Statewide"
            if d != "Statewide":
                dists[d] = dists.get(d, 0) + 1
            txt = x.get("text") or ""
            if _INCIDENT_CRISIS_RX.search(txt):
                inc_hits += 1
            if _SPORTS_ENT_RX.search(txt):
                sports_hits += 1
            eng += int(x.get("likes") or 0) + int(x.get("retweets") or 0)
            latest_ts = max(latest_ts, float(x.get("ts") or 0.0))

        hl_cand = sorted(
            c_items,
            key=lambda x: (
                2 if x.get("source") == "NEWSPAPER" else (1 if x.get("source") == "NEWS" else 0),
                int(x.get("likes") or 0) + int(x.get("retweets") or 0),
                float(x.get("ts") or 0.0),
            ),
            reverse=True,
        )[0]
        top_tcode = cl["topics"].most_common(1)[0][0] if cl["topics"] else ""
        canon_lbl = _HOT_TOPIC_LABELS.get(top_tcode, "")
        top_spec = [w for w, _ in cl["shared_spec"].most_common(6)]
        title = _clean_story_headline(hl_cand.get("text") or "", canon_label=canon_lbl, shared_words=top_spec)
        if _is_city_only_label(title):
            if canon_lbl:
                title = canon_lbl
            else:
                continue
        sq = _cluster_search_query(cl["seed_sig"], title, canon_lbl)
        if not sq or _is_city_only_label(sq):
            sq = title[:42]

        buzz_score = round(
            tot * 11.0
            + x_cnt * 13.0
            + len(plats) * 18.0
            + len(authors) * 9.0
            + r45 * 16.0
            + r2h * 7.0
            + min(eng, 600) * 0.08,
            1,
        )
        dom_sent = "negative" if neg > max(pos, neu) else ("positive" if pos > max(neg, neu) else "neutral")
        older = max(0, tot - r45)
        vel = round(r45 / max(0.4, older / 10.0), 1) if r45 > 0 else round(r2h / max(0.6, max(0, tot - r2h) / 6.0), 1)
        has_media = any(p in plats for p in ("Paper", "Web", "YouTube"))
        # Prevent single-author spam bots from triggering an incident spike
        is_incident = (inc_hits >= 1 or neg >= 2) and (len(authors) >= 2 or has_media) and (sports_hits < max(1, tot // 2 + 1))

        sorted_stream = sorted(c_items, key=lambda x: float(x.get("ts") or 0.0), reverse=True)
        out.append({
            "title": title,
            "canon_topic": canon_lbl,
            "search_query": sq,
            "total": tot,
            "x_count": x_cnt,
            "pos": pos,
            "neg": neg,
            "neu": neu,
            "sentiment": dom_sent,
            "r45": r45,
            "r2h": r2h,
            "r3h": r3h,
            "unique_voices": len(authors),
            "platforms": sorted(plats.keys()),
            "platform_counts": plats,
            "top_districts": [d for d, _ in sorted(dists.items(), key=lambda kv: kv[1], reverse=True)[:3]],
            "engagement": eng,
            "buzz_score": buzz_score,
            "velocity": vel,
            "is_incident": is_incident,
            "is_surging": (r45 >= 2 or r3h >= 3) and (len(authors) >= 2 or has_media),
            "latest_ts": latest_ts,
            "latest_time": datetime.fromtimestamp(latest_ts, tz=IST).strftime("%I:%M %p") if latest_ts else "",
            "stream_posts": [_pack_stream_post(x) for x in sorted_stream[:20]],
        })

    out.sort(key=lambda x: (x["buzz_score"], x["unique_voices"], x["x_count"], x["total"]), reverse=True)
    return out[:max_clusters]


def compute_rajasthan_hot_topics(items: List[Dict[str, Any]], active_date: str = "", is_archive: bool = False) -> Dict[str, Any]:
    """
    Aggregates what people in Rajasthan are talking about MOST across the whole day
    (combining X tweets, Web News, Newspapers, YouTube & Facebook/IG).
    """
    now_ts = time.time()
    if not active_date:
        active_date = datetime.now(IST).strftime("%Y-%m-%d")

    rj_items = [
        it for it in items
        if _is_rj_news_item(it) and not it.get("ts_approx")
        and (it.get("date_ist") == active_date or (not is_archive and (now_ts - float(it.get("ts", 0))) <= 24 * 3600))
    ]

    leader_names = {ld["id"]: ld["name"] for ld in LEADERS_CONFIG}
    tag_rx = re.compile(r"#[\wऀ-ॿ]{2,36}")

    buckets: Dict[str, Dict[str, Any]] = {}

    def _add_hit(key: str, label: str, kind: str, search_q: str, it: Dict[str, Any]):
        b = buckets.setdefault(key, {
            "key": key, "topic": label, "kind": kind, "search_query": search_q,
            "total_mentions": 0, "recent_3h": 0,
            "authors": set(), "sources": set(),
            "positive": 0, "negative": 0, "neutral": 0,
            "engagement": 0, "latest_ts": 0.0,
            "samples": [], "_seen_ids": set(),
        })
        if it["id"] in b["_seen_ids"]:
            return
        b["_seen_ids"].add(it["id"])
        b["total_mentions"] += 1
        age_s = now_ts - float(it.get("ts", 0))
        if 0 <= age_s <= 3 * 3600:
            b["recent_3h"] += 1
        auth = it.get("handle") or it.get("author") or ""
        if auth:
            b["authors"].add(auth.lower())
        b["sources"].add(_platform_bucket(it.get("source", "")))
        sent = it.get("sentiment", "neutral")
        if sent in ("positive", "negative", "neutral"):
            b[sent] += 1
        b["engagement"] += int(it.get("likes", 0) or 0) + int(it.get("retweets", 0) or 0)
        b["latest_ts"] = max(b["latest_ts"], float(it.get("ts", 0)))
        if len(b["samples"]) < 4:
            b["samples"].append({
                "source": it.get("source", "NEWS"),
                "author": it.get("author", ""),
                "text": _strip_raw_urls(it.get("text", ""))[:400],
                "url": it.get("url", ""),
                "sentiment": sent,
                "time_str": it.get("time_str", ""),
            })

    for it in sorted(rj_items, key=lambda x: (x.get("likes", 0) + x.get("retweets", 0), x.get("ts", 0)), reverse=True):
        txt = it.get("text", "")
        low = txt.lower()

        # 1. Hashtags (#RPSC, #PaperLeak, etc. — strictly EXCLUDE pure city/district names!)
        for tg in {t for t in tag_rx.findall(txt)}:
            tl = tg.lower()
            if tl in _CITY_HASHTAG_STOP:
                continue
            _add_hit(f"TAG:{tl}", tg, "Hashtag", tg, it)

        # 2. Canonical Rajasthan Topics / Schemes / Issues
        for code, rx in _TOPIC_CANON_RX:
            if rx.search(low):
                lbl = _HOT_TOPIC_LABELS.get(code, code.replace("T:", "").title())
                sq = lbl.split("/")[0].split("&")[0].strip()
                _add_hit(code, lbl, "Issue / Topic", sq, it)

        # 3. Prominent Leaders (excluding generic CMO)
        for lid in (it.get("leaders") or []):
            if lid in ("cmo",):
                continue
            lname = leader_names.get(lid, lid.title())
            _add_hit(f"LDR:{lid}", lname, "Leader", lname.split()[0], it)

        # NOTE: City/District names (Jaipur District, Udaipur District, etc.) are intentionally excluded from topic cards.

    ranked_topics: List[Dict[str, Any]] = []
    for b in buckets.values():
        if b["total_mentions"] < 2:
            continue
        uniq_v = len(b["authors"])
        plat_cnt = len(b["sources"])
        # Score weighs total talk volume, unique voices, cross-platform presence & 3-hour surge!
        buzz_score = round(
            b["total_mentions"] * 10.0
            + uniq_v * 6.0
            + plat_cnt * 18.0
            + b["recent_3h"] * 8.0
            + min(b["engagement"], 500) * 0.08,
            1,
        )
        pos, neg, neu = b["positive"], b["negative"], b["neutral"]
        dom_sent = "negative" if neg > max(pos, neu) else ("positive" if pos > max(neg, neu) else "neutral")
        ranked_topics.append({
            "topic": b["topic"],
            "kind": b["kind"],
            "search_query": b["search_query"],
            "buzz_score": buzz_score,
            "total_mentions": b["total_mentions"],
            "unique_voices": uniq_v,
            "recent_3h": b["recent_3h"],
            "is_surging": b["recent_3h"] >= 3,
            "platforms": sorted(b["sources"]),
            "positive": pos,
            "negative": neg,
            "neutral": neu,
            "sentiment": dom_sent,
            "latest_time": datetime.fromtimestamp(b["latest_ts"], tz=IST).strftime("%I:%M %p") if b["latest_ts"] else "",
            "samples": b["samples"][:3],
        })

    ranked_topics.sort(key=lambda x: (x["buzz_score"], x["total_mentions"]), reverse=True)
    top18 = ranked_topics[:18]
    for idx, t in enumerate(top18, start=1):
        t["rank"] = idx

    return {
        "updated_at": datetime.now(IST).strftime("%d %b %Y, %I:%M:%S %p IST"),
        "active_date": active_date,
        "is_archive": is_archive,
        "scanned_items": len(rj_items),
        "topics": top18,
    }


@app.get("/api/hot-topics")
async def api_hot_topics(
    date: str = Query(default=""),
    division: str = Query(default=""),
    force: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    dw = validate_date(date, today_str)
    is_archive = dw is not None and dw[0] != today_str
    active_date = dw[0] if is_archive else today_str

    if is_archive:
        await ensure_day_loaded(active_date)
        b = _day_bucket(active_date)
        pool = list(b["tweets"].values()) + list(b["media"].values()) + [m for m in MANUAL_STORE.values() if m.get("date_ist") == active_date]
        if GSHEET_WEBHOOK_URL and len(pool) < 20:
            gs_rows = await gsheet_query_cached(date=active_date, limit=400)
            seen_p = {x["id"] for x in pool}
            for it in gs_rows:
                if it["id"] not in seen_p:
                    seen_p.add(it["id"])
                    pool.append(it)
    else:
        now_ts = time.time()
        pool = all_recent_tweets(now_ts, hours_back=24) + all_recent_media(now_ts, hours_back=24) + [m for m in MANUAL_STORE.values() if m.get("ts", 0) >= now_ts - 86400]

    div_key = resolve_division_name(division)
    if div_key:
        pool = [it for it in pool if item_matches_division(it, div_key)]
    res = compute_rajasthan_hot_topics(pool, active_date=active_date, is_archive=is_archive)
    res["division"] = div_key
    return res


# ============================================================================
# FREE ZERO-BUDGET FACEBOOK HYBRID ENGINE
#   1) Serper.dev Google Indexing (site:facebook.com — 2,500 FREE searches, no card!)
#   2) Meta Official Political Ad Library API (100% FREE forever!)
#   3) 1-Click Chrome Extension Clipper (/api/fb/clip — Private District Groups & Posts!)
# ============================================================================
def get_serper_keys() -> List[str]:
    keys: List[str] = []
    for suf in [""] + [f"_{i}" for i in range(2, 11)]:
        k = os.getenv(f"SERPER_API_KEY{suf}", "").strip().strip('"').strip("'")
        if k and k not in keys:
            keys.append(k)
    return keys


def _serper_err_msg(r: Any) -> str:
    txt = ""
    try:
        j = _json_loads(r.content)
        if isinstance(j, dict):
            txt = str(j.get("message") or j.get("error") or "").strip()
    except Exception:
        pass
    if not txt:
        txt = clean_text(getattr(r, "text", "") or "")[:120]
    return f"HTTP {r.status_code}: {txt or 'Bad Request'}"


async def _serper_request(body: Dict[str, Any], fallback_q: str = "") -> Tuple[Optional[Dict[str, Any]], str]:
    """
    Calls Serper.dev safely across all configured SERPER_API_KEY(_2.._10):
      - Always surfaces Serper's real JSON error message (never generic MDN 400 text)
      - Rotates to next key on 400 'Not enough credits' as well as 401/402/403/429
      - Auto-retries with a simplified 1-credit payload if Serper rejects query/tbs/num with 400
    """
    global SERPER_CALLS_SESSION, SERPER_KEY_TURN
    keys = get_serper_keys()
    if not keys:
        return None, "SERPER_API_KEY not configured"
    n = len(keys)
    last_err = ""
    for step in range(n):
        idx = (SERPER_KEY_TURN + step) % n
        api_key = keys[idx]
        try:
            r = await _sem_post(
                "https://google.serper.dev/search", kind="http",
                headers={"X-API-KEY": api_key, "Content-Type": "application/json"},
                json=body,
                timeout=13,
            )
            if r.status_code == 200:
                data = _json_loads(r.content)
                SERPER_CALLS_SESSION += 1
                SERPER_KEY_TURN = (idx + 1) % n
                return data, ""

            err_s = _serper_err_msg(r)
            low_e = err_s.lower()
            last_err = err_s

            # Rotate key if auth/credits/rate-limit error (note: Serper returns HTTP 400 for 'Not enough credits'!)
            if r.status_code in (401, 402, 403, 429) or any(w in low_e for w in ("credit", "quota", "balance", "unauthorized", "api key", "limit")):
                log.warning("Serper key #%d skipped: %s", idx + 1, err_s)
                continue

            # On other HTTP 400 (e.g. rejected tbs/num/long query), retry ONCE with a minimal safe query
            if r.status_code == 400:
                safe_q = (fallback_q or str(body.get("q") or ""))[:180].strip()
                safe_body: Dict[str, Any] = {"q": safe_q, "gl": "in", "hl": "en", "num": 10}
                r2 = await _sem_post(
                    "https://google.serper.dev/search", kind="http",
                    headers={"X-API-KEY": api_key, "Content-Type": "application/json"},
                    json=safe_body,
                    timeout=13,
                )
                if r2.status_code == 200:
                    data = _json_loads(r2.content)
                    SERPER_CALLS_SESSION += 1
                    SERPER_KEY_TURN = (idx + 1) % n
                    return data, ""
                last_err = _serper_err_msg(r2)
                log.warning("Serper fallback retry failed (key #%d): %s", idx + 1, last_err)
                continue

            log.warning("Serper key #%d error: %s", idx + 1, err_s)
        except Exception as e:
            last_err = (str(e).strip() or type(e).__name__)[:120]
    return None, last_err or "Serper request failed"


def get_fb_sources_status() -> Dict[str, Any]:
    s_keys = get_serper_keys()
    fb_rep = fb_gql_module.get_fb_pool_report()
    cr_st = crawl_module.get_crawl_status()
    return {
        "fb_gql_installed": fb_rep["installed"],
        "fb_gql_cookies": fb_rep["total"],
        "fb_gql_working": fb_rep["working"],
        "fb_gql_paused": fb_rep["fb_paused"],
        "crawl4ai_configured": cr_st["crawl4ai_configured"],
        "scrapingant_configured": cr_st["scrapingant_configured"],
        "serper_configured": bool(s_keys),
        "serper_keys_count": len(s_keys),
        "serper_calls_session": SERPER_CALLS_SESSION,
        "serper_ttl_min": int(FB_SERPER_TTL / 60),
        "scrapecreators_configured": bool(SCRAPECREATORS_API_KEY),
        "meta_ads_configured": bool(META_AD_TOKEN),
        "rss_fb_configured": any(n.upper().startswith(("FB:", "IG:")) for n, _ in EXTRA_FEEDS),
        "clipper_ready": True,
    }


_FB_MONTH_TOKENS = {
    "jan": 1, "january": 1, "जन": 1, "जनवरी": 1,
    "feb": 2, "february": 2, "फर": 2, "फ़र": 2, "फरवरी": 2, "फ़रवरी": 2,
    "mar": 3, "march": 3, "मार्च": 3,
    "apr": 4, "april": 4, "अप्रै": 4, "अप्रैल": 4,
    "may": 5, "मई": 5,
    "jun": 6, "june": 6, "जून": 6,
    "jul": 7, "july": 7, "जुल": 7, "जुलाई": 7,
    "aug": 8, "august": 8, "अग": 8, "अगस्त": 8,
    "sep": 9, "sept": 9, "september": 9, "सित": 9, "सितं": 9, "सितंबर": 9, "सितम्बर": 9,
    "oct": 10, "october": 10, "अक्तू": 10, "अक्टू": 10, "अक्टूबर": 10, "अक्तूबर": 10,
    "nov": 11, "november": 11, "नव": 11, "नवं": 11, "नवंबर": 11, "नवम्बर": 11,
    "dec": 12, "december": 12, "दिस": 12, "दिसं": 12, "दिसंबर": 12, "दिसम्बर": 12,
}
_FB_MONTH_PAT = "|".join(re.escape(k) for k in sorted(_FB_MONTH_TOKENS.keys(), key=len, reverse=True))
_FB_DMY_RX = re.compile(rf"(?<!\d)(\d{{1,2}})\s+({_FB_MONTH_PAT})[.\u0970,]*\s*,?\s*(202\d)\b", re.I)
_FB_MDY_RX = re.compile(rf"\b({_FB_MONTH_PAT})[.\u0970]*\s+(\d{{1,2}})(?:st|nd|rd|th)?,?\s+(202\d)\b", re.I)
_FB_MY_RX = re.compile(rf"(?:^|\b|[\s·\-—])({_FB_MONTH_PAT})[.\u0970]*,?\s+(202\d)\b", re.I)
_FB_DM_NOYR_RX = re.compile(rf"(?<!\d)(\d{{1,2}})\s+({_FB_MONTH_PAT})[.\u0970]*(?:\s+at|\s*·|\s*$)", re.I)
_FB_MD_NOYR_RX = re.compile(rf"\b({_FB_MONTH_PAT})[.\u0970]*\s+(\d{{1,2}})(?:\s+at|\s*·|\s*$)", re.I)
_FB_REL_EN_RX = re.compile(
    r"\b(\d+|a|an)\s*(sec|secs|second|seconds|min|mins|minute|minutes|hr|hrs|hour|hours|day|days|wk|wks|week|weeks|mo|mos|month|months|yr|yrs|year|years)\s+ago\b",
    re.I,
)
_FB_REL_HI_RX = re.compile(
    r"(\d+)\s*(सेकंड|सेकेंड|मिनट|घंटे|घंटा|घंटों|दिन|दिनों|सप्ताह|हफ्ते|हफ़्ते|हफ्ता|महीने|महीना|महीनों|माह|साल|वर्ष)\s*(?:पहले|पूर्व)",
)


def _parse_relative_date_ex(s: str) -> Tuple[Optional[float], bool]:
    """
    Parses English & Hindi relative/calendar dates from Serper/Google & FB snippets.
    Returns (timestamp_seconds_or_None, is_date_only).
    """
    raw = clean_text(s or "")
    if not raw:
        return None, False
    low = raw.lower()
    now = time.time()
    now_ist = datetime.fromtimestamp(now, tz=IST)

    # 1. Exact words: just now / today / yesterday (EN + HI)
    if re.search(r"\b(just now|moments ago)\b|अभी", low):
        return now - 60, False
    if re.search(r"\byesterday\b", low) or low == "कल":
        dt = (now_ist - timedelta(days=1)).replace(hour=12, minute=0, second=0, microsecond=0)
        return dt.timestamp(), True
    if re.search(r"\btoday\b", low) or low == "आज":
        return now_ist.replace(hour=max(0, now_ist.hour - 1), minute=0, second=0, microsecond=0).timestamp(), True

    # 2. English relative ("3 hours ago", "4 months ago", "1 year ago", "a day ago")
    m = _FB_REL_EN_RX.search(low)
    if m:
        val = 1 if m.group(1) in ("a", "an") else int(m.group(1))
        u = m.group(2)
        if u.startswith("sec") or u == "s":
            return max(0.0, now - val), False
        if u.startswith("min") or u == "m":
            return max(0.0, now - val * 60), False
        if u.startswith(("hr", "hour")) or u == "h":
            return max(0.0, now - val * 3600), False
        if u.startswith("day") or u == "d":
            return max(0.0, now - val * 86400), True
        if u.startswith(("wk", "week")) or u == "w":
            return max(0.0, now - val * 7 * 86400), True
        if u.startswith("mo"):
            return max(0.0, now - val * 30 * 86400), True
        if u.startswith(("yr", "year")):
            return max(0.0, now - val * 365 * 86400), True

    # 3. Hindi relative ("3 घंटे पहले", "4 महीने पहले", "2 दिन पहले", "1 साल पहले")
    mh = _FB_REL_HI_RX.search(raw)
    if mh:
        val = int(mh.group(1))
        u = mh.group(2)
        if u in ("सेकंड", "सेकेंड"):
            return max(0.0, now - val), False
        if u == "मिनट":
            return max(0.0, now - val * 60), False
        if u in ("घंटे", "घंटा", "घंटों"):
            return max(0.0, now - val * 3600), False
        if u in ("दिन", "दिनों"):
            return max(0.0, now - val * 86400), True
        if u in ("सप्ताह", "हफ्ते", "हफ़्ते", "हफ्ता"):
            return max(0.0, now - val * 7 * 86400), True
        if u in ("महीने", "महीना", "महीनों", "माह"):
            return max(0.0, now - val * 30 * 86400), True
        if u in ("साल", "वर्ष"):
            return max(0.0, now - val * 365 * 86400), True

    # 4. Full calendar dates (EN + HI): "14 Aug 2026", "14 अग॰ 2026", "Aug 14, 2026"
    for rx, order in ((_FB_DMY_RX, "dmy"), (_FB_MDY_RX, "mdy")):
        mc = rx.search(raw)
        if mc:
            try:
                if order == "dmy":
                    d, mo_s, y = int(mc.group(1)), mc.group(2).lower(), int(mc.group(3))
                else:
                    mo_s, d, y = mc.group(1).lower(), int(mc.group(2)), int(mc.group(3))
                mo = _FB_MONTH_TOKENS.get(mo_s, 0)
                if 1 <= mo <= 12 and 1 <= d <= 31:
                    dt = datetime(y, mo, min(d, 28 if mo == 2 else (30 if mo in (4, 6, 9, 11) else 31)), 12, 0, tzinfo=IST)
                    return min(dt.timestamp(), now), True
            except Exception:
                pass

    # 5. ISO / standard formats via parse_timestamp
    ts_std = parse_timestamp(raw)
    if ts_std is not None:
        is_d_only = bool(re.fullmatch(r"\d{4}-\d{2}-\d{2}|\d{1,2}[/-]\d{1,2}[/-]\d{4}", raw))
        return ts_std, is_d_only

    # 6. Month + Year only ("Jul 2026", "अगस्त 2026")
    mmy = _FB_MY_RX.search(raw)
    if mmy:
        mo = _FB_MONTH_TOKENS.get(mmy.group(1).lower(), 0)
        y = int(mmy.group(2))
        if 1 <= mo <= 12:
            dt = datetime(y, mo, 15, 12, 0, tzinfo=IST)
            return min(dt.timestamp(), now), True

    # 7. Day + Month without year ("3 Dec", "Dec 3" -> current year, or prev year if future)
    for rx, order in ((_FB_DM_NOYR_RX, "dm"), (_FB_MD_NOYR_RX, "md")):
        mdm = rx.search(raw)
        if mdm:
            try:
                if order == "dm":
                    d, mo_s = int(mdm.group(1)), mdm.group(2).lower()
                else:
                    mo_s, d = mdm.group(1).lower(), int(mdm.group(2))
                mo = _FB_MONTH_TOKENS.get(mo_s, 0)
                if 1 <= mo <= 12 and 1 <= d <= 31:
                    y = now_ist.year
                    dt = datetime(y, mo, min(d, 28 if mo == 2 else (30 if mo in (4, 6, 9, 11) else 31)), 12, 0, tzinfo=IST)
                    if dt.timestamp() > now + 86400:
                        dt = dt.replace(year=y - 1)
                    return min(dt.timestamp(), now), True
            except Exception:
                pass

    return None, False


def _parse_relative_date(s: str) -> Optional[float]:
    ts, _ = _parse_relative_date_ex(s)
    return ts


def _extract_fb_row_date(row: Dict[str, Any], title: str, snippet: str, link: str) -> Tuple[Optional[float], bool]:
    """
    Extracts the TRUE post date from Serper row["date"], snippet prefix/text, or URL.
    If multiple dates exist (e.g. Serper says "2 days ago" because of a comment, but snippet says "Jul 14, 2026"),
    prefers the OLDER embedded publication date so 4-5 month old posts NEVER sneak in!
    """
    date_raw = str(row.get("date") or "").strip()
    ts_field, d_only_field = _parse_relative_date_ex(date_raw)

    # Check snippet leading date or explicit full date inside snippet/title (e.g., "Aug 14, 2026 · ...", "14 अगस्त 2026")
    ts_snip, d_only_snip = _parse_relative_date_ex((snippet or "")[:140])
    if ts_snip is None:
        ts_snip, d_only_snip = _parse_relative_date_ex((title or "")[:120])

    # Also check URL for /2025/ or /2026/07/ embedded date
    ts_url: Optional[float] = None
    m_u = _URL_YMD_RX.search(link or "")
    if m_u:
        try:
            y, mo = int(m_u.group(1)), int(m_u.group(2))
            d = int(m_u.group(3)) if m_u.group(3) else 15
            if 1 <= mo <= 12 and 1 <= d <= 31:
                ts_url = datetime(y, mo, min(d, 28), 12, 0, tzinfo=IST).timestamp()
        except Exception:
            pass

    candidates: List[Tuple[float, bool]] = []
    if ts_field is not None:
        candidates.append((ts_field, d_only_field))
    if ts_snip is not None:
        candidates.append((ts_snip, d_only_snip))
    if ts_url is not None:
        candidates.append((ts_url, True))

    if not candidates:
        return None, False
    # If an explicit older date appears in snippet/URL (even >12h older than Google's re-crawl date), trust the older true publication date so 3-4 day old posts NEVER sneak into 24h!
    candidates.sort(key=lambda x: x[0])
    oldest_ts, oldest_do = candidates[0]
    if ts_field is not None and (ts_field - oldest_ts) > 12 * 3600:
        return oldest_ts, oldest_do
    if ts_field is not None:
        return ts_field, d_only_field
    return oldest_ts, oldest_do


def _is_fb_non_post_url(link: str) -> bool:
    """Rejects static Facebook profile/page/group homepages & tabs (they have no post date & look like old junk)."""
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
    # Static tabs / directory pages (not individual posts)
    if low_segs[-1] in ("about", "followers", "following", "friends", "photos", "videos", "reels", "events", "mentions", "reviews", "community", "members", "media", "albums", "likes"):
        return True
    # Bare profile/page URL like facebook.com/BhajanlalBjp/ or facebook.com/p/Some-Page-123/
    if len(segs) == 1:
        return True
    if len(segs) == 2 and low_segs[0] in ("groups", "people", "pages", "p", "public", "profile.php"):
        return True
    return False


def _window_max_age_seconds(window: str) -> Optional[float]:
    w = (window or "7d").strip().lower()
    if w == "24h":
        return 25 * 3600.0   # Strict 24h window (+1h timezone grace only — zero 2-4 day old leaks!)
    if w == "7d":
        return 7.25 * 86400.0
    if w == "30d":
        return 31 * 86400.0
    return None  # "any"


def _fb_after_date_token(window: str) -> str:
    w = (window or "7d").strip().lower()
    now_ist = datetime.now(IST)
    if w == "24h":
        return f"after:{(now_ist - timedelta(days=1)).strftime('%Y-%m-%d')}"
    if w == "7d":
        return f"after:{(now_ist - timedelta(days=7)).strftime('%Y-%m-%d')}"
    if w == "30d":
        return f"after:{(now_ist - timedelta(days=30)).strftime('%Y-%m-%d')}"
    return ""


def _extract_fb_author(title: str, link: str) -> str:
    t = clean_text(title or "")
    # Common Google titles: "Bhajanlal Sharma - आज जयपुर में... | Facebook" or "First India News | Jaipur | Facebook"
    t = re.sub(r"\s*[-|–—]\s*Facebook.*$", "", t, flags=re.I).strip()
    t = re.sub(r"\s+on\s+Facebook.*$", "", t, flags=re.I).strip()
    if " - " in t:
        head = t.split(" - ", 1)[0].strip()
        if 2 <= len(head) <= 60:
            return head
    if " | " in t:
        head = t.split(" | ", 1)[0].strip()
        if 2 <= len(head) <= 60:
            return head
    m = re.search(r"facebook\.com/(?:groups/|reel/|watch/\?v=)?([A-Za-z0-9._-]{3,45})", link or "", re.I)
    if m and m.group(1).lower() not in ("share", "story.php", "permalink.php", "photo", "photo.php", "watch", "reel", "reels", "posts", "videos", "groups", "people", "p"):
        return m.group(1)
    return "Facebook Public"


async def get_fb_serper(kw: List[str], force: bool = False, ttl_override: Optional[int] = None) -> List[Dict[str, Any]]:
    """Fetches ONLY date-verified recent Rajasthan Facebook posts via Serper.dev (strictly drops old/undated pages)."""
    keys = get_serper_keys()
    if not keys:
        return []

    top_kw = (kw[:4] if kw else DEFAULT_KEYWORDS[:4])
    terms_clean = [_fmt_x_term(k) for k in top_kw if k.strip()]
    q_terms = " OR ".join(terms_clean[:5]) or "Bhajanlal OR RajCMO OR Jaipur"
    q = f"site:facebook.com ({q_terms}) Rajasthan".strip()
    cache_key = "fb_serper_v3:" + "|".join(sorted(k.lower() for k in top_kw))
    ttl = float(ttl_override or FB_SERPER_TTL)

    async def factory():
        prev = (CACHE.get(cache_key) or {}).get("val", [])
        now_ts = time.time()
        max_age = _window_max_age_seconds("24h") or (25 * 3600.0)
        body_req = {"q": q, "gl": "in", "hl": "en", "tbs": "qdr:d", "num": 10}
        data, err = await _serper_request(body_req, fallback_q="site:facebook.com Bhajanlal OR RajCMO Rajasthan")
        if data is None:
            health_fail("FB Serper", err)
            return prev
        items: List[Dict[str, Any]] = []
        for row in (data.get("organic") or [])[:20]:
            link = safe_url(row.get("link", ""))
            if not link or "facebook.com" not in link.lower() or _is_fb_non_post_url(link):
                continue
            title = clean_text(row.get("title", ""))
            snippet = clean_text(row.get("snippet", ""))
            ts, date_only = _extract_fb_row_date(row, title, snippet, link)
            if ts is None or (now_ts - ts) > max_age:
                continue
            author = _extract_fb_author(title, link)
            body = snippet if len(snippet) >= 20 else title
            if title and snippet and title.lower()[:25] not in snippet.lower():
                clean_title = re.sub(r"\s*[-|–—]\s*Facebook.*$", "", title, flags=re.I).strip()
                body = f"{clean_title} — {snippet}" if len(clean_title) < 90 else snippet
            if not body or len(body) < 12:
                continue
            it = build_item(
                id_=f"fbs_{hid(link)}", source="FACEBOOK", author=author,
                text=body[:700], url=link, ts=ts,
            )
            it["fb_kind"] = "serper"
            it["date_only"] = date_only
            if "/groups/" in link.lower():
                it["fb_sub"] = "group"
            elif "/reel/" in link.lower() or "/watch" in link.lower() or "/videos/" in link.lower():
                it["fb_sub"] = "reel"
            else:
                it["fb_sub"] = "post"
            items.append(it)
        health_ok("FB Serper", len(items))
        return items

    return await swr(cache_key, ttl, factory, force=force, min_gap=180)


def _fmt_meta_range(obj: Any, currency: str = "") -> str:
    if not isinstance(obj, dict):
        return ""
    lo, hi = obj.get("lower_bound"), obj.get("upper_bound")
    if lo is None and hi is None:
        return ""
    sym = "₹" if currency.upper() == "INR" else (currency + " " if currency else "")
    def _short(v):
        try:
            n = int(float(v))
            if n >= 100000:
                return f"{n/100000:.1f}L"
            if n >= 1000:
                return f"{n/1000:.0f}K"
            return str(n)
        except Exception:
            return str(v)
    if lo is not None and hi is not None:
        return f"{sym}{_short(lo)}–{_short(hi)}"
    return f"{sym}{_short(lo or hi)}+"


async def get_meta_political_ads(force: bool = False) -> List[Dict[str, Any]]:
    """Fetches LIVE active Rajasthan political/issue ads from Official FREE Meta Ad Library API."""
    if not META_AD_TOKEN:
        return []
    key = "meta:rj_political_ads"

    async def factory():
        prev = (CACHE.get(key) or {}).get("val", [])
        url = f"https://graph.facebook.com/{META_GRAPH_VERSION}/ads_archive"
        params = {
            "access_token": META_AD_TOKEN,
            "ad_type": "POLITICAL_AND_ISSUE_ADS",
            "ad_reached_countries": '["IN"]',
            "ad_active_status": "ACTIVE",
            "search_terms": "Rajasthan",
            "limit": 25,
            "fields": "id,page_name,ad_creative_bodies,ad_creative_link_titles,ad_snapshot_url,ad_delivery_start_time,spend,impressions,currency,bylines,publisher_platforms",
        }
        try:
            r = await _sem_get(url, kind="http", params=params, timeout=14)
            if r.status_code != 200:
                err_txt = r.text[:160]
                health_fail("Meta Political Ads", f"HTTP {r.status_code}: {err_txt}")
                return prev
            data = r.json()
            items: List[Dict[str, Any]] = []
            for ad in (data.get("data") or [])[:25]:
                ad_id = str(ad.get("id") or "")
                page_name = clean_text(ad.get("page_name") or "Political Advertiser")
                bodies = ad.get("ad_creative_bodies") or []
                titles = ad.get("ad_creative_link_titles") or []
                body = clean_text(" · ".join([b for b in bodies if b][:1] + [t for t in titles if t][:1]))
                if not body:
                    body = f"Active Political Ad by {page_name}"
                cur = str(ad.get("currency") or "INR")
                spend_s = _fmt_meta_range(ad.get("spend"), cur)
                imp_s = _fmt_meta_range(ad.get("impressions"), "")
                byline = clean_text(str(ad.get("bylines") or ""))
                plats = ad.get("publisher_platforms") or ["facebook"]
                plat_str = "/".join(p.upper()[:2] for p in plats if isinstance(p, str)) or "FB"
                snap_url = safe_url(ad.get("ad_snapshot_url") or "") or f"https://www.facebook.com/ads/library/?id={ad_id}"
                ts = parse_timestamp(ad.get("ad_delivery_start_time") or "")
                it = build_item(
                    id_=f"fbad_{ad_id or hid(page_name, body[:50])}",
                    source="FACEBOOK",
                    author=f"{page_name} [AD · {plat_str}]",
                    text=body[:700],
                    url=snap_url,
                    ts=ts,
                )
                it["is_ad"] = True
                it["fb_kind"] = "meta_ad"
                it["ad_spend"] = spend_s
                it["ad_impressions"] = imp_s
                it["ad_byline"] = byline[:100]
                items.append(it)
            health_ok("Meta Political Ads", len(items))
            return items
        except Exception as e:
            health_fail("Meta Political Ads", e)
            return prev

    return await swr(key, META_AD_TTL, factory, force=force, min_gap=300)


# ---- 1-Click Chrome Extension Clipper Auth & Endpoint (Private Groups + Posts + Reels) ----
async def require_clipper_user(
    request: Request,
    x_clip_token: str = Header(default=""),
    x_session_token: str = Header(default=""),
) -> Dict[str, Any]:
    ctok = (x_clip_token or "").strip()
    if ctok:
        for em, u in USERS_DB.items():
            if u.get("clip_token") and secrets.compare_digest(str(u["clip_token"]), ctok):
                if u.get("blocked"):
                    raise HTTPException(403, "account_blocked")
                u["last_active"] = time.time()
                return {
                    "email": em, "name": u.get("name", em), "role": u.get("role", ""),
                    "is_admin": is_admin_email(em), "ip": client_ip(request),
                    "device": parse_device(request.headers.get("user-agent", "")),
                }
        raise HTTPException(401, "invalid_clip_token")
    return await require_user(request, x_session_token=x_session_token, session_token="")


class FbClipReq(BaseModel):
    platform: str = "FACEBOOK"
    author: str
    group_name: str = ""
    text: str
    url: str = ""
    likes: int = 0
    comments: int = 0
    shares: int = 0


@app.post("/api/user/clip-token/rotate")
async def rotate_clip_token(user: Dict[str, Any] = Depends(require_user)):
    u = USERS_DB.get(user["email"])
    if not u:
        raise HTTPException(401, "user_not_found")
    u["clip_token"] = secrets.token_urlsafe(24)
    mark_auth_dirty()
    schedule_save()
    return {"ok": True, "clip_token": u["clip_token"]}


@app.get("/api/fb/ping")
async def fb_clip_ping(user: Dict[str, Any] = Depends(require_clipper_user)):
    return {"ok": True, "user": user["name"], "email": user["email"], "sources": get_fb_sources_status() if user["is_admin"] else {}}


@app.post("/api/fb/clip")
async def fb_clip_post(req: FbClipReq, user: Dict[str, Any] = Depends(require_clipper_user)):
    """Receives 1-click clipped posts from the team's Chrome Extension (Private Groups, Pages, Profiles, Reels)."""
    plat = (req.platform or "FACEBOOK").upper().strip()
    if plat not in ("FACEBOOK", "INSTAGRAM"):
        plat = "FACEBOOK"
    text = clean_text(req.text)[:1000]
    author_raw = clean_text(req.author)[:80] or ("Facebook User" if plat == "FACEBOOK" else "Instagram User")
    grp = clean_text(req.group_name)[:60]
    author = f"{author_raw} · [{grp}]" if (grp and grp.lower() not in author_raw.lower()) else author_raw
    url = safe_url(req.url)
    if len(text) < 4 and not url:
        raise HTTPException(400, "Post text or link is required.")
    if not text:
        text = f"Shared {plat.title()} post from {author}"

    norm_key = url.split("?")[0] if url and ("/posts/" in url or "/permalink/" in url or "/reel/" in url or "/p/" in url) else (author_raw.lower() + "|" + text[:100].lower())
    item_id = f"clip_{hid(plat, norm_key)}"
    item = build_item(
        id_=item_id, source=plat, author=author, text=text, url=url, ts=time.time(),
        likes=max(0, int(req.likes or 0)), retweets=max(0, int(req.shares or 0)),
    )
    item["manual"] = True
    item["fb_kind"] = "clipped"
    item["clipped_by"] = user["name"]
    MANUAL_STORE[item["id"]] = item
    if len(MANUAL_STORE) > 350:
        for k in sorted(MANUAL_STORE, key=lambda x: MANUAL_STORE[x]["ts"])[:50]:
            MANUAL_STORE.pop(k, None)
    ingest_items([item])
    record_user_event(user["email"], "FB_CLIP", f"[{plat}] {author}: {text[:110]}", ip=user["ip"], device=user["device"], actor_name=user["name"])
    mark_meta_dirty()
    schedule_save()
    return {
        "ok": True, "id": item["id"], "sentiment": item["sentiment"],
        "risk": item["risk"], "district": item["district"], "department": item["department"],
        "message": f"Saved to CIU Watch ({item['sentiment'].upper()})!",
    }


class FbClipBatchReq(BaseModel):
    posts: List[FbClipReq] = []
    search_query: str = ""


@app.post("/api/fb/clip-batch")
async def fb_clip_batch(req: FbClipBatchReq, user: Dict[str, Any] = Depends(require_clipper_user)):
    """Bulk-imports all visible live Facebook search/group posts from the Chrome Extension in 1 click!"""
    posts = (req.posts or [])[:45]
    if not posts:
        raise HTTPException(400, "No posts received to clip.")
    added_items: List[Dict[str, Any]] = []
    skipped = 0
    now_ts = time.time()
    for idx_p, p in enumerate(posts):
        plat = (p.platform or "FACEBOOK").upper().strip()
        if plat not in ("FACEBOOK", "INSTAGRAM"):
            plat = "FACEBOOK"
        text = clean_text(p.text)[:1000]
        author_raw = clean_text(p.author)[:80] or "Facebook User"
        grp = clean_text(p.group_name)[:60]
        author = f"{author_raw} · [{grp}]" if (grp and grp.lower() not in author_raw.lower()) else author_raw
        url = safe_url(p.url)
        if len(text) < 6 and not url:
            skipped += 1
            continue
        if not text:
            text = f"Shared {plat.title()} post from {author}"
        norm_key = url.split("?")[0] if url and ("/posts/" in url or "/permalink/" in url or "/reel/" in url or "/p/" in url or "story_fbid" in url) else (author_raw.lower() + "|" + text[:100].lower())
        item_id = f"clip_{hid(plat, norm_key)}"
        if item_id in MANUAL_STORE:
            skipped += 1
            continue
        item = build_item(
            id_=item_id, source=plat, author=author, text=text, url=url, ts=now_ts - idx_p,
            likes=max(0, int(p.likes or 0)), retweets=max(0, int(p.shares or 0)),
        )
        item["manual"] = True
        item["fb_kind"] = "clipped"
        item["clipped_by"] = user["name"]
        MANUAL_STORE[item["id"]] = item
        added_items.append(item)

    if len(MANUAL_STORE) > 500:
        for k in sorted(MANUAL_STORE, key=lambda x: MANUAL_STORE[x]["ts"])[:100]:
            MANUAL_STORE.pop(k, None)
    if added_items:
        ingest_items(added_items)
        q_lbl = f' ({clean_text(req.search_query)[:40]})' if req.search_query else ""
        record_user_event(user["email"], "FB_CLIP", f"Bulk synced {len(added_items)} live FB posts{q_lbl}", ip=user["ip"], device=user["device"], actor_name=user["name"])
        mark_meta_dirty()
        schedule_save(2.0)
    return {"ok": True, "added": len(added_items), "skipped": skipped, "message": f"Synced {len(added_items)} live FB post(s) to CIU Watch!"}



# ============================================================================
# DEDICATED FACEBOOK KEYWORD SEARCH ENGINE (/api/fb/search)
#   - Engine 1: Serper.dev Google Indexing (site:facebook.com — 2,500 FREE searches, no card!)
#               Supports All FB / Posts & Pages / Public Groups / Reels & Videos + 24h/7d/30d window
#   - Engine 2: ScrapeCreators (/v1/facebook/search/videos — 100 FREE credits, real-time FB Videos & Reels)
#   - Fallback: Local/Upstash + Google Sheet archived FB/IG posts + Direct Facebook search URL
# ============================================================================
def _build_fb_serper_query(query: str, scope: str = "all", rajasthan_only: bool = True, window: str = "7d") -> str:
    raw_q = (query or "").strip()
    if " OR " in raw_q:
        parts = [p.strip().strip('"') for p in raw_q.split(" OR ") if p.strip()]
        terms = " OR ".join(_fmt_x_term(p) for p in parts[:6])
    else:
        variants = expand_keyword_variants(raw_q, include_bilingual=True, max_variants=3)
        if not variants:
            variants = [raw_q]
        terms = " OR ".join(_fmt_x_term(v) for v in variants[:3])
    sc = (scope or "all").strip().lower()
    if sc == "groups":
        site_q = "site:facebook.com/groups"
    elif sc == "reels":
        site_q = "(site:facebook.com/reel OR site:facebook.com/watch OR site:facebook.com/videos)"
    elif sc == "posts":
        site_q = "(site:facebook.com/*/posts OR site:facebook.com/permalink.php OR site:facebook.com/photo OR site:facebook.com/story.php)"
    else:
        site_q = "site:facebook.com"
    already_rj = _is_rajasthan_trend(raw_q) or ("rajasthan" in raw_q.lower()) or ("राजस्थान" in raw_q)
    geo = " Rajasthan" if (rajasthan_only and not already_rj) else ""
    return f"{site_q} ({terms}){geo}".strip()


async def _fb_search_serper_direct(
    query: str,
    scope: str = "all",
    window: str = "7d",
    rajasthan_only: bool = True,
    force: bool = False,
    page_num: int = 1,
    hl_lang: str = "en",
) -> Tuple[List[Dict[str, Any]], str, int]:
    """Returns (verified_items, err_msg, filtered_stale_count)."""
    if not get_serper_keys():
        return [], "SERPER_API_KEY not set", 0
    tbs_map = {"24h": "qdr:d", "7d": "qdr:w", "30d": "qdr:m", "any": ""}
    tbs = tbs_map.get((window or "7d").lower(), "qdr:w")
    q_str = _build_fb_serper_query(query, scope=scope, rajasthan_only=rajasthan_only, window=window)
    pg = max(1, min(3, int(page_num or 1)))
    hl = "hi" if hl_lang == "hi" else "en"
    cache_key = f"fb_kw_serp_v5:{q_str.lower()}:{tbs}:{hl}:p{pg}"

    async def factory():
        now_ts = time.time()
        max_age = _window_max_age_seconds(window)
        # num=10 costs 1 Serper credit (num>10 costs 2 credits and can trigger HTTP 400 on low-credit/restricted keys)
        body: Dict[str, Any] = {"q": q_str, "gl": "in", "hl": hl, "num": 10}
        if pg > 1:
            body["page"] = pg
        if tbs:
            body["tbs"] = tbs
        fallback_q = f"site:facebook.com {clean_text(query)[:60]}" + (" Rajasthan" if rajasthan_only else "")
        data, err = await _serper_request(body, fallback_q=fallback_q)
        if data is None:
            health_fail("FB Keyword Search", err)
            return {"items": [], "err": err, "dropped": 0}
        items: List[Dict[str, Any]] = []
        dropped_stale = 0
        for row in (data.get("organic") or [])[:20]:
            link = safe_url(row.get("link", ""))
            if not link or "facebook.com" not in link.lower():
                continue
            if _is_fb_non_post_url(link):
                dropped_stale += 1
                continue
            title = clean_text(row.get("title", ""))
            snippet = clean_text(row.get("snippet", ""))
            ts, date_only = _extract_fb_row_date(row, title, snippet, link)

            if max_age is not None:
                if ts is None or (now_ts - ts) > max_age:
                    dropped_stale += 1
                    continue

            author = _extract_fb_author(title, link)
            body_txt = snippet if len(snippet) >= 20 else title
            if fb_gql_module.is_fb_page_description_junk(body_txt, link):
                dropped_stale += 1
                continue
            if title and snippet and title.lower()[:25] not in snippet.lower():
                clean_title = re.sub(r"\s*[-|–—]\s*Facebook.*$", "", title, flags=re.I).strip()
                body_txt = f"{clean_title} — {snippet}" if len(clean_title) < 95 else snippet
            if not body_txt or len(body_txt) < 10:
                continue
            it = build_item(
                id_=f"fbs_{hid(link)}", source="FACEBOOK", author=author,
                text=body_txt[:750], url=link, ts=ts,
            )
            it["fb_kind"] = "serper"
            it["date_only"] = date_only
            if "/groups/" in link.lower():
                it["fb_sub"] = "group"
            elif "/reel/" in link.lower() or "/watch" in link.lower() or "/videos/" in link.lower():
                it["fb_sub"] = "reel"
            else:
                it["fb_sub"] = "post"
            items.append(it)
        health_ok("FB Keyword Search", len(items))
        return {"items": items, "err": "", "dropped": dropped_stale}

    res = await swr(cache_key, FB_SEARCH_CACHE_TTL, factory, force=force, min_gap=45)
    return res.get("items", []), res.get("err", ""), int(res.get("dropped", 0))


async def _fb_search_scrapecreators_videos(query: str, window: str = "7d", rajasthan_only: bool = True, force: bool = False) -> Tuple[List[Dict[str, Any]], str, int]:
    """Optional real-time public Facebook Videos & Reels keyword search via ScrapeCreators API (100 free credits)."""
    if not SCRAPECREATORS_API_KEY:
        return [], "", 0
    q_text = query.strip()
    if rajasthan_only and "rajasthan" not in q_text.lower() and "राजस्थान" not in q_text:
        q_text = f"{q_text} Rajasthan"
    cache_key = f"fb_kw_sc_v2:{q_text.lower()}:{window}"

    async def factory():
        try:
            r = await _sem_get(
                "https://api.scrapecreators.com/v1/facebook/search/videos", kind="http",
                headers={"x-api-key": SCRAPECREATORS_API_KEY, "Content-Type": "application/json"},
                params={"query": q_text},
                timeout=16,
            )
            if r.status_code != 200:
                err_s = f"ScrapeCreators HTTP {r.status_code}: {r.text[:100]}"
                health_fail("FB Reels API", err_s)
                return {"items": [], "err": err_s, "dropped": 0}
            data = _json_loads(r.content)
            raw_list = data if isinstance(data, list) else (data.get("videos") or data.get("data") or data.get("results") or [])
            items: List[Dict[str, Any]] = []
            dropped = 0
            now_ts = time.time()
            max_age = _window_max_age_seconds(window)
            for row in raw_list[:25]:
                if not isinstance(row, dict):
                    continue
                link = safe_url(str(row.get("url") or row.get("permalink") or row.get("link") or ""))
                title = clean_text(str(row.get("title") or row.get("name") or ""))
                desc = clean_text(str(row.get("description") or row.get("text") or row.get("caption") or ""))
                body_txt = desc if len(desc) >= 15 else (title or desc)
                if title and desc and title.lower()[:25] not in desc.lower():
                    body_txt = f"{title} — {desc}"
                if not body_txt:
                    continue
                raw_ts = row.get("creation_time") or row.get("published_at") or row.get("publish_time") or row.get("created_time") or row.get("date") or row.get("timestamp")
                ts = parse_timestamp(raw_ts)
                date_only = False
                if ts is None and raw_ts:
                    ts, date_only = _parse_relative_date_ex(str(raw_ts))
                if max_age is not None and (ts is None or (now_ts - ts) > max_age):
                    dropped += 1
                    continue
                author_obj = row.get("author") or row.get("owner") or row.get("channel")
                if isinstance(author_obj, dict):
                    author = clean_text(str(author_obj.get("name") or author_obj.get("username") or "Facebook Video"))
                else:
                    author = clean_text(str(author_obj or row.get("page_name") or _extract_fb_author(title, link)))
                vid_id = str(row.get("id") or row.get("video_id") or "")
                likes = int(row.get("likes") or row.get("reactions_count") or row.get("reaction_count") or 0)
                shares = int(row.get("shares") or row.get("shares_count") or 0)
                it = build_item(
                    id_=f"fbsc_{vid_id or hid(link or body_txt[:60])}",
                    source="FACEBOOK", author=author or "Facebook Video",
                    text=body_txt[:750], url=link, ts=ts, likes=likes, retweets=shares,
                )
                it["fb_kind"] = "reels_api"
                it["fb_sub"] = "reel"
                it["date_only"] = date_only
                items.append(it)
            health_ok("FB Reels API", len(items))
            return {"items": items, "err": "", "dropped": dropped}
        except Exception as e:
            health_fail("FB Reels API", e)
            return {"items": [], "err": str(e)[:120], "dropped": 0}

    res = await swr(cache_key, FB_SEARCH_CACHE_TTL, factory, force=force, min_gap=60)
    return res.get("items", []), res.get("err", ""), int(res.get("dropped", 0))


@app.get("/api/fb/trending")
async def api_fb_trending(
    force: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    """Returns trending Rajasthan Facebook posts, Meta political ads, team-clipped posts, and hot FB keywords for ALL users."""
    serper_on = bool(get_serper_keys())
    gql_on = bool(fb_gql_module.FGS_INSTALLED and fb_gql_module.get_fb_cookie_pool() and not is_fb_gql_paused())
    tasks: List[Awaitable[Any]] = [get_meta_political_ads(force=force)]
    if gql_on:
        tasks.append(fb_gql_module.search_fb_gql(
            "Rajasthan BJP Congress CM news", scope="all", rajasthan_only=False, max_items=22, force=force,
            build_item_fn=build_item, parse_ts_fn=parse_timestamp,
            health_ok_fn=health_ok, health_fail_fn=health_fail,
        ))
    if serper_on:
        tasks.append(_fb_search_serper_direct("Bhajanlal OR RajCMO OR Jaipur OR RPSC OR Congress OR BJP", scope="all", window="7d", rajasthan_only=True, force=force, page_num=1))

    res_list = await asyncio.gather(*tasks, return_exceptions=True)
    ads_items = res_list[0] if isinstance(res_list[0], list) else []
    serp_items: List[Dict[str, Any]] = []
    for extra_r in res_list[1:]:
        if isinstance(extra_r, tuple) and extra_r[0]:
            serp_items.extend(extra_r[0])
    if len(serp_items) < 6:
        try:
            cr_tr, _ = await crawl_module.search_fb_via_crawler(
                "Bhajanlal RajCMO Rajasthan BJP Congress", _sem_get, _sem_post,
                scope="all", rajasthan_only=False, max_items=12, force=force, window="7d",
                build_item_fn=build_item, enrich_fn=enrich_item,
                health_ok_fn=health_ok, health_fail_fn=health_fail,
            )
            serp_items.extend(cr_tr)
        except Exception:
            pass

    now_ts = time.time()
    pool: List[Dict[str, Any]] = list(serp_items) + list(ads_items)
    for it in list(MANUAL_STORE.values()) + all_recent_media(now_ts, hours_back=72):
        if it.get("source") in ("FACEBOOK", "INSTAGRAM"):
            pool.append(it)

    seen_ids: Set[str] = set()
    seen_urls: Set[str] = set()
    final_items: List[Dict[str, Any]] = []
    for it in sorted(pool, key=lambda x: (1 if x.get("fb_kind") == "clipped" else 0, x.get("ts", 0)), reverse=True):
        if it.get("ts_approx") and not it.get("manual") and it.get("fb_kind") != "clipped":
            continue
        if fb_gql_module.is_fb_page_description_junk(it.get("text", ""), it.get("url", "")) and not it.get("manual") and it.get("fb_kind") != "clipped":
            continue
        u_norm = (it.get("url") or "").split("?")[0].lower()
        if it["id"] in seen_ids or (u_norm and u_norm in seen_urls):
            continue
        seen_ids.add(it["id"])
        if u_norm:
            seen_urls.add(u_norm)
        final_items.append(it)

    # Extract trending FB topics/keywords from final_items so users can click any hot FB chip!
    fb_topic_counts: Dict[str, Dict[str, Any]] = {}
    for it in final_items:
        low = (it.get("text") or "").lower()
        for code, rx in _TOPIC_CANON_RX:
            if rx.search(low):
                lbl = _HOT_TOPIC_LABELS.get(code, code.replace("T:", "").title()).split("/")[0].split("&")[0].strip()
                rec = fb_topic_counts.setdefault(lbl, {"keyword": lbl, "count": 0})
                rec["count"] += 1
        for lid in (it.get("leaders") or []):
            if lid == "cmo":
                continue
            lname = next((ld["name"] for ld in LEADERS_CONFIG if ld["id"] == lid), lid.title())
            rec = fb_topic_counts.setdefault(lname, {"keyword": lname, "count": 0})
            rec["count"] += 1

    trending_keywords = sorted(fb_topic_counts.values(), key=lambda x: x["count"], reverse=True)[:10]
    if not trending_keywords:
        trending_keywords = [
            {"keyword": "Bhajanlal Sharma", "count": 0},
            {"keyword": "RajCMO", "count": 0},
            {"keyword": "Jaipur", "count": 0},
            {"keyword": "RPSC", "count": 0},
            {"keyword": "Rajasthan Govt", "count": 0},
            {"keyword": "Congress Rajasthan", "count": 0},
        ]

    return {
        "ok": True,
        "updated_at": datetime.now(IST).strftime("%d %b %Y, %I:%M:%S %p IST"),
        "count": len(final_items),
        "trending_keywords": trending_keywords,
        "items": final_items[:45],
    }


@app.get("/api/fb/search")
async def api_fb_keyword_search(
    q: str = Query(..., min_length=2, max_length=80),
    scope: str = Query(default="all"),
    window: str = Query(default="7d"),
    rajasthan_only: bool = Query(default=True),
    page: int = Query(default=1, ge=1, le=3),
    force: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    query_clean = clean_text(q)[:80]
    if len(query_clean) < 2:
        raise HTTPException(400, "Please enter a keyword of at least 2 characters.")
    sc = (scope or "all").strip().lower()
    if sc not in ("all", "posts", "groups", "reels"):
        sc = "all"
    win = (window or "7d").strip().lower()
    if win not in ("24h", "7d", "30d", "any"):
        win = "7d"
    pg = max(1, min(3, int(page or 1)))

    serper_on = bool(get_serper_keys())
    sc_on = bool(SCRAPECREATORS_API_KEY)
    gql_configured = bool(fb_gql_module.FGS_INSTALLED and fb_gql_module.get_fb_cookie_pool())
    gql_active = gql_configured and (not is_fb_gql_paused())

    labeled_tasks: List[Tuple[str, Awaitable[Any]]] = []
    if gql_active and pg == 1:
        labeled_tasks.append(("FB GraphQL (Live Cookies)", fb_gql_module.search_fb_gql(
            query_clean, scope=sc, rajasthan_only=rajasthan_only, force=force,
            build_item_fn=build_item, parse_ts_fn=parse_timestamp,
            health_ok_fn=health_ok, health_fail_fn=health_fail,
        )))
    if serper_on:
        labeled_tasks.append(("Serper Google FB (EN)", _fb_search_serper_direct(query_clean, scope=sc, window=win, rajasthan_only=rajasthan_only, force=force, page_num=pg, hl_lang="en")))
        if pg == 1:
            labeled_tasks.append(("Serper Google FB (HI)", _fb_search_serper_direct(query_clean, scope=sc, window=win, rajasthan_only=rajasthan_only, force=force, page_num=1, hl_lang="hi")))
    if sc_on and sc in ("all", "reels") and pg == 1:
        labeled_tasks.append(("ScrapeCreators FB Reels", _fb_search_scrapecreators_videos(query_clean, window=win, rajasthan_only=rajasthan_only, force=force)))

    live_items: List[Dict[str, Any]] = []
    engines_used: List[str] = []
    errors: List[str] = []
    filtered_old = 0
    if gql_configured and is_fb_gql_paused():
        if get_fb_cookie_mode() == "backup":
            engines_used.append("Cookie-Free Primary (FB Cookies on Standby Backup)")
        else:
            errors.append("FB GraphQL is manually PAUSED by Super Admin (using Serper / cached FB fallback).")

    if labeled_tasks:
        results = await asyncio.gather(*(t[1] for t in labeled_tasks), return_exceptions=True)
        for (lbl, _), res in zip(labeled_tasks, results):
            if isinstance(res, tuple):
                its, err = res[0], res[1]
                filtered_old += int(res[2]) if len(res) > 2 else 0
                if its:
                    live_items.extend(its)
                    if lbl not in engines_used:
                        engines_used.append(lbl)
                if err:
                    errors.append(err)

    # Automatic Crawler FB Fallback: if FB GraphQL failed/timed out/paused OR fewer than 8 posts found, pull FB via Crawler!
    if pg == 1 and len(live_items) < 8:
        try:
            cr_its, cr_err = await crawl_module.search_fb_via_crawler(
                query_clean, _sem_get, _sem_post, scope=sc, rajasthan_only=rajasthan_only,
                max_items=12, force=force, window=win, build_item_fn=build_item, enrich_fn=enrich_item,
                health_ok_fn=health_ok, health_fail_fn=health_fail,
            )
            if cr_its:
                live_items.extend(cr_its)
                engines_used.append(f"Crawler FB Fallback ({len(cr_its)})")
            elif cr_err and not live_items:
                errors.append(cr_err)
        except Exception as e_crk:
            errors.append(f"Crawler FB: {str(e_crk)[:90]}")

    # If page 1 returned fewer than 15 verified posts and Serper is active, auto-pull page 2 + public groups in parallel!
    if serper_on and pg == 1 and len(live_items) < 15:
        extra_tasks = [_fb_search_serper_direct(query_clean, scope=sc, window=win, rajasthan_only=rajasthan_only, force=force, page_num=2, hl_lang="en")]
        if sc == "all":
            extra_tasks.append(_fb_search_serper_direct(query_clean, scope="groups", window=win, rajasthan_only=rajasthan_only, force=force, page_num=1, hl_lang="en"))
        for ex_res in await asyncio.gather(*extra_tasks, return_exceptions=True):
            if isinstance(ex_res, tuple):
                filtered_old += int(ex_res[2]) if len(ex_res) > 2 else 0
                if ex_res[0]:
                    live_items.extend(ex_res[0])

    # Emergency FB Cookie Backup: ONLY fires if Cookie-Free engines returned < 3 posts and backup cooldown allows!
    if pg == 1 and len(live_items) < 3 and gql_configured and (not gql_active) and can_use_fb_cookie_backup():
        global _FB_BACKUP_LAST_TS
        _FB_BACKUP_LAST_TS = time.time()
        try:
            bk_its, bk_err = await fb_gql_module.search_fb_gql(
                query_clean, scope=sc, rajasthan_only=rajasthan_only, max_items=12, force=force,
                build_item_fn=build_item, parse_ts_fn=parse_timestamp,
                health_ok_fn=health_ok, health_fail_fn=health_fail,
                allow_backup=True,
            )
            if bk_its:
                live_items.extend(bk_its)
                engines_used.append(f"FB Cookie Backup ({len(bk_its)})")
            elif bk_err and not live_items:
                errors.append(bk_err)
        except Exception as e_bk:
            errors.append(f"FB Backup: {str(e_bk)[:90]}")

    if live_items:
        # Automatically expand truncated '...' Serper FB snippets into full post text via integrated crawler!
        try:
            expanded_n = await asyncio.wait_for(
                crawl_module.expand_truncated_posts(live_items, _sem_get, _sem_post, max_expand=3, enrich_fn=enrich_item),
                timeout=9.5,
            )
            if expanded_n > 0 and "Crawler Full-Text" not in engines_used:
                engines_used.append(f"Crawler Full-Text ({expanded_n})")
        except Exception:
            pass
        now_ing = time.time()
        fresh_to_ingest = [it for it in live_items if not it.get("ts_approx") and (now_ing - float(it.get("ts", 0))) <= 72 * 3600]
        if fresh_to_ingest:
            ingest_items(fresh_to_ingest)

    # Strictly enforce selected time window on ALL live FB results (GraphQL, Serper & Crawler) so old/undated posts NEVER sneak in!
    now_ts = time.time()
    max_age = _window_max_age_seconds(win)
    verified_live: List[Dict[str, Any]] = []
    for it in live_items:
        if max_age is not None:
            if it.get("ts_approx") or (now_ts - float(it.get("ts", 0))) > max_age:
                filtered_old += 1
                continue
        verified_live.append(it)

    # 0-credit visual photo + true timestamp enrichment on top 4 FB results missing an image
    need_img = [it for it in verified_live if not it.get("image_url") and it.get("url")][:4]
    if need_img:
        try:
            metas = await asyncio.wait_for(
                asyncio.gather(*(crawl_module.enrich_fb_visual_meta(it["url"], _sem_get) for it in need_img), return_exceptions=True),
                timeout=5.5,
            )
            for it, mt in zip(need_img, metas):
                if isinstance(mt, dict):
                    if mt.get("image_url"):
                        it["image_url"] = mt["image_url"]
                    if mt.get("post_ts") is not None and (it.get("ts_approx") or (float(it.get("ts", 0)) - float(mt["post_ts"])) > 6 * 3600):
                        it["ts"] = float(mt["post_ts"])
                        it["ts_approx"] = False
                        it["date_only"] = bool(mt.get("date_only", False))
                        enrich_item(it)
        except Exception:
            pass

    # Re-check max_age after HTML creation_time recovery
    pool: List[Dict[str, Any]] = []
    for it in verified_live:
        if max_age is not None and (it.get("ts_approx") or (now_ts - float(it.get("ts", 0))) > max_age):
            filtered_old += 1
            continue
        pool.append(it)
    stored_media = [m for b in DAY_STORES.values() for m in b["media"].values()]
    for it in list(MANUAL_STORE.values()) + stored_media:
        if it.get("source") not in ("FACEBOOK", "INSTAGRAM"):
            continue
        if max_age is not None and (it.get("ts_approx") or (now_ts - float(it.get("ts", 0))) > max_age):
            continue
        if matches_any_keyword(f"{it.get('text', '')} {it.get('author', '')}", [query_clean]):
            pool.append(it)
    if GSHEET_WEBHOOK_URL and len(pool) < 12:
        gs_fb = await gsheet_query_cached(q=query_clean, source="FACEBOOK", limit=50)
        for it in gs_fb:
            if max_age is not None and (it.get("ts_approx") or (now_ts - float(it.get("ts", 0))) > max_age):
                continue
            pool.append(it)

    seen_ids: Set[str] = set()
    seen_urls: Set[str] = set()
    final_items: List[Dict[str, Any]] = []
    _win_max_s = crawl_module._window_max_age_s(win)
    _now_fbs = time.time()
    for it in sorted(pool, key=lambda x: x.get("ts", 0), reverse=True):
        if it.get("ts_approx") and not it.get("manual") and it.get("fb_kind") != "clipped":
            filtered_old += 1
            continue
        if fb_gql_module.is_fb_page_description_junk(it.get("text", ""), it.get("url", "")) and not it.get("manual") and it.get("fb_kind") != "clipped":
            filtered_old += 1
            continue
        if _win_max_s is not None and (_now_fbs - float(it.get("ts", 0))) > _win_max_s and not it.get("manual"):
            filtered_old += 1
            continue
        u_norm = (it.get("url") or "").split("?")[0].lower()
        if it["id"] in seen_ids or (u_norm and u_norm in seen_urls):
            continue
        if sc == "groups" and "/groups/" not in u_norm and it.get("fb_sub") != "group":
            continue
        if sc == "reels" and it.get("fb_sub") != "reel" and not any(x in u_norm for x in ("/reel/", "/watch", "/videos/")):
            continue
        seen_ids.add(it["id"])
        if u_norm:
            seen_urls.add(u_norm)
        final_items.append(it)

    record_user_event(
        user["email"], "FB_SEARCH",
        f'q="{query_clean}" scope={sc} win={win} -> {len(final_items)} hits ({filtered_old} stale dropped)',
        ip=user["ip"], device=user["device"], actor_name=user["name"],
    )
    recent_filter_b64 = "eyJyZWNlbnRfcG9zdHM6MCI6IntcIm5hbWVcIjpcInJlY2VudF9wb3N0c1wiLFwiYXJnc1wiOlwiXCJ9In0%3D"
    fb_direct_url = f"https://www.facebook.com/search/posts/?q={urllib.parse.quote(query_clean + (' Rajasthan' if rajasthan_only else ''))}&filters={recent_filter_b64}"
    setup_hint = ""
    if not gql_configured and not serper_on and not sc_on:
        setup_hint = "Add FB_COOKIES_JSON (or FB_C_USER / FB_XS) or SERPER_API_KEY in Render Environment to enable live Facebook keyword search."

    return {
        "ok": True,
        "query": query_clean,
        "scope": sc,
        "window": win,
        "page": pg,
        "has_more": serper_on and pg < 3 and len(live_items) >= 6,
        "rajasthan_only": rajasthan_only,
        "count": len(final_items),
        "filtered_old": filtered_old,
        "serper_configured": serper_on if user.get("is_admin") else True,
        "scrapecreators_configured": sc_on if user.get("is_admin") else False,
        "engines_used": engines_used if user.get("is_admin") else [],
        "fb_direct_url": fb_direct_url,
        "setup_hint": setup_hint if user.get("is_admin") else "",
        "errors": errors if user.get("is_admin") else [],
        "items": final_items[:80],
    }


# ============================================================================
# 1-HOUR VISUAL FACEBOOK POLITICAL FEED (Major Rajasthan Political Activity + Photos)
# ============================================================================
FB_VISUAL_POL_TTL: int = 3600  # 1-hour refresh to keep FB cookies & credits super light!
FB_VISUAL_CURATED_PAGES: List[Dict[str, str]] = [
    {"slug": "RajCMO", "name": "CMO Rajasthan", "cat": "govt"},
    {"slug": "BhajanlalBjp", "name": "Bhajanlal Sharma", "cat": "bjp"},
    {"slug": "BJP4Rajasthan", "name": "BJP Rajasthan", "cat": "bjp"},
    {"slug": "KumariDiya", "name": "Diya Kumari", "cat": "bjp"},
    {"slug": "VasundharaBJP", "name": "Vasundhara Raje", "cat": "bjp"},
    {"slug": "DrKirodilalBJP", "name": "Dr. Kirodi Lal Meena", "cat": "bjp"},
    {"slug": "INCRajasthan", "name": "Rajasthan Pradesh Congress", "cat": "congress"},
    {"slug": "ashokgehlot51", "name": "Ashok Gehlot", "cat": "congress"},
    {"slug": "SachinPilot", "name": "Sachin Pilot", "cat": "congress"},
    {"slug": "GovindDotasra", "name": "Govind Singh Dotasra", "cat": "congress"},
    {"slug": "TikaRamJullyINC", "name": "Tikaram Jully", "cat": "congress"},
    {"slug": "hanumanbeniwal", "name": "Hanuman Beniwal (RLP)", "cat": "opposition"},
    {"slug": "ZeeRajasthanNews", "name": "Zee Rajasthan", "cat": "media"},
    {"slug": "FirstIndiaNewsRajasthan", "name": "First India News", "cat": "media"},
    {"slug": "dainikbhaskar", "name": "Dainik Bhaskar", "cat": "media"},
    {"slug": "rajasthanpatrika", "name": "Rajasthan Patrika", "cat": "media"},
]


def _classify_fb_pol_category(it: Dict[str, Any]) -> str:
    hay = f"{it.get('author', '')} {it.get('url', '')} {it.get('text', '')}".lower()
    if any(k in hay for k in ("rajcmo", "dipr", "cmo rajasthan", "मुख्यमंत्री कार्यालय", "rajasthan govt", "राजस्थान सरकार")):
        return "govt"
    if any(k in hay for k in ("zeerajasthan", "firstindia", "news18", "bhaskar", "patrika", "etvbharat", "abplive", "aajtak")):
        return "media"
    if any(k in hay for k in ("bjp", "bhajanlal", "diya kumari", "kumaridiya", "vasundhara", "kirodi", "bairwa", "dilawar", "madan rathore", "shekhawat", "भाजपा", "बीजेपी", "भजनलाल")):
        return "bjp"
    if any(k in hay for k in ("congress", "incrajasthan", "gehlot", "sachin pilot", "dotasra", "jully", "कांग्रेस", "गहलोत", "पायलट", "डोटासरा", "जूली")):
        return "congress"
    if any(k in hay for k in ("beniwal", "rlp", "roat", "bap", "ravindra bhati", "बेनीवाल", "रोत", "विपक्ष")):
        return "opposition"
    return "media"


@app.get("/api/fb/visual-political")
async def api_fb_visual_political(
    category: str = Query(default="all"),
    division: str = Query(default=""),
    force: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    """
    1-Hour Cached Visual Facebook Feed strictly for Major Rajasthan Political Activity.
    Returns genuine post photos (og:image / GraphQL media), exact post timestamps, and FB public embed links.
    """
    cat_f = (category or "all").strip().lower()
    if cat_f not in ("all", "govt", "bjp", "congress", "opposition", "media"):
        cat_f = "all"
    div_key = resolve_division_name(division)

    async def factory():
        now_t = time.time()
        gathered: List[Dict[str, Any]] = []

        # 1) Start with recent stored/clipped/live Facebook posts (last 7 days, verified date)
        for it in list(MANUAL_STORE.values()) + all_recent_media(now_t, hours_back=168):
            if it.get("source") == "FACEBOOK" and not it.get("is_ad"):
                if fb_gql_module.is_major_rajasthan_political_fb(it.get("text", ""), it.get("author", ""), it.get("url", "")):
                    gathered.append(dict(it))

        # 2) Run focused 1-hour major Rajasthan political FB discovery (GraphQL + Serper + Crawler)
        tasks: List[Awaitable[Any]] = []
        gql_on = bool(fb_gql_module.FGS_INSTALLED and fb_gql_module.get_fb_cookie_pool() and not is_fb_gql_paused())
        if gql_on:
            tasks.append(fb_gql_module.search_fb_gql(
                "Bhajanlal Sharma RajCMO Rajasthan BJP Congress", scope="posts", rajasthan_only=False,
                max_items=14, force=force, ttl_override=FB_VISUAL_POL_TTL,
                build_item_fn=build_item, parse_ts_fn=parse_timestamp,
                health_ok_fn=health_ok, health_fail_fn=health_fail,
            ))
        if get_serper_keys():
            tasks.append(_fb_search_serper_direct(
                "RajCMO OR BhajanlalBjp OR BJP4Rajasthan OR INCRajasthan OR ashokgehlot51 OR SachinPilot OR GovindDotasra",
                scope="posts", window="7d", rajasthan_only=True, force=force, page_num=1, hl_lang="en",
            ))
            tasks.append(_fb_search_serper_direct(
                "भजनलाल OR राजस्थान सरकार OR भाजपा राजस्थान OR कांग्रेस राजस्थान OR गहलोत OR पायलट OR डोटासरा",
                scope="posts", window="7d", rajasthan_only=True, force=force, page_num=1, hl_lang="hi",
            ))
            tasks.append(_fb_search_serper_direct(
                "ZeeRajasthanNews OR FirstIndiaNewsRajasthan OR dainikbhaskar OR rajasthanpatrika राजनीति",
                scope="posts", window="7d", rajasthan_only=True, force=force, page_num=1, hl_lang="hi",
            ))

        if tasks:
            res_list = await asyncio.gather(*tasks, return_exceptions=True)
            for res in res_list:
                if isinstance(res, tuple) and res[0]:
                    for it in res[0]:
                        if fb_gql_module.is_major_rajasthan_political_fb(it.get("text", ""), it.get("author", ""), it.get("url", "")):
                            gathered.append(dict(it))

        # 3) If still fewer than 10 major political FB posts, pull via date-verified Crawler Fallback
        if len(gathered) < 10:
            try:
                cr_pol, _ = await crawl_module.search_fb_via_crawler(
                    "Bhajanlal Sharma RajCMO BJP Congress Rajasthan",
                    _sem_get, _sem_post, scope="posts", rajasthan_only=True,
                    max_items=12, force=force, window="7d",
                    build_item_fn=build_item, enrich_fn=enrich_item,
                    health_ok_fn=health_ok, health_fail_fn=health_fail,
                )
                for it in cr_pol:
                    if fb_gql_module.is_major_rajasthan_political_fb(it.get("text", ""), it.get("author", ""), it.get("url", "")):
                        gathered.append(dict(it))
            except Exception:
                pass

        # Deduplicate & keep strictly verified recent (<= 14 days) major political posts
        seen_u: Set[str] = set()
        seen_id: Set[str] = set()
        clean_list: List[Dict[str, Any]] = []
        for it in sorted(gathered, key=lambda x: float(x.get("ts", 0)), reverse=True):
            if it.get("id") in HIDDEN_ITEM_IDS:
                continue
            u_norm = (it.get("url") or "").split("?")[0].lower()
            if it["id"] in seen_id or (u_norm and u_norm in seen_u):
                continue
            if it.get("ts_approx") or (now_t - float(it.get("ts", 0))) > 14 * 86400:
                continue
            seen_id.add(it["id"])
            if u_norm:
                seen_u.add(u_norm)
            it["pol_category"] = _classify_fb_pol_category(it)
            clean_list.append(it)
            if len(clean_list) >= 30:
                break

        # 4) Enrich top 12 visual posts with 0-credit og:image + full description + true post timestamp!
        to_enrich = [it for it in clean_list[:12] if it.get("url") and not it.get("image_url")]
        if to_enrich:
            try:
                metas = await asyncio.wait_for(
                    asyncio.gather(*(crawl_module.enrich_fb_visual_meta(it["url"], _sem_get) for it in to_enrich), return_exceptions=True),
                    timeout=8.5,
                )
                for it, mt in zip(to_enrich, metas):
                    if isinstance(mt, dict):
                        if mt.get("image_url"):
                            it["image_url"] = mt["image_url"]
                        if mt.get("desc") and len(mt["desc"]) > len(it.get("text") or "") + 30:
                            it["text"] = mt["desc"][:1400]
                            enrich_item(it)
                        if mt.get("post_ts") is not None and (it.get("ts_approx") or (float(it.get("ts", 0)) - float(mt["post_ts"])) > 6 * 3600):
                            it["ts"] = float(mt["post_ts"])
                            it["ts_approx"] = False
                            it["date_only"] = bool(mt.get("date_only", False))
                            enrich_item(it)
            except Exception:
                pass

        # Sort: photo-verified & latest first
        clean_list.sort(key=lambda x: (1 if x.get("image_url") else 0, float(x.get("ts", 0))), reverse=True)
        if clean_list:
            ingest_items(clean_list[:20])
        return {
            "updated_ts": time.time(),
            "updated_at": datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST"),
            "next_refresh_ist": datetime.fromtimestamp(time.time() + FB_VISUAL_POL_TTL, tz=IST).strftime("%I:%M %p IST"),
            "refresh_interval_min": 60,
            "items": clean_list,
        }

    bundle = await swr("fb:visual_political_1h", FB_VISUAL_POL_TTL, factory, force=force, min_gap=180)
    all_pol = [it for it in (bundle.get("items") or []) if it.get("id") not in HIDDEN_ITEM_IDS]
    if div_key:
        all_pol = [it for it in all_pol if item_matches_division(it, div_key)]

    cat_counts = {"all": len(all_pol), "govt": 0, "bjp": 0, "congress": 0, "opposition": 0, "media": 0}
    for it in all_pol:
        ck = it.get("pol_category") or _classify_fb_pol_category(it)
        if ck in cat_counts:
            cat_counts[ck] += 1

    filtered = all_pol if cat_f == "all" else [it for it in all_pol if (it.get("pol_category") or _classify_fb_pol_category(it)) == cat_f]
    return {
        "ok": True,
        "updated_at": bundle.get("updated_at", ""),
        "next_refresh_ist": bundle.get("next_refresh_ist", ""),
        "refresh_interval_min": 60,
        "cookie_free_mode": is_fb_gql_paused() if user.get("is_admin") else False,
        "category": cat_f,
        "division": div_key,
        "counts": cat_counts,
        "count": len(filtered),
        "curated_pages": FB_VISUAL_CURATED_PAGES,
        "items": filtered[:30],
    }


# ============================================================================
# SMART 4-PROVIDER AI ROUTER (GROQ + GEMINI + CLOUDFLARE WORKERS AI + OPENROUTER)
# + CIRCUIT BREAKER + KEY ROTATION + LOAD BALANCING + AI BRAIN + HEATMAP
# ============================================================================
GROQ_KEY_TURN: int = 0
AI_CALLS_SESSION: int = 0
AI_PROVIDERS_ALL = ("groq", "gemini", "cloudflare", "nvidia", "openrouter")
AI_PROVIDER_LABELS = {
    "groq": "Groq AI",
    "gemini": "Google Gemini",
    "cloudflare": "Cloudflare Workers AI",
    "nvidia": "NVIDIA NIM",
    "openrouter": "OpenRouter",
}
AI_DEFAULT_ORDER_FAST = ["groq", "cloudflare", "gemini", "nvidia", "openrouter"]
AI_DEFAULT_ORDER_SMART = ["groq", "gemini", "nvidia", "cloudflare", "openrouter"]
AI_RR_TURN: Dict[str, int] = {"fast": 0, "smart": 0}
AI_KEY_TURN: Dict[str, int] = {"groq": 0, "gemini": 0, "cloudflare": 0, "nvidia": 0, "openrouter": 0}
AI_KEY_COOLDOWN: Dict[str, float] = {}  # "{provider}:{key_idx}" -> epoch ts
AI_PROVIDER_STATS: Dict[str, Dict[str, Any]] = {}
_WORKING_AI_MODELS: Dict[str, str] = {}  # "{provider}:{tier}" -> last known working model
AI_LAST_ACTIVE: Dict[str, Any] = {"provider": "", "label": "", "model": "", "latency_ms": 0, "ts": 0.0, "feature": ""}
AI_RECENT_TRACES: List[Dict[str, Any]] = []  # last 30 calls with full provider failover trace
_CF_ACCOUNT_ID_CACHE: str = ""
_CF_ACCOUNT_FAIL_UNTIL: float = 0.0


def _effective_ai_mode() -> str:
    m = str(AUTH_SETTINGS.get("ai_smart_mode") or AI_SMART_MODE or "balanced").strip().lower()
    return m if m in ("balanced", "failover") else "balanced"


def _load_key_pool(base_env: str, max_n: int = 6) -> List[str]:
    """Loads API keys from BASE, BASE_S/BASES, BASE_2..BASE_N (supports comma/semicolon/newline lists)."""
    keys: List[str] = []
    names = [base_env, f"{base_env}S"] + [f"{base_env}_{i}" for i in range(2, max_n + 1)]
    for name in names:
        raw = os.getenv(name, "").strip()
        if not raw:
            continue
        for tok in re.split(r"[,;\n]+", raw):
            k = tok.strip().strip('"').strip("'")
            if k and k not in keys:
                keys.append(k)
    return keys


def get_groq_keys() -> List[str]:
    return _load_key_pool("GROQ_API_KEY", 6)


def get_gemini_keys() -> List[str]:
    return _load_key_pool("GEMINI_API_KEY", 6)


def get_nvidia_keys() -> List[str]:
    keys: List[str] = []
    for base in ("NVIDIA_API_KEY", "NVIDIA_NIM_API_KEY", "NVAPI_KEY"):
        for k in _load_key_pool(base, 6):
            if k not in keys:
                keys.append(k)
    return keys


def get_openrouter_keys() -> List[str]:
    raw_keys = _load_key_pool("OPENROUTER_API_KEY", 4)
    cleaned: List[str] = []
    for k in raw_keys:
        kc = re.sub(r"^bearer\s+", "", k.strip(), flags=re.I).strip()
        if kc and kc not in cleaned:
            cleaned.append(kc)
    return cleaned


def get_cloudflare_auths() -> List[Dict[str, Any]]:
    """
    Prefers scoped Cloudflare API Token(s) (safer: Workers AI only).
    Falls back to Global API Key + Email only if configured.
    """
    auths: List[Dict[str, Any]] = []
    toks: List[str] = []
    for name in ("CLOUDFLARE_API_TOKEN", "CF_API_TOKEN", "CLOUDFLARE_API_TOKENS", "CLOUDFLARE_API_TOKEN_2", "CLOUDFLARE_API_TOKEN_3"):
        raw = os.getenv(name, "").strip()
        if not raw:
            continue
        for t in re.split(r"[,;\n]+", raw):
            tc = t.strip().strip('"').strip("'")
            if tc and tc not in toks:
                toks.append(tc)
    for tok in toks:
        auths.append({
            "mode": "token",
            "label": "API Token",
            "headers": {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
        })
    gkey = CLOUDFLARE_GLOBAL_API_KEY
    email = CLOUDFLARE_EMAIL
    if gkey and email:
        auths.append({
            "mode": "global_key",
            "label": "Global API Key",
            "headers": {"X-Auth-Email": email, "X-Auth-Key": gkey, "Content-Type": "application/json"},
        })
    return auths


def _cf_account_id_sync() -> str:
    return (CLOUDFLARE_ACCOUNT_ID or _CF_ACCOUNT_ID_CACHE).strip()


async def _resolve_cf_account_id(auth: Dict[str, Any]) -> Tuple[str, str]:
    """Returns (account_id, err). Uses CLOUDFLARE_ACCOUNT_ID directly; auto-discovers once via /accounts if omitted."""
    global _CF_ACCOUNT_ID_CACHE, _CF_ACCOUNT_FAIL_UNTIL
    acc = _cf_account_id_sync()
    if acc:
        return acc, ""
    now = time.time()
    if _CF_ACCOUNT_FAIL_UNTIL > now:
        return "", "CLOUDFLARE_ACCOUNT_ID not set (auto-lookup cooling down)"
    try:
        r = await _sem_get(
            "https://api.cloudflare.com/client/v4/accounts",
            kind="http",
            headers=auth["headers"],
            params={"per_page": 1},
            timeout=10,
        )
        if r.status_code == 200:
            data = _json_loads(r.content)
            rows = data.get("result") or []
            if rows and isinstance(rows[0], dict) and rows[0].get("id"):
                _CF_ACCOUNT_ID_CACHE = str(rows[0]["id"]).strip()
                log.info("Cloudflare Account ID auto-discovered successfully.")
                return _CF_ACCOUNT_ID_CACHE, ""
        _CF_ACCOUNT_FAIL_UNTIL = now + 300
        return "", f"CLOUDFLARE_ACCOUNT_ID missing & /accounts lookup returned HTTP {r.status_code}"
    except Exception as e:
        _CF_ACCOUNT_FAIL_UNTIL = now + 300
        return "", f"CLOUDFLARE_ACCOUNT_ID missing ({str(e)[:80]})"


def _provider_stat(prov: str) -> Dict[str, Any]:
    return AI_PROVIDER_STATS.setdefault(prov, {
        "provider": prov,
        "label": AI_PROVIDER_LABELS.get(prov, prov.title()),
        "status": "IDLE",
        "calls_ok": 0,
        "calls_fail": 0,
        "rate_limits": 0,
        "avg_latency_ms": 0,
        "last_used": 0.0,
        "last_ok": 0.0,
        "last_model": "",
        "last_err": "",
        "cooldown_until": 0.0,
        "cooldown_reason": "",
    })


def _parse_retry_after(resp: Any, default_s: int) -> int:
    try:
        raw = resp.headers.get("retry-after") or resp.headers.get("Retry-After")
        if raw and str(raw).strip().isdigit():
            return max(30, min(1800, int(str(raw).strip())))
    except Exception:
        pass
    return default_s


def _classify_ai_cooldown(status_code: int, err_text: str, resp: Any = None) -> Tuple[int, str, bool]:
    low = (err_text or "").lower()
    if status_code == 429 or "rate limit" in low or "quota" in low or "resource_exhausted" in low or "too many requests" in low:
        return _parse_retry_after(resp, 180), "Rate limit / quota (auto-retry)", True
    if status_code == 402 or "insufficient" in low or "billing" in low or "credits" in low:
        return 3600, "Credits / billing exhausted", True
    if status_code in (401, 403):
        return 1800, "Auth / permission denied", False
    if status_code in (400, 404):
        return 300, "Bad model or request payload", False
    return 60, "Temporary error / timeout", False


def _mark_ai_ok(prov: str, model: str, latency_ms: int, key_idx: Optional[int] = None, tier: str = ""):
    now = time.time()
    st = _provider_stat(prov)
    st["status"] = "ACTIVE"
    st["calls_ok"] = int(st.get("calls_ok", 0)) + 1
    st["last_used"] = now
    st["last_ok"] = now
    st["last_model"] = model
    st["last_err"] = ""
    st["cooldown_until"] = 0.0
    st["cooldown_reason"] = ""
    prev_lat = int(st.get("avg_latency_ms", 0) or 0)
    st["avg_latency_ms"] = latency_ms if prev_lat == 0 else int(round(prev_lat * 0.7 + latency_ms * 0.3))
    if key_idx is not None:
        AI_KEY_COOLDOWN.pop(f"{prov}:{key_idx}", None)
    if tier and model:
        _WORKING_AI_MODELS[f"{prov}:{tier}"] = model
    AI_LAST_ACTIVE.update({
        "provider": prov,
        "label": AI_PROVIDER_LABELS.get(prov, prov.title()),
        "model": model,
        "latency_ms": latency_ms,
        "ts": now,
    })


def _mark_ai_key_fail(prov: str, key_idx: int, cd_s: int):
    AI_KEY_COOLDOWN[f"{prov}:{key_idx}"] = time.time() + max(15, cd_s)


def _mark_ai_provider_fail(prov: str, err: str, cd_s: int, reason: str, is_rl: bool = False):
    now = time.time()
    st = _provider_stat(prov)
    st["status"] = "COOLDOWN"
    st["calls_fail"] = int(st.get("calls_fail", 0)) + 1
    if is_rl:
        st["rate_limits"] = int(st.get("rate_limits", 0)) + 1
    st["last_used"] = now
    st["last_err"] = (err or "")[:180]
    st["cooldown_until"] = now + max(15, cd_s)
    st["cooldown_reason"] = reason
    health_fail(AI_PROVIDER_LABELS.get(prov, prov), err[:140])


def reset_all_ai_cooldowns():
    global _CF_ACCOUNT_FAIL_UNTIL
    _CF_ACCOUNT_FAIL_UNTIL = 0.0
    _DISCOVERED_MODELS.clear()
    _WORKING_AI_MODELS.clear()
    AI_KEY_COOLDOWN.clear()
    for st in AI_PROVIDER_STATS.values():
        st["cooldown_until"] = 0.0
        st["cooldown_reason"] = ""
        if st.get("status") == "COOLDOWN":
            st["status"] = "IDLE"


def _provider_configured(prov: str) -> bool:
    if prov == "groq":
        return bool(get_groq_keys())
    if prov == "gemini":
        return bool(get_gemini_keys())
    if prov == "cloudflare":
        return bool(get_cloudflare_auths())
    if prov == "nvidia":
        return bool(get_nvidia_keys())
    if prov == "openrouter":
        return bool(get_openrouter_keys())
    return False


def _get_ai_route_order(tier: str, prefer_fastest: bool = True) -> List[str]:
    base = list(AI_PROVIDER_ORDER) if AI_PROVIDER_ORDER else list(AI_DEFAULT_ORDER_FAST if tier == "fast" else AI_DEFAULT_ORDER_SMART)
    for p in AI_PROVIDERS_ALL:
        if p not in base:
            base.append(p)
    configured = [p for p in base if _provider_configured(p)]
    if not configured:
        return []
    now = time.time()
    healthy = [p for p in configured if float(_provider_stat(p).get("cooldown_until", 0.0)) <= now]
    cooling = sorted(
        [p for p in configured if p not in healthy],
        key=lambda p: float(_provider_stat(p).get("cooldown_until", 0.0)),
    )
    tkey = "fast" if tier == "fast" else "smart"
    turn = AI_RR_TURN.get(tkey, 0)
    AI_RR_TURN[tkey] = turn + 1
    return ai_router_config.order_providers_by_speed(
        healthy=healthy,
        cooling=cooling,
        provider_stats=AI_PROVIDER_STATS,
        mode=_effective_ai_mode(),
        rr_turn=turn,
        prefer_fastest=prefer_fastest,
    )


def get_ai_providers_status() -> Dict[str, Any]:
    g_keys = get_groq_keys()
    gem_keys = get_gemini_keys()
    cf_auths = get_cloudflare_auths()
    nv_keys = get_nvidia_keys()
    or_keys = get_openrouter_keys()
    now = time.time()
    order_fast = list(AI_PROVIDER_ORDER) if AI_PROVIDER_ORDER else list(AI_DEFAULT_ORDER_FAST)
    order_smart = list(AI_PROVIDER_ORDER) if AI_PROVIDER_ORDER else list(AI_DEFAULT_ORDER_SMART)
    for p in AI_PROVIDERS_ALL:
        if p not in order_fast:
            order_fast.append(p)
        if p not in order_smart:
            order_smart.append(p)

    health_rows: List[Dict[str, Any]] = []
    for p in AI_PROVIDERS_ALL:
        conf = _provider_configured(p)
        st = _provider_stat(p)
        cd_rem = max(0, int(float(st.get("cooldown_until", 0.0)) - now))
        eff_status = "NOT_SET" if not conf else ("COOLDOWN" if cd_rem > 0 else ("ACTIVE" if st.get("calls_ok", 0) > 0 else "READY"))
        if p == "groq":
            auth_info = f"{len(g_keys)} key(s)" if g_keys else "Missing GROQ_API_KEY"
            models_info = f"{GROQ_MODEL_FAST} / {GROQ_MODEL_SMART}"
        elif p == "gemini":
            auth_info = f"{len(gem_keys)} key(s)" if gem_keys else "Missing GEMINI_API_KEY"
            models_info = f"{GEMINI_MODEL_FAST}" if GEMINI_MODEL_FAST == GEMINI_MODEL else f"{GEMINI_MODEL_FAST} / {GEMINI_MODEL}"
        elif p == "cloudflare":
            modes = [a["label"] for a in cf_auths]
            acc_tag = "Acct OK" if _cf_account_id_sync() else "Auto-lookup Acct"
            if CLOUDFLARE_GLOBAL_API_KEY and not CLOUDFLARE_EMAIL and not cf_auths:
                auth_info = "Missing CLOUDFLARE_EMAIL"
            elif modes:
                auth_info = f"{' + '.join(modes)} ({acc_tag})"
            else:
                auth_info = "Missing CLOUDFLARE_API_TOKEN"
            models_info = f"{CLOUDFLARE_MODEL_FAST} / {CLOUDFLARE_MODEL_SMART}"
        elif p == "nvidia":
            auth_info = f"{len(nv_keys)} key(s)" if nv_keys else "Missing NVIDIA_API_KEY"
            if NVIDIA_MODEL_FAST or NVIDIA_MODEL_SMART:
                models_info = f"{NVIDIA_MODEL_FAST or 'auto'} / {NVIDIA_MODEL_SMART or 'auto'}"
            else:
                models_info = "auto-discover (/v1/models)"
        else:
            auth_info = f"{len(or_keys)} key(s)" if or_keys else "Missing OPENROUTER_API_KEY"
            models_info = OPENROUTER_MODEL
        health_rows.append({
            "provider": p,
            "label": AI_PROVIDER_LABELS[p],
            "configured": conf,
            "status": eff_status,
            "auth_info": auth_info,
            "models": models_info,
            "cooldown_remaining_s": cd_rem,
            "cooldown_reason": st.get("cooldown_reason", "") if cd_rem > 0 else "",
            "calls_ok": int(st.get("calls_ok", 0)),
            "calls_fail": int(st.get("calls_fail", 0)),
            "rate_limits": int(st.get("rate_limits", 0)),
            "avg_latency_ms": int(st.get("avg_latency_ms", 0)),
            "last_model": st.get("last_model", ""),
            "last_ok_ist": _fmt_ist(st.get("last_ok", 0)),
            "last_err": st.get("last_err", ""),
        })

    return {
        "groq_ready": bool(g_keys),
        "groq_keys_count": len(g_keys),
        "groq_fast_model": GROQ_MODEL_FAST,
        "groq_smart_model": GROQ_MODEL_SMART,
        "gemini_ready": bool(gem_keys),
        "gemini_keys_count": len(gem_keys),
        "cloudflare_ready": bool(cf_auths),
        "cloudflare_auth_modes": [a["mode"] for a in cf_auths],
        "cloudflare_account_id_set": bool(_cf_account_id_sync()),
        "cloudflare_email_missing": bool(CLOUDFLARE_GLOBAL_API_KEY and not CLOUDFLARE_EMAIL),
        "cloudflare_fast_model": CLOUDFLARE_MODEL_FAST,
        "cloudflare_smart_model": CLOUDFLARE_MODEL_SMART,
        "nvidia_ready": bool(nv_keys),
        "nvidia_keys_count": len(nv_keys),
        "nvidia_fast_model": NVIDIA_MODEL_FAST or "auto",
        "nvidia_smart_model": NVIDIA_MODEL_SMART or "auto",
        "openrouter_ready": bool(or_keys),
        "openrouter_keys_count": len(or_keys),
        "any_ready": bool(g_keys or gem_keys or cf_auths or nv_keys or or_keys),
        "configured_count": sum(1 for r in health_rows if r["configured"]),
        "ready_count": sum(1 for r in health_rows if r["status"] in ("ACTIVE", "READY")),
        "failed_count": sum(1 for r in health_rows if r["status"] == "COOLDOWN"),
        "active_provider": AI_LAST_ACTIVE.get("provider", ""),
        "active_label": AI_LAST_ACTIVE.get("label", ""),
        "active_model": AI_LAST_ACTIVE.get("model", ""),
        "active_latency_ms": int(AI_LAST_ACTIVE.get("latency_ms", 0)),
        "active_at_ist": _fmt_ist(AI_LAST_ACTIVE.get("ts", 0)),
        "smart_mode": _effective_ai_mode(),
        "provider_order_fast": order_fast,
        "provider_order_smart": order_smart,
        "providers_health": health_rows,
        "shared_cache": AI_SHARED_CACHE.stats(),
        "recent_traces": list(reversed(AI_RECENT_TRACES[-18:])),
        "calls_session": AI_CALLS_SESSION,
        "default_daily_limit": DEFAULT_AI_DAILY_LIMIT,
        "github_autopush_ready": bool(GITHUB_TOKEN and GITHUB_REPO),
    }


def _user_ai_quota_info(em: str) -> Dict[str, Any]:
    eml = (em or "").strip().lower()
    u = USERS_DB.get(eml) or {}
    today = datetime.now(IST).strftime("%Y-%m-%d")
    limit = int(u.get("ai_daily_limit", DEFAULT_AI_DAILY_LIMIT))
    usage_map = u.get("ai_usage_by_day") or {}
    used = int(usage_map.get(today, 0))
    any_ai = bool(get_groq_keys() or get_gemini_keys() or get_cloudflare_auths() or get_nvidia_keys() or get_openrouter_keys())
    if is_super_admin_email(eml):
        return {"limit": 9999, "used": used, "remaining": 9999, "is_unlimited": True, "ai_ready": any_ai}
    return {"limit": limit, "used": used, "remaining": max(0, limit - used), "is_unlimited": False, "ai_ready": any_ai}


def _consume_ai_quota(em: str) -> Dict[str, Any]:
    eml = (em or "").strip().lower()
    q = _user_ai_quota_info(eml)
    if not q["is_unlimited"] and q["limit"] <= 0:
        raise HTTPException(403, "AI access is currently disabled for your account. Please contact your administrator.")
    if not q["is_unlimited"] and q["used"] >= q["limit"]:
        raise HTTPException(429, f"Your daily AI quota ({q['limit']} requests/day) has been reached. Please contact your administrator or use Instant Archive Search.")
    today = datetime.now(IST).strftime("%Y-%m-%d")
    u = USERS_DB.get(eml)
    if u is not None:
        um = u.setdefault("ai_usage_by_day", {})
        um[today] = int(um.get(today, 0)) + 1
        if len(um) > 10:
            for old_d in sorted(um.keys())[:len(um) - 10]:
                um.pop(old_d, None)
        mark_auth_dirty(urgent=False)
    return _user_ai_quota_info(eml)


def _refund_ai_quota(em: str) -> Dict[str, Any]:
    eml = (em or "").strip().lower()
    today = datetime.now(IST).strftime("%Y-%m-%d")
    u = USERS_DB.get(eml)
    if u is not None:
        um = u.get("ai_usage_by_day") or {}
        if int(um.get(today, 0)) > 0:
            um[today] = int(um[today]) - 1
    return _user_ai_quota_info(eml)


async def _consume_ai_quota_atomic(em: str) -> Dict[str, Any]:
    """Atomic Upstash Redis daily AI quota enforcement (race-condition & multi-worker safe)."""
    eml = (em or "").strip().lower()
    q = _user_ai_quota_info(eml)
    if q["is_unlimited"]:
        return q
    if q["limit"] <= 0:
        raise HTTPException(403, "AI access is currently disabled for your account. Please contact your administrator.")
    today = datetime.now(IST).strftime("%Y-%m-%d")
    qkey = f"{OS_QUOTA_PREFIX}{eml}:{today}"
    new_cnt = await INTEL_OS_STORE.atomic_incr_window(qkey, 90000, amount=1)
    if new_cnt > q["limit"]:
        await INTEL_OS_STORE.atomic_decr_floor(qkey)
        raise HTTPException(429, f"Your daily AI quota ({q['limit']} requests/day) has been reached. Please contact your administrator or use Instant Archive Search.")
    u = USERS_DB.get(eml)
    if u is not None:
        um = u.setdefault("ai_usage_by_day", {})
        um[today] = max(int(um.get(today, 0)) + 1, int(new_cnt))
        if len(um) > 10:
            for old_d in sorted(um.keys())[:len(um) - 10]:
                um.pop(old_d, None)
        mark_auth_dirty(urgent=False)
    return _user_ai_quota_info(eml)


async def _refund_ai_quota_atomic(em: str) -> Dict[str, Any]:
    eml = (em or "").strip().lower()
    today = datetime.now(IST).strftime("%Y-%m-%d")
    await INTEL_OS_STORE.atomic_decr_floor(f"{OS_QUOTA_PREFIX}{eml}:{today}")
    return _refund_ai_quota(eml)


def _public_provider_label(provider: str, is_admin: bool, fallback: bool = False) -> str:
    if is_admin:
        return provider
    return "CIU Archive Intelligence" if fallback else "CIU Intelligence Engine"


def _build_ai_brain_context(max_tokens_n: int = 24, max_fb: int = 8) -> str:
    """Feeds CIU Watch AI Brain (LEARNED_LEXICON + recent team overrides) directly into AI prompts."""
    lines: List[str] = []
    if LEARNED_LEXICON:
        ranked = sorted(
            [(k, v) for k, v in LEARNED_LEXICON.items() if int(v.get("samples", 0)) > 0],
            key=lambda kv: (int(kv[1].get("samples", 0)), float(kv[1].get("positive", 0)) + float(kv[1].get("negative", 0))),
            reverse=True,
        )[:max_tokens_n]
        if ranked:
            tok_str = ", ".join(
                f"{k} (+{v.get('positive',0)}/-{v.get('negative',0)}/o{v.get('neutral',0)})"
                for k, v in ranked
            )
            lines.append("Learned AI Brain Keyword Weights: " + tok_str)
    if FEEDBACK_LOG:
        recent_fb = [
            f"[{f.get('from','')}->{f.get('to','')}] {f.get('snippet','')[:90]}"
            for f in reversed(FEEDBACK_LOG[-max_fb:])
            if not f.get("flagged")
        ]
        if recent_fb:
            lines.append("Recent Confirmed Team Corrections:\n" + "\n".join("- " + x for x in recent_fb))
    return "\n".join(lines) if lines else "No custom AI Brain overrides yet."


# Cached auto-discovered models (prevents 404 loops whenever Groq/Gemini retire a model slug!)
_DISCOVERED_MODELS: Dict[str, Tuple[float, List[str]]] = {}


def _dedup_models(seq: List[str]) -> List[str]:
    out: List[str] = []
    for m in seq:
        ms = (m or "").strip()
        if ms and ms not in out:
            out.append(ms)
    return out


def _fmt_exc(e: Exception) -> str:
    msg = str(e).strip()
    name = type(e).__name__
    return f"{name}: {msg[:110]}" if msg else name


async def _discover_groq_models(api_key: str) -> List[str]:
    ent = _DISCOVERED_MODELS.get("groq")
    if ent and (time.time() - ent[0]) < 21600:
        return ent[1]
    try:
        r = await _sem_get(
            "https://api.groq.com/openai/v1/models", kind="http",
            headers={"Authorization": f"Bearer {api_key}"}, timeout=10,
        )
        if r.status_code == 200:
            rows = (_json_loads(r.content) or {}).get("data") or []
            skip = ("whisper", "guard", "safeguard", "tts", "orpheus", "embed", "rerank", "vision", "audio")
            cands = [
                str(x.get("id", "")).strip()
                for x in rows
                if isinstance(x, dict) and x.get("active", True) and x.get("id")
                and not any(s in str(x["id"]).lower() for s in skip)
            ]
            # Prefer gpt-oss / qwen / llama chat models
            cands.sort(key=lambda m: (0 if "gpt-oss" in m else (1 if "qwen" in m else (2 if "llama" in m else 3)), m))
            _DISCOVERED_MODELS["groq"] = (time.time(), cands[:8])
            return cands[:8]
    except Exception as e:
        log.debug("Groq model discovery skip: %s", e)
    return []


async def _discover_gemini_models(api_key: str) -> List[str]:
    ent = _DISCOVERED_MODELS.get("gemini")
    if ent and (time.time() - ent[0]) < 21600:
        return ent[1]
    try:
        url = f"https://generativelanguage.googleapis.com/v1beta/models?key={urllib.parse.quote(api_key)}"
        r = await _sem_get(url, kind="http", timeout=10)
        if r.status_code == 200:
            rows = (_json_loads(r.content) or {}).get("models") or []
            cands: List[str] = []
            for x in rows:
                if not isinstance(x, dict):
                    continue
                methods = x.get("supportedGenerationMethods") or []
                if "generateContent" not in methods:
                    continue
                name = str(x.get("name") or "").replace("models/", "").strip()
                low = name.lower()
                if not name or "gemini" not in low:
                    continue
                if any(bad in low for bad in ("embedding", "imagen", "veo", "aqa", "tts", "audio", "robotics", "computer-use")):
                    continue
                cands.append(name)
            # Prefer newer 3.x flash/lite over legacy 2.5
            def _rank(m: str):
                ml = m.lower()
                is_3 = 0 if ("gemini-3" in ml or "gemini-4" in ml) else (1 if "flash-lite" in ml else 2)
                is_flash = 0 if "flash" in ml else 1
                return (is_3, is_flash, m)
            cands.sort(key=_rank)
            _DISCOVERED_MODELS["gemini"] = (time.time(), cands[:8])
            return cands[:8]
    except Exception as e:
        log.debug("Gemini model discovery skip: %s", e)
    return []


async def _try_groq(system_prompt: str, user_prompt: str, tier: str, max_tokens: int, json_mode: bool) -> Tuple[Optional[str], str, str]:
    global GROQ_KEY_TURN
    g_keys = get_groq_keys()
    if not g_keys:
        return None, "", "GROQ_API_KEY not set"
    sticky = _WORKING_AI_MODELS.get(f"groq:{tier}", "")
    base_models = (
        [sticky, GROQ_MODEL_FAST, "llama-3.1-8b-instant", "llama-3.3-70b-versatile", "openai/gpt-oss-20b", "qwen/qwen3-32b"]
        if tier == "fast"
        else [sticky, GROQ_MODEL_SMART, "llama-3.3-70b-versatile", "llama-3.1-8b-instant", "openai/gpt-oss-120b", "qwen/qwen3-32b"]
    )
    models = _dedup_models(base_models)
    n = len(g_keys)
    now = time.time()
    tried = 0
    last_err, last_cd, last_reason, last_rl = "", 60, "Temporary error", False
    start_turn = AI_KEY_TURN.get("groq", 0)
    discovered_done = False

    for step in range(n):
        idx = (start_turn + step) % n
        if AI_KEY_COOLDOWN.get(f"groq:{idx}", 0.0) > now and step < n - 1:
            continue
        tried += 1
        api_key = g_keys[idx]
        m_list = list(models)
        m_i = 0
        while m_i < len(m_list):
            model = m_list[m_i]
            m_i += 1
            payload: Dict[str, Any] = {
                "model": model,
                "temperature": 0.15 if json_mode else 0.25,
                "max_tokens": max_tokens,
                "messages": [
                    {"role": "system", "content": system_prompt[:3500]},
                    {"role": "user", "content": user_prompt[:9000]},
                ],
            }
            if json_mode:
                payload["response_format"] = {"type": "json_object"}
            t0 = time.monotonic()
            try:
                r = await _sem_post(
                    "https://api.groq.com/openai/v1/chat/completions",
                    kind="http",
                    headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                    json=payload,
                    timeout=ai_router_config.PROVIDER_TIMEOUTS.get("groq", 12),
                )
                if r.status_code == 400 and json_mode:
                    payload.pop("response_format", None)
                    r = await _sem_post(
                        "https://api.groq.com/openai/v1/chat/completions",
                        kind="http",
                        headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                        json=payload,
                        timeout=ai_router_config.PROVIDER_TIMEOUTS.get("groq", 12),
                    )
                if r.status_code == 200:
                    data = _json_loads(r.content)
                    msg = ((data.get("choices") or [{}])[0].get("message") or {})
                    txt = str(msg.get("content") or "").strip()
                    if "<think>" in txt:
                        txt = re.sub(r"<think>.*?(?:</think>|$)", "", txt, flags=re.S).strip()
                    if txt:
                        lat = int((time.monotonic() - t0) * 1000)
                        GROQ_KEY_TURN = (idx + 1) % n
                        AI_KEY_TURN["groq"] = (idx + 1) % n
                        _mark_ai_ok("groq", model, lat, key_idx=idx, tier=tier)
                        health_ok("Groq AI", int(AI_PROVIDER_STATS["groq"]["calls_ok"]))
                        return txt, f"Groq ({model})", ""
                    last_err, last_cd, last_reason, last_rl = f"Groq ({model}) returned empty content", 45, "Empty model reply", False
                    if m_i < len(m_list):
                        continue
                    break
                err_s = f"Groq ({model}) HTTP {r.status_code}: {r.text[:140]}"
                cd_s, reason, is_rl = _classify_ai_cooldown(r.status_code, r.text, r)
                last_err, last_cd, last_reason, last_rl = err_s, cd_s, reason, is_rl
                log.warning("Groq key #%d fail: %s", idx + 1, err_s)
                low_t = r.text.lower()
                if r.status_code in (404, 410) or "model_not_found" in low_t or "does not exist" in low_t or "decommissioned" in low_t:
                    if not discovered_done:
                        discovered_done = True
                        for dm in await _discover_groq_models(api_key):
                            if dm not in m_list:
                                m_list.append(dm)
                    continue
                if r.status_code in (429, 500, 502, 503) and m_i < len(m_list):
                    continue
                _mark_ai_key_fail("groq", idx, cd_s)
                break
            except Exception as e:
                last_err, last_cd, last_reason, last_rl = f"Groq err: {_fmt_exc(e)}", 60, "Timeout / network error", False
                _mark_ai_key_fail("groq", idx, 60)
                break
    if tried > 0 and last_err:
        _mark_ai_provider_fail("groq", last_err, last_cd, last_reason, is_rl=last_rl)
    return None, "", last_err or "All Groq keys cooling down"


async def _try_gemini(system_prompt: str, user_prompt: str, tier: str, max_tokens: int, json_mode: bool, enable_grounding: bool = False) -> Tuple[Optional[str], str, str]:
    keys = get_gemini_keys()
    if not keys:
        return None, "", "GEMINI_API_KEY not set"
    sticky = _WORKING_AI_MODELS.get(f"gemini:{tier}", "")
    base_models = (
        [sticky, GEMINI_MODEL_FAST, "gemini-2.5-flash-lite", "gemini-2.5-flash", "gemini-2.0-flash"]
        if tier == "fast"
        else [sticky, GEMINI_MODEL, "gemini-2.5-flash", "gemini-2.5-flash-lite", "gemini-2.0-flash"]
    )
    models = _dedup_models(base_models)
    n = len(keys)
    now = time.time()
    tried = 0
    last_err, last_cd, last_reason, last_rl = "", 60, "Temporary error", False
    start_turn = AI_KEY_TURN.get("gemini", 0)
    discovered_done = False

    for step in range(n):
        idx = (start_turn + step) % n
        if AI_KEY_COOLDOWN.get(f"gemini:{idx}", 0.0) > now and step < n - 1:
            continue
        tried += 1
        api_key = keys[idx]
        m_list = list(models)
        m_i = 0
        while m_i < len(m_list):
            model = m_list[m_i]
            m_i += 1
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={urllib.parse.quote(api_key)}"
            eff_out_toks = max(max_tokens, 2048) if (json_mode or "gemini-2.5" in model or "gemini-3" in model) else max_tokens
            gen_cfg: Dict[str, Any] = {"temperature": 0.15 if json_mode else 0.25, "maxOutputTokens": eff_out_toks}
            if json_mode and not enable_grounding:
                gen_cfg["responseMimeType"] = "application/json"
            if json_mode and "gemini-2.5" in model:
                gen_cfg["thinkingConfig"] = {"thinkingBudget": 0}
            body: Dict[str, Any] = {
                "systemInstruction": {"parts": [{"text": system_prompt[:3500]}]},
                "contents": [{"role": "user", "parts": [{"text": user_prompt[:9000]}]}],
                "generationConfig": gen_cfg,
            }
            if enable_grounding:
                body["tools"] = [{"google_search": {}}]
            t0 = time.monotonic()
            try:
                r = await _sem_post(url, kind="http", headers={"Content-Type": "application/json"}, json=body, timeout=ai_router_config.PROVIDER_TIMEOUTS.get("gemini", 14))
                if r.status_code == 400 and (json_mode or enable_grounding or "thinkingConfig" in gen_cfg):
                    body.pop("tools", None)
                    gen_cfg.pop("responseMimeType", None)
                    gen_cfg.pop("thinkingConfig", None)
                    r = await _sem_post(url, kind="http", headers={"Content-Type": "application/json"}, json=body, timeout=ai_router_config.PROVIDER_TIMEOUTS.get("gemini", 14))
                if r.status_code == 200:
                    data = _json_loads(r.content)
                    cands = data.get("candidates") or []
                    parts = ((cands[0].get("content") or {}).get("parts") or []) if cands else []
                    txt = "".join(str(p.get("text") or "") for p in parts if isinstance(p, dict) and not p.get("thought")).strip()
                    if txt:
                        lat = int((time.monotonic() - t0) * 1000)
                        AI_KEY_TURN["gemini"] = (idx + 1) % n
                        _mark_ai_ok("gemini", model, lat, key_idx=idx, tier=tier)
                        health_ok("Google Gemini", int(AI_PROVIDER_STATS["gemini"]["calls_ok"]))
                        return txt, f"Gemini ({model})", ""
                err_s = f"Gemini ({model}) HTTP {r.status_code}: {r.text[:140]}"
                cd_s, reason, is_rl = _classify_ai_cooldown(r.status_code, r.text, r)
                last_err, last_cd, last_reason, last_rl = err_s, cd_s, reason, is_rl
                log.warning("Gemini key #%d fail: %s", idx + 1, err_s)
                if r.status_code in (404, 410) or "no longer available" in r.text.lower() or "not found" in r.text.lower():
                    if not discovered_done:
                        discovered_done = True
                        for dm in await _discover_gemini_models(api_key):
                            if dm not in m_list:
                                m_list.append(dm)
                    continue
                if r.status_code in (429, 500, 502, 503) and m_i < len(m_list):
                    continue
                _mark_ai_key_fail("gemini", idx, cd_s)
                break
            except Exception as e:
                last_err, last_cd, last_reason, last_rl = f"Gemini err: {_fmt_exc(e)}", 60, "Timeout / network error", False
                _mark_ai_key_fail("gemini", idx, 60)
                break
    if tried > 0 and last_err:
        _mark_ai_provider_fail("gemini", last_err, last_cd, last_reason, is_rl=last_rl)
    return None, "", last_err or "All Gemini keys cooling down"


async def _try_cloudflare(system_prompt: str, user_prompt: str, tier: str, max_tokens: int, json_mode: bool) -> Tuple[Optional[str], str, str]:
    auths = get_cloudflare_auths()
    if not auths:
        if CLOUDFLARE_GLOBAL_API_KEY and not CLOUDFLARE_EMAIL:
            return None, "", "CLOUDFLARE_GLOBAL_API_KEY requires CLOUDFLARE_EMAIL"
        return None, "", "CLOUDFLARE_API_TOKEN not set"
    base_models = (
        [CLOUDFLARE_MODEL_FAST, "@cf/meta/llama-3.1-8b-instruct", "@cf/zai-org/glm-4.7-flash", "@cf/meta/llama-4-scout-17b-16e-instruct"]
        if tier == "fast"
        else [CLOUDFLARE_MODEL_SMART, "@cf/meta/llama-3.3-70b-instruct-fp8-fast", "@cf/meta/llama-4-scout-17b-16e-instruct", "@cf/zai-org/glm-4.7-flash", "@cf/meta/llama-3.1-8b-instruct"]
    )
    models = _dedup_models(base_models)
    n = len(auths)
    now = time.time()
    tried = 0
    last_err, last_cd, last_reason, last_rl = "", 60, "Temporary error", False
    start_turn = AI_KEY_TURN.get("cloudflare", 0)
    for step in range(n):
        idx = (start_turn + step) % n
        if AI_KEY_COOLDOWN.get(f"cloudflare:{idx}", 0.0) > now and step < n - 1:
            continue
        tried += 1
        auth = auths[idx]
        acc_id, acc_err = await _resolve_cf_account_id(auth)
        if not acc_id:
            last_err, last_cd, last_reason, last_rl = f"Cloudflare: {acc_err}", 300, "Missing Account ID", False
            continue
        url = f"https://api.cloudflare.com/client/v4/accounts/{acc_id}/ai/v1/chat/completions"
        for m_i, model in enumerate(models):
            payload: Dict[str, Any] = {
                "model": model,
                "temperature": 0.15 if json_mode else 0.25,
                "max_tokens": max_tokens,
                "messages": [
                    {"role": "system", "content": system_prompt[:3500]},
                    {"role": "user", "content": user_prompt[:9000]},
                ],
            }
            if json_mode:
                payload["response_format"] = {"type": "json_object"}
            t0 = time.monotonic()
            try:
                r = await _sem_post(url, kind="http", headers=auth["headers"], json=payload, timeout=ai_router_config.PROVIDER_TIMEOUTS.get("cloudflare", 14))
                if r.status_code == 400 and json_mode:
                    payload.pop("response_format", None)
                    r = await _sem_post(url, kind="http", headers=auth["headers"], json=payload, timeout=ai_router_config.PROVIDER_TIMEOUTS.get("cloudflare", 14))
                if r.status_code == 200:
                    data = _json_loads(r.content)
                    if isinstance(data, dict) and data.get("success") is False:
                        err_s = f"Cloudflare API error: {str(data.get('errors') or '')[:140]}"
                        last_err, last_cd, last_reason, last_rl = err_s, 180, "Workers AI error", False
                        continue
                    txt = ""
                    if isinstance(data, dict) and data.get("choices"):
                        c0 = (data["choices"][0] or {}).get("message") or {}
                        raw_c = c0.get("content")
                        txt = (_json_dumps(raw_c) if isinstance(raw_c, (dict, list)) else str(raw_c or "")).strip()
                    elif isinstance(data, dict) and isinstance(data.get("result"), dict):
                        raw_r = data["result"].get("response")
                        txt = (_json_dumps(raw_r) if isinstance(raw_r, (dict, list)) else str(raw_r or "")).strip()
                    if txt:
                        lat = int((time.monotonic() - t0) * 1000)
                        AI_KEY_TURN["cloudflare"] = (idx + 1) % n
                        _mark_ai_ok("cloudflare", model, lat, key_idx=idx, tier=tier)
                        health_ok("Cloudflare Workers AI", int(AI_PROVIDER_STATS["cloudflare"]["calls_ok"]))
                        return txt, f"Cloudflare {auth['label']} ({model})", ""
                err_s = f"Cloudflare ({auth['label']}) HTTP {r.status_code}: {r.text[:140]}"
                cd_s, reason, is_rl = _classify_ai_cooldown(r.status_code, r.text, r)
                last_err, last_cd, last_reason, last_rl = err_s, cd_s, reason, is_rl
                log.warning("Cloudflare %s fail (%s): %s", auth["label"], model, err_s)
                if r.status_code in (400, 404, 429) and m_i < len(models) - 1:
                    continue
                if r.status_code in (401, 403):
                    _mark_ai_key_fail("cloudflare", idx, cd_s)
                    break
            except Exception as e:
                last_err, last_cd, last_reason, last_rl = f"Cloudflare err: {_fmt_exc(e)}", 60, "Timeout / network error", False
        if last_err and "HTTP 401" not in last_err and "HTTP 403" not in last_err:
            _mark_ai_key_fail("cloudflare", idx, last_cd)
    if tried > 0 and last_err:
        _mark_ai_provider_fail("cloudflare", last_err, last_cd, last_reason, is_rl=last_rl)
    return None, "", last_err or "Cloudflare cooling down"


async def _discover_nvidia_models(api_key: str, tier: str = "smart") -> List[str]:
    cache_key = f"nvidia:{tier}"
    ent = _DISCOVERED_MODELS.get(cache_key)
    if ent and (time.time() - ent[0]) < 21600:
        return ent[1]
    try:
        r = await _sem_get(
            f"{NVIDIA_BASE_URL}/models",
            kind="http",
            headers={"Authorization": f"Bearer {api_key}"},
            timeout=12,
        )
        if r.status_code == 200:
            rows = (_json_loads(r.content) or {}).get("data") or []
            skip = (
                "embed", "rerank", "reward", "clip", "parse", "ocr", "guard", "safety",
                "shield", "whisper", "tts", "audio", "speech", "diffusion", "flux",
                "dino", "deplot", "cosmos", "molmim", "diffdock", "alphafold", "protein",
                "esmfold", "nv-ground", "vila", "neva", "paligemma", "kosmos", "gliner",
                "riva", "parakeet", "canary", "bge-", "e5-", "arctic-embed",
            )
            cands: List[str] = []
            for x in rows:
                if not isinstance(x, dict) or not x.get("id"):
                    continue
                mid = str(x["id"]).strip()
                low = mid.lower()
                if any(s in low for s in skip):
                    continue
                if mid not in cands:
                    cands.append(mid)

            def _nv_rank(m: str):
                ml = m.lower()
                # Avoid reasoning/omni models first because they burn max_tokens on reasoning_content and leave content=null!
                is_reason = 1 if any(k in ml for k in ("reasoning", "thinking", "-omni", "qwq", "-r1", "deepseek-r1")) else 0
                is_inst = 0 if ("instruct" in ml or "chat" in ml) else (1 if any(k in ml for k in ("llama", "qwen", "mistral", "gemma", "nemotron")) else 2)
                is_big = 0 if any(sz in ml for sz in ("70b", "72b", "120b", "49b", "32b", "27b", "24b")) else 1
                is_small = 0 if any(sz in ml for sz in ("8b", "7b", "9b", "12b", "14b", "4b", "3b", "mini", "flash", "lite")) else 1
                fam = 0 if "llama" in ml else (1 if "mistral" in ml else (2 if "gemma" in ml else (3 if "qwen" in ml else (4 if "nemotron" in ml else 5))))
                return (is_reason, is_inst, is_small if tier == "fast" else is_big, fam, m)

            cands.sort(key=_nv_rank)
            chosen = cands[:8]
            _DISCOVERED_MODELS[cache_key] = (time.time(), chosen)
            return chosen
    except Exception as e:
        log.debug("NVIDIA model discovery skip: %s", e)
    fallback_nv = (
        ["meta/llama-3.1-8b-instruct", "meta/llama-3.3-70b-instruct", "meta/llama-3.1-70b-instruct", "mistralai/mistral-large-2-instruct", "qwen/qwen2.5-72b-instruct"]
        if tier == "fast" else
        ["meta/llama-3.3-70b-instruct", "meta/llama-3.1-70b-instruct", "qwen/qwen2.5-72b-instruct", "mistralai/mistral-large-2-instruct", "meta/llama-3.1-8b-instruct"]
    )
    return fallback_nv


async def _try_nvidia(system_prompt: str, user_prompt: str, tier: str, max_tokens: int, json_mode: bool) -> Tuple[Optional[str], str, str]:
    keys = get_nvidia_keys()
    if not keys:
        return None, "", "NVIDIA_API_KEY not set"
    configured_models = _dedup_models(
        ([NVIDIA_MODEL_FAST] if tier == "fast" else [NVIDIA_MODEL_SMART])
        + list(NVIDIA_FALLBACK_MODELS)
        + ([NVIDIA_MODEL_SMART] if tier == "fast" else [NVIDIA_MODEL_FAST])
    )
    n = len(keys)
    now = time.time()
    tried = 0
    last_err, last_cd, last_reason, last_rl = "", 60, "Temporary error", False
    start_turn = AI_KEY_TURN.get("nvidia", 0)
    discovered_done = False

    for step in range(n):
        idx = (start_turn + step) % n
        if AI_KEY_COOLDOWN.get(f"nvidia:{idx}", 0.0) > now and step < n - 1:
            continue
        tried += 1
        api_key = keys[idx]
        m_list = list(configured_models)
        if not m_list:
            discovered_done = True
            m_list = await _discover_nvidia_models(api_key, tier=tier)
            if not m_list:
                last_err, last_cd, last_reason, last_rl = "NVIDIA: could not discover chat models from /v1/models", 180, "Model discovery failed", False
                continue
        m_i = 0
        while m_i < len(m_list):
            model = m_list[m_i]
            m_i += 1
            payload: Dict[str, Any] = {
                "model": model,
                "temperature": 0.15 if json_mode else 0.25,
                "max_tokens": max_tokens,
                "stream": False,
                "messages": [
                    {"role": "system", "content": system_prompt[:3500]},
                    {"role": "user", "content": user_prompt[:9000]},
                ],
            }
            if json_mode:
                payload["response_format"] = {"type": "json_object"}
            t0 = time.monotonic()
            try:
                r = await _sem_post(
                    f"{NVIDIA_BASE_URL}/chat/completions",
                    kind="http",
                    headers={
                        "Authorization": f"Bearer {api_key}",
                        "Content-Type": "application/json",
                        "Accept": "application/json",
                    },
                    json=payload,
                    timeout=ai_router_config.PROVIDER_TIMEOUTS.get("nvidia", 16),
                )
                if r.status_code == 400 and json_mode:
                    payload.pop("response_format", None)
                    r = await _sem_post(
                        f"{NVIDIA_BASE_URL}/chat/completions",
                        kind="http",
                        headers={
                            "Authorization": f"Bearer {api_key}",
                            "Content-Type": "application/json",
                            "Accept": "application/json",
                        },
                        json=payload,
                        timeout=ai_router_config.PROVIDER_TIMEOUTS.get("nvidia", 16),
                    )
                if r.status_code == 200:
                    data = _json_loads(r.content)
                    msg = ((data.get("choices") or [{}])[0].get("message") or {})
                    txt = str(msg.get("content") or "").strip()
                    if "<think>" in txt:
                        txt = re.sub(r"<think>.*?(?:</think>|$)", "", txt, flags=re.S).strip()
                    if txt:
                        lat = int((time.monotonic() - t0) * 1000)
                        AI_KEY_TURN["nvidia"] = (idx + 1) % n
                        _mark_ai_ok("nvidia", model, lat, key_idx=idx, tier=tier)
                        health_ok("NVIDIA NIM", int(AI_PROVIDER_STATS["nvidia"]["calls_ok"]))
                        return txt, f"NVIDIA ({model})", ""
                    last_err, last_cd, last_reason, last_rl = f"NVIDIA ({model}) returned empty content (skipped)", 45, "Empty model reply", False
                    if m_i < len(m_list):
                        continue
                    break
                err_s = f"NVIDIA ({model}) HTTP {r.status_code}: {r.text[:140]}"
                cd_s, reason, is_rl = _classify_ai_cooldown(r.status_code, r.text, r)
                last_err, last_cd, last_reason, last_rl = err_s, cd_s, reason, is_rl
                log.warning("NVIDIA key #%d fail: %s", idx + 1, err_s)
                low_t = r.text.lower()
                if r.status_code in (404, 410) or "not found" in low_t or "does not exist" in low_t or "decommissioned" in low_t or "end of life" in low_t:
                    if not discovered_done:
                        discovered_done = True
                        for dm in await _discover_nvidia_models(api_key, tier=tier):
                            if dm not in m_list:
                                m_list.append(dm)
                    continue
                if r.status_code in (401, 402, 403):
                    _mark_ai_key_fail("nvidia", idx, cd_s)
                    break
                if r.status_code in (429, 500, 502, 503, 504) and m_i < len(m_list):
                    continue
                _mark_ai_key_fail("nvidia", idx, cd_s)
                break
            except Exception as e:
                last_err, last_cd, last_reason, last_rl = f"NVIDIA err: {_fmt_exc(e)}", 60, "Timeout / network error", False
                if m_i < len(m_list):
                    continue
                _mark_ai_key_fail("nvidia", idx, 60)
                break
    if tried > 0 and last_err:
        _mark_ai_provider_fail("nvidia", last_err, last_cd, last_reason, is_rl=last_rl)
    return None, "", last_err or "All NVIDIA keys cooling down"


async def _try_openrouter(system_prompt: str, user_prompt: str, tier: str, max_tokens: int, json_mode: bool) -> Tuple[Optional[str], str, str]:
    keys = get_openrouter_keys()
    if not keys:
        return None, "", "OPENROUTER_API_KEY not set"
    models = _dedup_models(
        [OPENROUTER_MODEL]
        + list(OPENROUTER_FALLBACK_MODELS)
        + ["openrouter/free", "nvidia/nemotron-3.5-super-vl:free", "google/gemma-4-26b-a4b-it:free", "google/gemma-4-31b-it:free"]
    )
    n = len(keys)
    now = time.time()
    tried = 0
    last_err, last_cd, last_reason, last_rl = "", 60, "Temporary error", False
    start_turn = AI_KEY_TURN.get("openrouter", 0)
    for step in range(n):
        idx = (start_turn + step) % n
        if AI_KEY_COOLDOWN.get(f"openrouter:{idx}", 0.0) > now and step < n - 1:
            continue
        tried += 1
        api_key = keys[idx]
        if not api_key.startswith("sk-or-"):
            last_err, last_cd, last_reason, last_rl = "Invalid OPENROUTER_API_KEY format (OpenRouter keys must start with sk-or-)", 1800, "Invalid API key format", False
            _mark_ai_key_fail("openrouter", idx, 1800)
            continue
        for model in models:
            payload: Dict[str, Any] = {
                "model": model,
                "temperature": 0.15 if json_mode else 0.25,
                "max_tokens": max_tokens,
                "messages": [
                    {"role": "system", "content": system_prompt[:3500]},
                    {"role": "user", "content": user_prompt[:8000]},
                ],
            }
            if json_mode:
                payload["response_format"] = {"type": "json_object"}
            t0 = time.monotonic()
            try:
                r = await _sem_post(
                    "https://openrouter.ai/api/v1/chat/completions",
                    kind="http",
                    headers={
                        "Authorization": f"Bearer {api_key}",
                        "Content-Type": "application/json",
                        "HTTP-Referer": "https://ciuwatch.onrender.com",
                        "X-Title": "CIU Watch",
                    },
                    json=payload,
                    timeout=ai_router_config.PROVIDER_TIMEOUTS.get("openrouter", 14),
                )
                if r.status_code == 400 and json_mode:
                    payload.pop("response_format", None)
                    r = await _sem_post(
                        "https://openrouter.ai/api/v1/chat/completions",
                        kind="http",
                        headers={
                            "Authorization": f"Bearer {api_key}",
                            "Content-Type": "application/json",
                            "HTTP-Referer": "https://ciuwatch.onrender.com",
                            "X-Title": "CIU Watch",
                        },
                        json=payload,
                        timeout=ai_router_config.PROVIDER_TIMEOUTS.get("openrouter", 14),
                    )
                if r.status_code == 200:
                    data = _json_loads(r.content)
                    txt = (data["choices"][0]["message"]["content"] or "").strip()
                    if txt:
                        lat = int((time.monotonic() - t0) * 1000)
                        used_m = str(data.get("model") or model)
                        AI_KEY_TURN["openrouter"] = (idx + 1) % n
                        _mark_ai_ok("openrouter", used_m, lat, key_idx=idx, tier=tier)
                        health_ok("OpenRouter", int(AI_PROVIDER_STATS["openrouter"]["calls_ok"]))
                        return txt, f"OpenRouter ({used_m})", ""
                err_s = f"OpenRouter ({model}) HTTP {r.status_code}: {r.text[:140]}"
                cd_s, reason, is_rl = _classify_ai_cooldown(r.status_code, r.text, r)
                last_err, last_cd, last_reason, last_rl = err_s, cd_s, reason, is_rl
                log.warning("OpenRouter (%s) fail: %s", model, err_s)
                if r.status_code in (401, 402, 403):
                    _mark_ai_key_fail("openrouter", idx, cd_s)
                    break
            except Exception as e:
                last_err, last_cd, last_reason, last_rl = f"OpenRouter err: {_fmt_exc(e)}", 60, "Timeout / network error", False
        if last_err and "HTTP 401" not in last_err:
            _mark_ai_key_fail("openrouter", idx, last_cd)
    if tried > 0 and last_err:
        _mark_ai_provider_fail("openrouter", last_err, last_cd, last_reason, is_rl=last_rl)
    return None, "", last_err or "All OpenRouter keys cooling down"


_WEAK_AI_REFUSAL_RX = re.compile(
    r"(?:"
    r"no\s+(?:matching\s+)?(?:news|records|results|posts|information|data|updates|articles)\s+(?:were\s+)?(?:found|available)|"
    r"nothing\s+found|not\s+found\s+in\s+(?:the\s+)?(?:archive|data|records|database)|"
    r"(?:i\s+)?(?:cannot|can't|do\s+not|don't)\s+(?:browse|access|search)\s+(?:the\s+)?(?:web|internet|real[- ]?time|live)|"
    r"as\s+an\s+ai.{0,40}(?:real[- ]?time|browse|internet|access)|"
    r"कोई\s+(?:खबर|समाचार|जानकारी|पोस्ट|रिकॉर्ड)\s+नहीं\s+मिल[ीा]|"
    r"डेटा\s+उपलब्ध\s+नहीं|जानकारी\s+उपलब्ध\s+नहीं"
    r")",
    re.I,
)


def _is_weak_ai_answer(txt: str, json_mode: bool) -> Tuple[bool, str]:
    """Detects empty/refusal/'not found' AI replies so the router transfers automatically to the next AI."""
    raw = (txt or "").strip()
    if len(raw) < 12:
        return True, "Too short / empty"
    check_text = raw
    if json_mode:
        obj = _parse_ai_json(raw)
        if not obj:
            return True, "Invalid JSON"
        body = str(
            obj.get("summary")
            or obj.get("state_summary")
            or obj.get("deep_summary")
            or obj.get("ai_headline")
            or obj.get("diagnosis")
            or obj.get("top_state_topic")
            or ""
        ).strip()
        has_struct = bool(obj.get("tiles") or obj.get("divisions") or obj.get("actions") or obj.get("patch"))
        if not body and not has_struct:
            return True, "Empty summary JSON"
        check_text = body
    if len(check_text) < 220 and _WEAK_AI_REFUSAL_RX.search(check_text):
        return True, "Weak / Not-Found refusal"
    return False, ""


async def _call_ai_with_trace(
    system_prompt: str,
    user_prompt: str,
    tier: str = "smart",
    max_tokens: int = 550,
    json_mode: bool = False,
    feature: str = "AI",
    enable_grounding: bool = False,
    web_hits: int = 0,
) -> Tuple[str, str, Dict[str, Any]]:
    """
    Smart 5-Provider AI Router (Groq + Google Gemini + NVIDIA NIM + Cloudflare Workers AI + OpenRouter):
      - Balanced across ALL 5 configured healthy AIs by default (never stuck on 1 AI).
      - Automatically transfers to the next AI on HTTP errors, 429, timeout, bad JSON, OR 'not found' refusal!
      - Records full live call trace so Admins always see which AI ran and which AI failed.
    """
    global AI_CALLS_SESSION
    route = _get_ai_route_order(tier)
    if not route:
        raise HTTPException(503, "AI_NOT_CONFIGURED")

    attempts: List[Dict[str, Any]] = []
    errors: List[str] = []
    fallback_txt, fallback_label, fallback_prov = "", "", ""
    t_all = time.monotonic()

    for prov in route:
        t0 = time.monotonic()
        if prov == "groq":
            txt, label, err = await _try_groq(system_prompt, user_prompt, tier, max_tokens, json_mode)
        elif prov == "gemini":
            txt, label, err = await _try_gemini(system_prompt, user_prompt, tier, max_tokens, json_mode, enable_grounding=enable_grounding)
        elif prov == "cloudflare":
            txt, label, err = await _try_cloudflare(system_prompt, user_prompt, tier, max_tokens, json_mode)
        elif prov == "nvidia":
            txt, label, err = await _try_nvidia(system_prompt, user_prompt, tier, max_tokens, json_mode)
        elif prov == "openrouter":
            txt, label, err = await _try_openrouter(system_prompt, user_prompt, tier, max_tokens, json_mode)
        else:
            continue
        lat_ms = int((time.monotonic() - t0) * 1000)

        if txt:
            is_weak, weak_why = _is_weak_ai_answer(txt, json_mode)
            if is_weak:
                log.warning("AI provider %s gave weak reply (%s); transferring to next AI.", label, weak_why)
                attempts.append({"provider": prov, "label": label or AI_PROVIDER_LABELS.get(prov, prov), "ok": False, "latency_ms": lat_ms, "reason": f"{weak_why} -> transferred"})
                errors.append(f"{prov}: {weak_why}")
                if not fallback_txt:
                    fallback_txt, fallback_label, fallback_prov = txt, label, prov
                continue
            AI_CALLS_SESSION += 1
            attempts.append({"provider": prov, "label": label, "ok": True, "latency_ms": lat_ms, "reason": "OK"})
            AI_LAST_ACTIVE["feature"] = feature
            trace = {
                "ts": time.time(),
                "time_ist": datetime.now(IST).strftime("%I:%M:%S %p"),
                "feature": feature,
                "mode": _effective_ai_mode(),
                "winner": label,
                "winner_provider": prov,
                "web_hits": int(web_hits),
                "total_ms": int((time.monotonic() - t_all) * 1000),
                "attempts": attempts,
            }
            AI_RECENT_TRACES.append(trace)
            if len(AI_RECENT_TRACES) > 30:
                del AI_RECENT_TRACES[:-30]
            return txt, label, trace

        reason_short = (err or "Unavailable")[:110]
        attempts.append({"provider": prov, "label": AI_PROVIDER_LABELS.get(prov, prov), "ok": False, "latency_ms": lat_ms, "reason": reason_short})
        if err:
            errors.append(err)

    if fallback_txt:
        AI_CALLS_SESSION += 1
        trace = {
            "ts": time.time(),
            "time_ist": datetime.now(IST).strftime("%I:%M:%S %p"),
            "feature": feature,
            "mode": _effective_ai_mode(),
            "winner": fallback_label,
            "winner_provider": fallback_prov,
            "web_hits": int(web_hits),
            "total_ms": int((time.monotonic() - t_all) * 1000),
            "attempts": attempts,
        }
        AI_RECENT_TRACES.append(trace)
        if len(AI_RECENT_TRACES) > 30:
            del AI_RECENT_TRACES[:-30]
        return fallback_txt, fallback_label, trace

    trace_fail = {
        "ts": time.time(),
        "time_ist": datetime.now(IST).strftime("%I:%M:%S %p"),
        "feature": feature,
        "mode": _effective_ai_mode(),
        "winner": "FALLBACK (All AIs failed)",
        "winner_provider": "none",
        "web_hits": int(web_hits),
        "total_ms": int((time.monotonic() - t_all) * 1000),
        "attempts": attempts,
    }
    AI_RECENT_TRACES.append(trace_fail)
    if len(AI_RECENT_TRACES) > 30:
        del AI_RECENT_TRACES[:-30]
    raise HTTPException(502, "AI providers unavailable: " + " | ".join(errors[:5]))


async def _call_ai(
    system_prompt: str,
    user_prompt: str,
    tier: str = "smart",
    max_tokens: int = 550,
    json_mode: bool = False,
) -> Tuple[str, str]:
    txt, label, _ = await _call_ai_with_trace(system_prompt, user_prompt, tier=tier, max_tokens=max_tokens, json_mode=json_mode)
    return txt, label


# ---- Universal Live Web Search Engine for ALL 5 AIs (Google News + Serper Web/News + Free DDG + Wikipedia) ----
_QUERY_FILLER_WORDS = {
    "kya", "hai", "hain", "batao", "bataye", "bataiye", "bata", "latest", "news", "update", "updates",
    "breaking", "about", "tell", "me", "what", "is", "are", "the", "of", "in", "on", "for", "please",
    "ka", "ki", "ke", "ko", "se", "me", "mein", "par", "pe", "aaj", "kal", "abhi", "chal", "raha", "rahi",
    "huyi", "hua", "hui", "kaise", "kab", "kahan", "kyu", "kyon", "details", "detail", "info", "information",
    "summary", "report", "search", "find", "give", "show", "recent", "today", "current",
    "क्या", "है", "हैं", "बताओ", "बताएं", "ताजा", "खबर", "खबरें", "समाचार", "अपडेट", "का", "की", "के",
    "को", "से", "में", "पर", "आज", "कल", "अभी", "कैसे", "कब", "कहां", "क्यों", "बारे",
}


def _extract_clean_web_query(raw_q: str) -> str:
    s = clean_text(raw_q or "")
    if not s:
        return ""
    raw_words = re.findall(r"[A-Za-z0-9#@-]{2,}|[\u0900-\u097F]{2,}", s)
    core = [w for w in raw_words if w.lower() not in _QUERY_FILLER_WORDS]
    if len(core) >= 1:
        return " ".join(core[:8])
    return s[:80]


def _matches_smart_query(hay: str, raw_q: str) -> bool:
    """Matches exact phrase OR all/most core tokens from a natural-language question."""
    if not raw_q:
        return True
    if matches_any_keyword(hay, [raw_q]):
        return True
    cleaned = _extract_clean_web_query(raw_q)
    if not cleaned:
        return False
    if matches_any_keyword(hay, [cleaned]):
        return True
    toks = [t for t in cleaned.split() if len(t) >= 2]
    if len(toks) <= 1:
        return False
    hits = sum(1 for t in toks if matches_any_keyword(hay, [t]))
    need = 2 if len(toks) >= 2 else 1
    return hits >= min(need, len(toks))


async def _web_search_ddg_html(query: str, max_items: int = 8) -> List[Dict[str, Any]]:
    """100% Free live DuckDuckGo HTML web search (zero API key needed) so ALL 5 AIs can search the live web."""
    q = clean_text(query)[:120]
    if not q:
        return []
    try:
        r = await _sem_post(
            "https://html.duckduckgo.com/html/",
            kind="http",
            headers={
                "User-Agent": HEADERS["User-Agent"],
                "Accept-Language": "en-IN,en;q=0.9,hi;q=0.8",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            data={"q": q, "kl": "in-en"},
            timeout=10,
        )
        if r.status_code != 200 or not r.text:
            return []
        body = r.text
        blocks = re.findall(r'<div[^>]*class="[^"]*result__body[^"]*"[^>]*>(.*?)</div>\s*</div>', body, re.S | re.I)
        if not blocks:
            links_raw = re.findall(r'<a[^>]*class="result__a"[^>]*href="([^"]+)"[^>]*>(.*?)</a>', body, re.S | re.I)
            out_simple: List[Dict[str, Any]] = []
            for href, ttl in links_raw[:max_items]:
                link = href
                m_u = re.search(r"uddg=([^&]+)", href)
                if m_u:
                    link = urllib.parse.unquote(m_u.group(1))
                link = safe_url(link)
                title = clean_text(ttl)
                if title and link:
                    dom = urllib.parse.urlparse(link).netloc.replace("www.", "") or "Web"
                    it = build_item(id_=f"web_{hid(link)}", source="WEB", author=dom[:50], text=title[:400], url=link, ts=time.time())
                    it["_from_web_search"] = True
                    out_simple.append(it)
            return out_simple

        out: List[Dict[str, Any]] = []
        seen_u: Set[str] = set()
        for blk in blocks:
            am = re.search(r'<a[^>]*class="[^"]*result__a[^"]*"[^>]*href="([^"]+)"[^>]*>(.*?)</a>', blk, re.S | re.I)
            if not am:
                continue
            href = html.unescape(am.group(1))
            m_u = re.search(r"uddg=([^&]+)", href)
            link = safe_url(urllib.parse.unquote(m_u.group(1)) if m_u else href)
            if not link or link in seen_u:
                continue
            seen_u.add(link)
            title = clean_text(am.group(2))
            sm = re.search(r'class="[^"]*result__snippet[^"]*"[^>]*>(.*?)</(?:a|div|span)>', blk, re.S | re.I)
            snip = clean_text(sm.group(1)) if sm else ""
            txt = f"{title} — {snip}" if (title and snip) else (title or snip)
            if len(txt) < 12:
                continue
            dom = urllib.parse.urlparse(link).netloc.replace("www.", "") or "Web"
            it = build_item(id_=f"web_{hid(link)}", source="WEB", author=dom[:50], text=txt[:500], url=link, ts=time.time())
            it["_from_web_search"] = True
            out.append(it)
            if len(out) >= max_items:
                break
        return out
    except Exception as e:
        log.debug("DDG HTML web search skip: %s", e)
        return []


async def _web_search_wiki_fallback(query: str) -> List[Dict[str, Any]]:
    """Free Wikipedia search fallback for factual / scheme / leader / place queries when news is scarce."""
    q = clean_text(query)[:80]
    if not q:
        return []
    lang = "hi" if DEVANAGARI.search(q) else "en"
    try:
        r = await _sem_get(
            f"https://{lang}.wikipedia.org/w/api.php",
            kind="http",
            headers=HEADERS,
            params={"action": "query", "list": "search", "srsearch": q, "srlimit": 3, "format": "json", "utf8": 1},
            timeout=7,
        )
        if r.status_code != 200:
            return []
        rows = (((_json_loads(r.content) or {}).get("query") or {}).get("search") or [])
        out: List[Dict[str, Any]] = []
        for row in rows[:3]:
            title = clean_text(str(row.get("title") or ""))
            snip = clean_text(str(row.get("snippet") or ""))
            if not title:
                continue
            link = f"https://{lang}.wikipedia.org/wiki/{urllib.parse.quote(title.replace(' ', '_'))}"
            it = build_item(
                id_=f"web_{hid(link)}", source="WEB", author=f"Wikipedia ({lang.upper()})",
                text=f"{title} — {snip}"[:450], url=link, ts=time.time(),
            )
            it["_from_web_search"] = True
            out.append(it)
        return out
    except Exception:
        return []


async def _web_search_serper_general(query: str, max_items: int = 8) -> List[Dict[str, Any]]:
    """Uses configured SERPER_API_KEY for live Google Web + News search results across the open web."""
    if not get_serper_keys():
        return []
    q = clean_text(query)[:140]
    if not q:
        return []
    data, err = await _serper_request({"q": q, "gl": "in", "hl": "en", "num": 10}, fallback_q=q[:80])
    if not data:
        return []
    out: List[Dict[str, Any]] = []
    seen_u: Set[str] = set()
    ab = data.get("answerBox")
    if isinstance(ab, dict):
        ab_txt = clean_text(str(ab.get("answer") or ab.get("snippet") or ""))
        ab_ttl = clean_text(str(ab.get("title") or q))
        ab_lnk = safe_url(str(ab.get("link") or ""))
        if ab_txt:
            it = build_item(id_=f"web_{hid('ab', ab_ttl, ab_txt[:60])}", source="WEB", author="Google Answer", text=f"{ab_ttl} — {ab_txt}"[:500], url=ab_lnk, ts=time.time())
            it["_from_web_search"] = True
            out.append(it)
    for row in (data.get("organic") or [])[:max_items]:
        link = safe_url(str(row.get("link") or ""))
        if not link or link in seen_u:
            continue
        seen_u.add(link)
        title = clean_text(str(row.get("title") or ""))
        snip = clean_text(str(row.get("snippet") or ""))
        ts_val = _parse_relative_date(str(row.get("date") or "")) if row.get("date") else time.time()
        dom = urllib.parse.urlparse(link).netloc.replace("www.", "") or "Web"
        txt = f"{title} — {snip}" if (title and snip) else (title or snip)
        if len(txt) < 12:
            continue
        it = build_item(id_=f"web_{hid(link)}", source="WEB", author=dom[:50], text=txt[:500], url=link, ts=ts_val)
        it["_from_web_search"] = True
        out.append(it)
    return out


async def _live_web_search_for_ai(raw_query: str, div_key: str = "") -> Tuple[List[Dict[str, Any]], List[str]]:
    """
    Universal Live Web Search pipeline shared by ALL 5 AI providers (Groq, Gemini, NVIDIA, Cloudflare, OpenRouter).
    Runs Google News RSS (HI + EN, Regional + Open Web), Serper Web (if set), DuckDuckGo HTML (free), and Wikipedia fallback.
    """
    core_q = _extract_clean_web_query(raw_query) or (f"{div_key} Rajasthan news" if div_key else "Rajasthan latest news")
    cache_key = f"ai_web_v1:{div_key or 'ALL'}:{core_q.lower()[:80]}"

    async def factory():
        engines: List[str] = []
        items: List[Dict[str, Any]] = []
        scope_prefix = f"{div_key} " if (div_key and div_key.lower() not in core_q.lower()) else ""
        q_scoped = f"{scope_prefix}{core_q}".strip()

        tasks: List[Tuple[str, Awaitable[Any]]] = [
            ("Google News HI", _fetch_gn_rss_items(f"{q_scoped} when:7d", lang="hi", source="NEWS", limit=12)),
            ("Google News EN", _fetch_gn_rss_items(f"{q_scoped} when:7d", lang="en", source="NEWS", limit=12)),
            ("DuckDuckGo Web", _web_search_ddg_html(q_scoped, max_items=8)),
        ]
        if get_serper_keys():
            tasks.append(("Google Web (Serper)", _web_search_serper_general(q_scoped, max_items=8)))
        if crawl_module.get_crawl_status().get("crawl4ai_configured"):
            async def _c4_web_items(_q: str = q_scoped) -> List[Dict[str, Any]]:
                rows = await crawl_module.search_web_crawl4ai(_q, _sem_post, max_items=8)
                return [
                    build_item(
                        id_=f"c4w_{hid(r['url'])}", source="NEWS",
                        author=r.get("author") or "Web Search", text=r.get("snippet") or r.get("title") or "",
                        url=r["url"], ts=time.time(),
                    )
                    for r in rows
                ]
            tasks.append(("Crawl4AI Live Search", _c4_web_items()))

        res_list = await asyncio.gather(*(t[1] for t in tasks), return_exceptions=True)
        for (ename, _), res in zip(tasks, res_list):
            if isinstance(res, list) and res:
                engines.append(ename)
                for it in res:
                    it["_from_web_search"] = True
                    items.append(it)

        if len(items) < 4:
            broad_tasks: List[Tuple[str, Awaitable[Any]]] = [
                ("Google News Broad", _fetch_gn_rss_items(core_q, lang="en", source="NEWS", limit=10)),
                ("Google News Broad HI", _fetch_gn_rss_items(core_q, lang="hi", source="NEWS", limit=10)),
                ("Wikipedia", _web_search_wiki_fallback(core_q)),
            ]
            b_res = await asyncio.gather(*(t[1] for t in broad_tasks), return_exceptions=True)
            for (ename, _), res in zip(broad_tasks, b_res):
                if isinstance(res, list) and res:
                    if ename not in engines:
                        engines.append(ename)
                    for it in res:
                        it["_from_web_search"] = True
                        items.append(it)

        seen_u: Set[str] = set()
        seen_t: Set[str] = set()
        dedup: List[Dict[str, Any]] = []
        for it in sorted(items, key=lambda x: x.get("ts", 0), reverse=True):
            u = (it.get("url") or "").split("?")[0].lower()
            tn = compact_text(it.get("text", ""))[:45]
            if (u and u in seen_u) or (tn and tn in seen_t):
                continue
            if u:
                seen_u.add(u)
            if tn:
                seen_t.add(tn)
            dedup.append(it)
            if len(dedup) >= 24:
                break
        if dedup:
            # Automatically crawl & enrich top 2 web search articles using Direct HTTP -> Crawl4AI -> ScrapingAnt
            try:
                await asyncio.wait_for(
                    crawl_module.expand_truncated_posts(dedup, _sem_get, _sem_post, max_expand=2, enrich_fn=enrich_item),
                    timeout=10.0,
                )
            except Exception:
                pass
            health_ok("AI Live Web Search", len(dedup))
        return {"items": dedup, "engines": engines}

    res = await swr(cache_key, 300, factory, force=False, min_gap=20)
    return list(res.get("items") or []), list(res.get("engines") or [])


def _parse_ai_json(raw: str) -> Dict[str, Any]:
    s = (raw or "").strip()
    if "<think>" in s:
        s = re.sub(r"<think>.*?(?:</think>|$)", "", s, flags=re.S).strip()
    if "```" in s:
        m_f = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", s, re.S)
        if m_f:
            s = m_f.group(1).strip()
        else:
            s = re.sub(r"^```(?:json)?\s*|\s*```$", "", s, flags=re.S).strip()
    try:
        obj = _json_loads(s)
        if isinstance(obj, dict):
            return obj
    except Exception:
        pass
    m = re.search(r"\{.*\}", s, re.S)
    if m:
        try:
            obj = _json_loads(m.group(0))
            if isinstance(obj, dict):
                return obj
        except Exception:
            pass
    return {}


def _build_code_search_fallback(
    matched: List[Dict[str, Any]], q_clean: str, div_key: str, pos: int, neg: int, neu: int, x_cnt: int, arch_cnt: int
) -> Dict[str, Any]:
    """Deterministic code-based intelligence summary so users ALWAYS get live + old archive insights even when AI is down."""
    scope_lbl = f"{div_key} Division" if div_key else "Rajasthan"
    topic_lbl = f'"{q_clean}"' if q_clean else scope_lbl
    if not matched:
        return {
            "summary": f"No matching live or historical records were found for {topic_lbl} inside {scope_lbl}. Try broadening the keyword or checking All Rajasthan.",
            "key_points": [],
            "positive_highlights": [],
            "negative_risks": [],
            "action_advice": "Try searching with a district name, scheme name, or leader handle.",
        }
    dates = sorted({str(x.get("date_ist") or "") for x in matched if x.get("date_ist")})
    date_span = f"{dates[0]} to {dates[-1]}" if len(dates) > 1 else (dates[0] if dates else "Recent")
    dept_cnt: Dict[str, int] = {}
    dist_cnt: Dict[str, int] = {}
    for x in matched:
        if x.get("department") and x["department"] != "General / Admin":
            dept_cnt[x["department"]] = dept_cnt.get(x["department"], 0) + 1
        if x.get("district") and x["district"] != "Statewide":
            dist_cnt[x["district"]] = dist_cnt.get(x["district"], 0) + 1
    top_depts = ", ".join(k for k, _ in sorted(dept_cnt.items(), key=lambda kv: kv[1], reverse=True)[:3]) or "General Affairs"
    top_dists = ", ".join(k for k, _ in sorted(dist_cnt.items(), key=lambda kv: kv[1], reverse=True)[:3]) or scope_lbl
    tot = max(1, len(matched))
    neg_pct = round(neg / tot * 100)
    pos_pct = round(pos / tot * 100)

    summary = (
        f"Collected {len(matched)} live & historical records for {topic_lbl} in {scope_lbl} ({date_span}). "
        f"Sentiment stands at {pos_pct}% Positive ({pos}), {neg_pct}% Negative ({neg}), and {neu} Neutral across {x_cnt} X posts and {len(matched) - x_cnt} news/media updates. "
        f"Primary focus areas: {top_depts} ({top_dists})."
    )
    key_points = [
        f"[{x.get('source')} · {x.get('date_ist')}] {x.get('author')}: {x.get('text','')[:140]}"
        for x in matched[:4]
    ]
    pos_hl = [
        f"{x.get('author')}: {x.get('text','')[:130]}"
        for x in matched if x.get("sentiment") == "positive"
    ][:3]
    neg_rk = [
        f"{x.get('author')}: {x.get('text','')[:130]}"
        for x in matched if x.get("sentiment") == "negative"
    ][:3]
    if neg_pct >= 45:
        advice = "Elevated negative sentiment detected — review top risk alerts below and prepare factual clarification."
    elif pos_pct >= 45:
        advice = "Predominantly positive traction — amplify verified governance updates and public outreach."
    else:
        advice = "Balanced public conversation — continue monitoring key local voices and media developments."
    return {
        "summary": summary,
        "key_points": key_points,
        "positive_highlights": pos_hl,
        "negative_risks": neg_rk,
        "action_advice": advice,
    }


def _build_code_explain_fallback(text: str, author: str, src: str, dist: str, cur_sent: str, related: List[Dict[str, Any]]) -> Dict[str, Any]:
    res = analyze_sentiment_full(text, author=author)
    ver_sent = res.get("sentiment", cur_sent)
    rel_pos = sum(1 for r in related if r.get("sentiment") == "positive")
    rel_neg = sum(1 for r in related if r.get("sentiment") == "negative")
    return {
        "verified_sentiment": ver_sent,
        "sentiment_reason": f"Rule & AI Brain evaluation ({res.get('confidence', 75)}% confidence): {res.get('reason', 'contextual check')}.",
        "deep_summary": (
            f"This {src} update from {author} ({dist}) is assessed as {ver_sent.upper()}. "
            f"Archive scan located {len(related)} related historical/live post(s) ({rel_pos} positive, {rel_neg} negative)."
        ),
        "key_facts": [
            f"Source: {src} · Author: {author} · Location: {dist}",
            f"Related Coverage Found: {len(related)} post(s) in live & historical archive",
            f"Assessment Basis: {res.get('reason', 'Standard sentiment rules')}",
        ],
        "recommended_action": "Monitor follow-up responses and review related archive items below for full timeline context.",
    }


# ---- Divisions & Division Key Leaders Management Endpoints ----
class AddDivisionReq(BaseModel):
    name: str
    districts: List[str] = []


class DivisionLeaderReq(BaseModel):
    division: str
    name: str
    handle: str
    role: str = ""
    party: str = ""


class HideItemReq(BaseModel):
    item_id: str
    reason: str = ""


@app.get("/api/divisions")
async def api_list_divisions(user: Dict[str, Any] = Depends(require_user)):
    return {
        "ok": True,
        "official": RAJASTHAN_DIVISIONS,
        "custom": CUSTOM_DIVISIONS_DB,
        "all": get_all_divisions(),
    }


@app.get("/api/divisions/{division}/leaders")
async def api_division_leaders(division: str, user: Dict[str, Any] = Depends(require_user)):
    div_key = resolve_division_name(division)
    if not div_key:
        raise HTTPException(404, "Division not found.")
    return {"ok": True, "division": div_key, "leaders": get_division_leaders(div_key)}


@app.post("/api/admin/division-leaders")
async def admin_add_division_leader(req: DivisionLeaderReq, admin: Dict[str, Any] = Depends(require_admin)):
    div_key = resolve_division_name(req.division)
    if not div_key:
        raise HTTPException(400, "Please select a valid Rajasthan Division.")
    handle = normalize_x_handle(req.handle)
    name = clean_text(req.name)[:60]
    if len(handle) < 2 or len(name) < 2:
        raise HTTPException(400, "Leader name and valid X @handle are both required.")
    role = clean_text(req.role)[:60] or "Key Leader"
    party = clean_text(req.party).upper()[:12] or "OTHER"
    cur = list(DIVISION_LEADERS_DB.get(div_key, DEFAULT_DIVISION_LEADERS.get(div_key, [])))
    cur = [x for x in cur if normalize_x_handle(x.get("handle", "")).lower() != handle.lower()]
    cur.append({"name": name, "handle": handle, "role": role, "party": party})
    DIVISION_LEADERS_DB[div_key] = cur[:25]
    FEED_PAYLOAD_CACHE.clear()
    _bump_data_version()
    mark_meta_dirty()
    schedule_save(1.5)
    record_user_event(admin["email"], "DIVISION_VIEW", f"Added leader @{handle} ({name}) to {div_key}", ip=admin["ip"], device=admin["device"], actor_name=admin["name"])
    return {"ok": True, "division": div_key, "leaders": DIVISION_LEADERS_DB[div_key]}


@app.delete("/api/admin/division-leaders/{division}/{handle}")
async def admin_remove_division_leader(division: str, handle: str, admin: Dict[str, Any] = Depends(require_admin)):
    div_key = resolve_division_name(division)
    if not div_key:
        raise HTTPException(404, "Division not found.")
    h_clean = normalize_x_handle(handle).lower()
    cur = list(DIVISION_LEADERS_DB.get(div_key, DEFAULT_DIVISION_LEADERS.get(div_key, [])))
    new_list = [x for x in cur if normalize_x_handle(x.get("handle", "")).lower() != h_clean]
    DIVISION_LEADERS_DB[div_key] = new_list
    FEED_PAYLOAD_CACHE.clear()
    _bump_data_version()
    mark_meta_dirty()
    schedule_save(1.5)
    record_user_event(admin["email"], "DIVISION_VIEW", f"Removed leader @{h_clean} from {div_key}", ip=admin["ip"], device=admin["device"], actor_name=admin["name"])
    return {"ok": True, "division": div_key, "leaders": new_list}


@app.post("/api/admin/division-leaders/reset")
async def admin_reset_division_leaders(division: str = Query(...), admin: Dict[str, Any] = Depends(require_admin)):
    div_key = resolve_division_name(division)
    if not div_key:
        raise HTTPException(404, "Division not found.")
    DIVISION_LEADERS_DB[div_key] = [dict(x) for x in DEFAULT_DIVISION_LEADERS.get(div_key, [])]
    FEED_PAYLOAD_CACHE.clear()
    _bump_data_version()
    mark_meta_dirty()
    schedule_save(1.5)
    return {"ok": True, "division": div_key, "leaders": DIVISION_LEADERS_DB[div_key]}


@app.post("/api/admin/items/hide")
async def admin_hide_item(req: HideItemReq, admin: Dict[str, Any] = Depends(require_admin)):
    iid = (req.item_id or "").strip()
    if not iid:
        raise HTTPException(400, "Invalid item ID.")
    it = _find_item(iid)
    HIDDEN_ITEM_IDS.add(iid)
    HIDDEN_ITEM_META[iid] = {
        "id": iid,
        "source": (it.get("source") if it else "") or "POST",
        "author": (it.get("author") if it else "")[:80],
        "text": clean_text((it.get("text") if it else "") or req.reason)[:160],
        "hidden_by": admin["email"],
        "hidden_at": _fmt_ist(time.time()),
    }
    if len(HIDDEN_ITEM_IDS) > 5000:
        for old_id in list(HIDDEN_ITEM_IDS)[:500]:
            HIDDEN_ITEM_IDS.discard(old_id)
            HIDDEN_ITEM_META.pop(old_id, None)
    FEED_PAYLOAD_CACHE.clear()
    _bump_data_version()
    mark_meta_dirty()
    schedule_save(1.5)
    record_user_event(admin["email"], "ADMIN_MOD", f"Globally hid post {iid} ({clean_text(req.reason)[:60]})", ip=admin["ip"], device=admin["device"], actor_name=admin["name"])
    return {"ok": True, "item_id": iid, "hidden_count": len(HIDDEN_ITEM_IDS)}


@app.post("/api/admin/items/unhide")
async def admin_unhide_item(req: HideItemReq, admin: Dict[str, Any] = Depends(require_admin)):
    iid = (req.item_id or "").strip()
    if iid == "__ALL__":
        HIDDEN_ITEM_IDS.clear()
        HIDDEN_ITEM_META.clear()
    elif iid:
        HIDDEN_ITEM_IDS.discard(iid)
        HIDDEN_ITEM_META.pop(iid, None)
    else:
        raise HTTPException(400, "Invalid item ID.")
    FEED_PAYLOAD_CACHE.clear()
    _bump_data_version()
    mark_meta_dirty()
    schedule_save(1.5)
    record_user_event(admin["email"], "ADMIN_MOD", f"Globally unhid post {iid}", ip=admin["ip"], device=admin["device"], actor_name=admin["name"])
    return {"ok": True, "item_id": iid, "hidden_count": len(HIDDEN_ITEM_IDS)}


@app.get("/api/admin/items/hidden")
async def admin_list_hidden_items(admin: Dict[str, Any] = Depends(require_admin)):
    rows = []
    for iid in sorted(HIDDEN_ITEM_IDS):
        meta = HIDDEN_ITEM_META.get(iid)
        if meta:
            rows.append(meta)
        else:
            it = _find_item(iid)
            rows.append({
                "id": iid,
                "source": (it.get("source") if it else "POST"),
                "author": (it.get("author") if it else "")[:80],
                "text": clean_text((it.get("text") if it else iid))[:160],
                "hidden_by": "Admin",
                "hidden_at": "-",
            })
    return {"ok": True, "count": len(rows), "items": rows}


@app.post("/api/divisions")
async def api_add_division(req: AddDivisionReq, admin: Dict[str, Any] = Depends(require_admin)):
    name = clean_text(req.name)[:40].strip()
    if len(name) < 2:
        raise HTTPException(400, "Division name must be at least 2 characters.")
    if name in RAJASTHAN_DIVISIONS:
        raise HTTPException(400, f"'{name}' is already an official Rajasthan Division.")
    terms = [clean_text(x)[:40] for x in (req.districts or []) if clean_text(x)]
    if not terms:
        terms = [name]
    CUSTOM_DIVISIONS_DB[name] = terms[:15]
    reevaluate_all_stores()
    mark_meta_dirty()
    schedule_save(2.0)
    record_user_event(admin["email"], "DIVISION_VIEW", f"Added custom division: {name} ({', '.join(terms[:5])})", ip=admin["ip"], device=admin["device"], actor_name=admin["name"])
    return {"ok": True, "name": name, "all": get_all_divisions()}


@app.delete("/api/divisions/{name}")
async def api_delete_division(name: str, admin: Dict[str, Any] = Depends(require_admin)):
    key = clean_text(name).strip()
    if key in RAJASTHAN_DIVISIONS:
        raise HTTPException(400, "Official Rajasthan Divisions cannot be deleted.")
    CUSTOM_DIVISIONS_DB.pop(key, None)
    DIVISION_LEADERS_DB.pop(key, None)
    reevaluate_all_stores()
    mark_meta_dirty()
    schedule_save(2.0)
    return {"ok": True, "all": get_all_divisions()}


# ---- Per-User AI Quota & Admin Limit Allotment ----
class SetAiLimitReq(BaseModel):
    email: str
    daily_limit: int


@app.get("/api/ai/quota")
async def api_ai_quota(user: Dict[str, Any] = Depends(require_user)):
    return {"ok": True, "providers": get_ai_providers_status() if user.get("is_admin") else {"any_ready": True}, **_user_ai_quota_info(user["email"])}


@app.post("/api/admin/ai-limit")
async def admin_set_ai_limit(req: SetAiLimitReq, admin: Dict[str, Any] = Depends(require_admin)):
    em = (req.email or "").strip().lower()
    if em not in USERS_DB:
        raise HTTPException(404, "User or Department ID not found.")
    lim = max(0, min(500, int(req.daily_limit)))
    USERS_DB[em]["ai_daily_limit"] = lim
    record_user_event(admin["email"], "ADMIN_GRANT", f"Set AI daily limit for {em} -> {lim}/day", ip=admin["ip"], device=admin["device"], actor_name=admin["name"])
    mark_auth_dirty(urgent=True)
    schedule_save(1.0)
    return {"ok": True, "email": em, "ai_daily_limit": lim}


# ---- Universal Intelligence Search (AI + Zero-Downtime Code Fallback + Historical Archive) ----
class AiSearchReq(BaseModel):
    q: str
    date: str = ""
    division: str = ""
    include_archive: bool = True
    verify_sentiment: bool = True
    code_only: bool = False  # Instant code-only live+archive fetch (uses 0 AI quota!)
    force: bool = False      # True ONLY when user explicitly clicks 'Re-Analyze Fresh'


@app.post("/api/ai/search")
async def api_ai_search(req: AiSearchReq, user: Dict[str, Any] = Depends(require_user)):
    q_clean = clean_text(req.q)[:100]
    div_key = resolve_division_name(req.division)
    if len(q_clean) < 2 and not div_key:
        raise HTTPException(400, "Please enter at least 2 characters or select a Division.")
    is_adm = bool(user.get("is_admin"))
    target_date = req.date.strip()

    # 0. INSTANT SHARED CACHE CHECK (Exact + Similar Bilingual Query Match -> 0 AI Tokens, 0 Quota, <5ms!)
    if not req.code_only and not req.force:
        cached_res, cache_meta = AI_SHARED_CACHE.lookup(
            kind="search", query=q_clean, division=div_key, date_str=target_date, allow_similar=True,
        )
        if cached_res is not None:
            out = dict(cached_res)
            out["cache_hit"] = True
            out["cache_info"] = cache_meta
            out["query"] = q_clean
            out["division"] = div_key or out.get("division", "")
            out["provider"] = _public_provider_label(out.get("provider", ""), is_adm, fallback=bool(out.get("ai_fallback")))
            out["quota"] = _user_ai_quota_info(user["email"])
            out["ai_status"] = get_ai_providers_status() if is_adm else {}
            return out

    # Single-flight lock so concurrent users clicking Analyze on the same topic NEVER fire 2 AI calls!
    sf_key = ai_cache_engine.build_canonical_key("search", q_clean, div_key, target_date)
    sf_lock = AI_SHARED_CACHE.get_lock(sf_key)
    async with sf_lock:
        if not req.code_only and not req.force:
            cached_res2, cache_meta2 = AI_SHARED_CACHE.lookup(
                kind="search", query=q_clean, division=div_key, date_str=target_date, allow_similar=True,
            )
            if cached_res2 is not None:
                out = dict(cached_res2)
                out["cache_hit"] = True
                out["cache_info"] = cache_meta2
                out["query"] = q_clean
                out["provider"] = _public_provider_label(out.get("provider", ""), is_adm, fallback=bool(out.get("ai_fallback")))
                out["quota"] = _user_ai_quota_info(user["email"])
                out["ai_status"] = get_ai_providers_status() if is_adm else {}
                return out

        quota = _user_ai_quota_info(user["email"]) if req.code_only else _consume_ai_quota(user["email"])

        # 1. Gather from Live Memory across all stored days + Manual Store FIRST (instant, 0ms!)
        pool_map: Dict[str, Dict[str, Any]] = {}
        for b in DAY_STORES.values():
            for sub in ("tweets", "media"):
                for iid, it in b[sub].items():
                    if iid not in HIDDEN_ITEM_IDS:
                        pool_map[iid] = it
        for iid, it in MANUAL_STORE.items():
            if iid not in HIDDEN_ITEM_IDS:
                pool_map[iid] = it

        def _filter_pool(pmap: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
            res_list: List[Dict[str, Any]] = []
            for it in sorted(pmap.values(), key=lambda x: x.get("ts", 0), reverse=True):
                if target_date and it.get("date_ist") != target_date:
                    continue
                if div_key and not item_matches_division(it, div_key):
                    continue
                hay = f"{it.get('text', '')} {it.get('author', '')} {it.get('handle', '')} {it.get('district', '')}"
                if q_clean and not _matches_smart_query(hay, q_clean):
                    continue
                res_list.append(it)
                if len(res_list) >= 40:
                    break
            return res_list

        internal_matched = _filter_pool(pool_map)

        # 2. Fast-Budgeted Historical Archive & Live Web Search:
        #    If dashboard already has >= 8 fresh posts on this topic, skip slow DDG/Wiki web scraping to save 5-10 seconds!
        core_q = _extract_clean_web_query(q_clean) if q_clean else ""
        sheet_hits_count = 0
        web_items: List[Dict[str, Any]] = []
        web_engines: List[str] = []
        need_web = (len(internal_matched) < ai_router_config.SKIP_WEB_IF_INTERNAL_MIN) or req.force
        need_sheet = bool(req.include_archive and GSHEET_WEBHOOK_URL and (len(internal_matched) < 12 or bool(target_date)))

        async def _bounded_gs():
            if not need_sheet:
                return []
            try:
                return await asyncio.wait_for(
                    gsheet_query_cached(
                        q=core_q or q_clean or (division_search_terms(div_key)[0] if div_key else ""),
                        date=target_date, limit=150,
                    ),
                    timeout=ai_router_config.GSHEET_SEARCH_BUDGET_S,
                )
            except Exception:
                return []

        async def _bounded_web():
            if not need_web:
                return ([], [])
            try:
                return await asyncio.wait_for(
                    _live_web_search_for_ai(
                        q_clean or (f"{div_key} Division Rajasthan news" if div_key else "Rajasthan latest news"),
                        div_key=div_key,
                    ),
                    timeout=ai_router_config.WEB_SEARCH_BUDGET_S,
                )
            except Exception:
                return ([], [])

        if need_sheet or need_web:
            gs_res, web_res = await asyncio.gather(_bounded_gs(), _bounded_web(), return_exceptions=True)
            if isinstance(gs_res, list) and gs_res:
                sheet_hits_count = len(gs_res)
                for it in gs_res:
                    if it.get("id") and it["id"] not in pool_map and it["id"] not in HIDDEN_ITEM_IDS:
                        pool_map[it["id"]] = it
                internal_matched = _filter_pool(pool_map)
            if isinstance(web_res, tuple):
                web_items, web_engines = web_res[0], web_res[1]
                if web_items:
                    for wit in web_items:
                        if div_key and wit.get("division") in ("", "Statewide"):
                            wit["division"] = div_key
                    ingest_items(web_items)
                    FEED_PAYLOAD_CACHE.clear()

        matched: List[Dict[str, Any]] = list(internal_matched)
        seen_m: Set[str] = {x["id"] for x in matched}
        seen_urls: Set[str] = {(x.get("url") or "").split("?")[0].lower() for x in matched if x.get("url")}
        for wit in web_items:
            wu = (wit.get("url") or "").split("?")[0].lower()
            if wit["id"] in seen_m or (wu and wu in seen_urls):
                continue
            seen_m.add(wit["id"])
            if wu:
                seen_urls.add(wu)
            matched.append(wit)
            if len(matched) >= 50:
                break

        pos = sum(1 for x in matched if x.get("sentiment") == "positive")
        neg = sum(1 for x in matched if x.get("sentiment") == "negative")
        neu = sum(1 for x in matched if x.get("sentiment") == "neutral")
        x_cnt = sum(1 for x in matched if x.get("source") == "X")
        arch_cnt = sum(1 for x in matched if x.get("_from_archive"))
        web_cnt = sum(1 for x in matched if x.get("_from_web_search"))

        # 3. Ultra-Fast Token-Compressed Multi-AI Call (uses ~60% fewer tokens + fastest healthy provider!)
        ai_fallback_mode = bool(req.code_only)
        admin_ai_note = ""
        ai_trace: Dict[str, Any] = {}
        raw_txt = ""
        provider = "Archive + Web Code Engine"
        parsed: Dict[str, Any] = {}

        if not req.code_only:
            brain_ctx = _build_ai_brain_context(max_tokens_n=8, max_fb=3)
            internal_ctx = ai_cache_engine.compress_items_for_prompt(internal_matched, max_items=10, max_chars=125, include_id=True)
            web_ctx = ai_cache_engine.compress_items_for_prompt([x for x in matched if x.get("_from_web_search")], max_items=8, max_chars=125, include_id=False)
            combined_ctx = ""
            if internal_ctx:
                combined_ctx += f"INTERNAL ({len(internal_matched)}):\n{internal_ctx}\n"
            if web_ctx:
                combined_ctx += f"LIVE WEB ({web_cnt}):\n{web_ctx}\n"
            if not combined_ctx:
                combined_ctx = "Answer directly using verified knowledge on this Rajasthan/India topic."

            sys_p = (
                "You are CIU Watch Rajasthan Intelligence AI. Be crisp, fast, factual. "
                "NEVER say 'not found' or 'no real-time access'. "
                "Sentiment perspective: Rajasthan Govt/BJP (welfare/action=POSITIVE; protest/failure/leak=NEGATIVE; routine=NEUTRAL).\n" + brain_ctx
            )
            usr_p = (
                f"Query: {q_clean or 'Division Overview'} | Div: {div_key or 'All RJ'} | Date: {target_date or 'Live'} | "
                f"Stats: {len(matched)} (+{pos}/-{neg}/={neu}, X:{x_cnt}, Web:{web_cnt})\n"
                f"{combined_ctx}\n"
                'Return strict JSON ONLY: {"summary": "2-4 crisp factual sentences", '
                '"key_points": ["fact 1", "fact 2", "fact 3"], '
                '"positive_highlights": ["..."], "negative_risks": ["..."], '
                '"action_advice": "1 crisp line", '
                '"sentiment_fixes": [{"id": "item_id", "sentiment": "positive|negative|neutral", "reason": "short"}]} (max 4 fixes)'
            )
            try:
                raw_txt, provider, ai_trace = await _call_ai_with_trace(
                    sys_p, usr_p, tier="fast", max_tokens=560, json_mode=True,
                    feature=f"AI Search ({(q_clean or div_key)[:26]})",
                    enable_grounding=(len(matched) < 3),
                    web_hits=web_cnt,
                )
                parsed = _parse_ai_json(raw_txt)
                if not parsed and not raw_txt:
                    raise HTTPException(502, "Empty AI response")
            except HTTPException as ai_exc:
                quota = _refund_ai_quota(user["email"])
                ai_fallback_mode = True
                provider = "Live Web + Archive Fallback"
                admin_ai_note = str(ai_exc.detail or "")[:240]
                log.warning("AI search fallback activated: %s", admin_ai_note)

        if ai_fallback_mode:
            parsed = _build_code_search_fallback(matched, q_clean, div_key, pos, neg, neu, x_cnt, arch_cnt)

        ai_fixes = parsed.get("sentiment_fixes") if isinstance(parsed.get("sentiment_fixes"), list) else []
        applied_fixes = 0
        if req.verify_sentiment and ai_fixes and not ai_fallback_mode:
            fix_map = {str(f.get("id")): str(f.get("sentiment", "")).lower() for f in ai_fixes if isinstance(f, dict) and str(f.get("sentiment", "")).lower() in ("positive", "negative", "neutral")}
            for it in matched:
                ns = fix_map.get(it["id"])
                if ns and ns != it.get("sentiment") and it["id"] not in ITEM_OVERRIDES:
                    it["ai_suggested_sentiment"] = ns
                    applied_fixes += 1

        record_user_event(
            user["email"], "AI_SEARCH",
            f'q="{q_clean or div_key}" div={div_key or "ALL"} force={req.force} -> {len(matched)} hits (web={web_cnt}, {provider})',
            ip=user["ip"], device=user["device"], actor_name=user["name"],
        )
        res_payload = {
            "ok": True,
            "cache_hit": False,
            "cache_info": {"cache_hit": False, "cached_at_ist": datetime.now(IST).strftime("%d %b, %I:%M %p IST")},
            "provider": provider,
            "ai_fallback": ai_fallback_mode,
            "query": q_clean,
            "division": div_key,
            "matched_count": len(matched),
            "web_hits": web_cnt,
            "web_engines": web_engines if is_adm else [],
            "sheet_hits": sheet_hits_count if is_adm else 0,
            "counts": {"positive": pos, "negative": neg, "neutral": neu, "x": x_cnt, "archive": arch_cnt, "web": web_cnt},
            "summary": parsed.get("summary") or raw_txt[:600],
            "key_points": parsed.get("key_points") or [],
            "positive_highlights": parsed.get("positive_highlights") or [],
            "negative_risks": parsed.get("negative_risks") or [],
            "action_advice": parsed.get("action_advice") or "",
            "sentiment_fixes": ai_fixes[:6],
            "applied_fixes": applied_fixes,
            "added_to_feed": len(web_items),
            "sources_links": [
                {
                    "id": x["id"], "title": (x.get("text") or "")[:140], "author": x.get("author") or x.get("source") or "News",
                    "source": x.get("source") or "NEWS", "url": x.get("url") or "",
                    "date_ist": x.get("date_ist") or "", "time_str": x.get("time_str") or "",
                    "sentiment": x.get("sentiment") or "neutral", "from_web": bool(x.get("_from_web_search")),
                }
                for x in matched if x.get("url")
            ][:18],
            "items": matched[:40],
        }
        # Save successful AI result into Shared Persistent Cache for ALL users (0 tokens next time!)
        if not req.code_only and not ai_fallback_mode:
            AI_SHARED_CACHE.store(
                kind="search", query=q_clean, payload=res_payload, division=div_key,
                date_str=target_date, saved_by=user["email"],
            )
            _schedule_ai_cache_persist()

        out_final = dict(res_payload)
        out_final["provider"] = _public_provider_label(provider, is_adm, fallback=ai_fallback_mode)
        out_final["admin_note"] = admin_ai_note if is_adm else ""
        out_final["ai_trace"] = ai_trace if is_adm else {}
        out_final["ai_status"] = get_ai_providers_status() if is_adm else {}
        out_final["quota"] = quota
        return out_final


# ---- Smart Search (Database First -> Automatic AI + Live Web Fallback if Not Found!) ----
class SmartSearchReq(BaseModel):
    q: str
    date: str = ""
    division: str = ""
    include_archive: bool = True
    force_ai: bool = False


@app.post("/api/smart-search")
async def api_smart_search(req: SmartSearchReq, user: Dict[str, Any] = Depends(require_user)):
    """
    Ultra-Fast (<= 2s) Typo-Tolerant Bilingual Multi-Source Smart Search:
      1) Auto-corrects spelling/typos (e.g. 'Amit sah' -> 'Amit Shah' + 'अमित शाह') & expands EN + HI.
      2) Searches ALL internal data (News, Papers, X, FB/IG, YouTube, Manual, Watchlist) in <40ms.
      3) If < 5 hits, runs a strict 1.6s parallel verification across Hindi/English News + X + FB + Sheet.
      4) Escalates to Multi-AI ONLY at the end if still 0 matches (or user explicitly clicked Force AI).
    """
    t0 = time.time()
    q_raw = clean_text(req.q)[:100]
    div_key = resolve_division_name(req.division)
    if len(q_raw) < 2 and not div_key:
        raise HTTPException(400, "Please enter at least 2 characters or select a Division.")
    is_adm = bool(user.get("is_admin"))
    target_date = req.date.strip()

    ac = autocorrect_query_smart(q_raw) if q_raw else {"original": "", "corrected": "", "was_corrected": False, "en_terms": [], "hi_terms": [], "all_terms": []}
    q_clean = ac["corrected"] or q_raw
    search_variants = ac["all_terms"] or ([q_clean] if q_clean else [])
    en_q = (ac["en_terms"][0] if ac["en_terms"] else q_clean)
    hi_q = (ac["hi_terms"][0] if ac["hi_terms"] else "")

    # Step 1: Instant in-memory search across ALL stored News, Papers, X, FB/IG, YouTube, Manual & Watchlist
    pool_map: Dict[str, Dict[str, Any]] = {}
    for b in DAY_STORES.values():
        for sub in ("tweets", "media"):
            for iid, it in b[sub].items():
                if iid not in HIDDEN_ITEM_IDS:
                    pool_map[iid] = it
    for iid, it in MANUAL_STORE.items():
        if iid not in HIDDEN_ITEM_IDS:
            pool_map[iid] = it
    for bucket in WATCH_CACHE.values():
        for iid, it in bucket.items():
            if iid not in HIDDEN_ITEM_IDS and iid not in pool_map:
                pool_map[iid] = it

    def _collect_matches(src_map: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
        out_m: List[Dict[str, Any]] = []
        for it in sorted(src_map.values(), key=lambda x: x.get("ts", 0), reverse=True):
            if target_date and it.get("date_ist") != target_date:
                continue
            if div_key and not item_matches_division(it, div_key):
                continue
            hay = f"{it.get('text', '')} {it.get('author', '')} {it.get('handle', '')} {it.get('district', '')} {it.get('department', '')}"
            if q_clean and not (_matches_smart_query(hay, q_clean) or matches_any_keyword(hay, search_variants)):
                continue
            out_m.append(it)
            if len(out_m) >= 50:
                break
        return out_m

    db_matched = _collect_matches(pool_map)
    sheet_hits = 0
    web_live_hits = 0

    # Step 2: If < 5 instant DB hits (or checking fresh News + X + FB), fire strict 1.6s parallel multi-source check!
    if len(db_matched) < 5 and not req.force_ai:
        core_q = _extract_clean_web_query(q_clean) if q_clean else ""
        live_tasks: List[Tuple[str, Awaitable[Any]]] = []
        if hi_q:
            live_tasks.append(("news_hi", asyncio.wait_for(_fetch_bing_news_rss(f"{hi_q} राजस्थान", lang="hi", source="NEWS", limit=12), timeout=1.6)))
        if en_q:
            live_tasks.append(("news_en", asyncio.wait_for(_fetch_bing_news_rss(f"{en_q} Rajasthan", lang="en", source="NEWS", limit=12), timeout=1.6)))
            if not hi_q:
                live_tasks.append(("news_hi2", asyncio.wait_for(_fetch_bing_news_rss(f"{en_q} राजस्थान", lang="hi", source="NEWS", limit=10), timeout=1.6)))
        if get_cookie_pool() and not is_x_search_paused() and time.time() >= X_CF_PAUSE_UNTIL:
            x_terms = list(dict.fromkeys([t for t in (en_q, hi_q) if t]))[:2]
            if x_terms:
                live_tasks.append(("x_live", asyncio.wait_for(get_x_filter_live(x_terms, False), timeout=1.6)))
        live_tasks.append(("fb_crawl", asyncio.wait_for(
            crawl_module.search_fb_via_crawler(
                en_q or hi_q or div_key, _sem_get, _sem_post, scope="all", rajasthan_only=True,
                max_items=8, force=False, window="7d", build_item_fn=build_item, enrich_fn=enrich_item,
            ),
            timeout=1.6,
        )))
        if req.include_archive and GSHEET_WEBHOOK_URL:
            live_tasks.append(("gsheet", asyncio.wait_for(
                gsheet_query_cached(q=core_q or q_clean or (division_search_terms(div_key)[0] if div_key else ""), date=target_date, limit=120),
                timeout=1.4,
            )))

        if live_tasks:
            res_live = await asyncio.gather(*(t for _, t in live_tasks), return_exceptions=True)
            fresh_to_ingest: List[Dict[str, Any]] = []
            for (tag, _), r_val in zip(live_tasks, res_live):
                rows_got: List[Dict[str, Any]] = []
                if isinstance(r_val, list):
                    rows_got = r_val
                elif isinstance(r_val, tuple) and isinstance(r_val[0], list):
                    rows_got = r_val[0]
                if tag == "gsheet":
                    sheet_hits += len(rows_got)
                elif tag.startswith("news") or tag == "fb_crawl":
                    web_live_hits += len(rows_got)
                for it in rows_got:
                    if isinstance(it, dict) and it.get("id") and it["id"] not in HIDDEN_ITEM_IDS:
                        if it.get("ts_approx") and not it.get("manual"):
                            continue
                        if it["id"] not in pool_map:
                            pool_map[it["id"]] = it
                            if tag != "gsheet":
                                fresh_to_ingest.append(it)
            if fresh_to_ingest:
                ingest_items(fresh_to_ingest)
            db_matched = _collect_matches(pool_map)

    elapsed_ms = int((time.time() - t0) * 1000)

    # Return immediately if ANY verified News/X/FB/DB records were found (0 AI credits used!)
    if len(db_matched) >= 1 and not req.force_ai:
        pos = sum(1 for x in db_matched if x.get("sentiment") == "positive")
        neg = sum(1 for x in db_matched if x.get("sentiment") == "negative")
        neu = sum(1 for x in db_matched if x.get("sentiment") == "neutral")
        x_cnt = sum(1 for x in db_matched if x.get("source") == "X")
        fb_cnt = sum(1 for x in db_matched if x.get("source") in ("FACEBOOK", "INSTAGRAM"))
        news_cnt = sum(1 for x in db_matched if x.get("source") in ("NEWS", "NEWSPAPER", "YOUTUBE"))
        arch_cnt = sum(1 for x in db_matched if x.get("_from_archive"))
        fb_obj = _build_code_search_fallback(db_matched, q_clean, div_key, pos, neg, neu, x_cnt, arch_cnt)
        record_user_event(
            user["email"], "SEARCH",
            f'[Smart Search {elapsed_ms}ms] q="{q_raw}"->"{q_clean}" div={div_key or "ALL"} -> {len(db_matched)} hits (News:{news_cnt} X:{x_cnt} FB:{fb_cnt})',
            ip=user["ip"], device=user["device"], actor_name=user["name"],
        )
        return {
            "ok": True,
            "source_mode": "database",
            "used_ai": False,
            "db_hits": len(db_matched),
            "elapsed_ms": elapsed_ms,
            "original_query": q_raw,
            "corrected_query": q_clean,
            "was_corrected": bool(ac.get("was_corrected")),
            "search_variants": search_variants,
            "provider": f"Fast News+X+FB Verify ({elapsed_ms}ms · 0 AI Credits)",
            "ai_fallback": True,
            "query": q_clean,
            "division": div_key,
            "matched_count": len(db_matched),
            "web_hits": web_live_hits,
            "sheet_hits": sheet_hits if is_adm else 0,
            "counts": {"positive": pos, "negative": neg, "neutral": neu, "x": x_cnt, "fb": fb_cnt, "news": news_cnt, "archive": arch_cnt, "web": web_live_hits},
            "summary": fb_obj.get("summary") or f"Found {len(db_matched)} bilingual verified record(s) across News, X & FB.",
            "key_points": fb_obj.get("key_points") or [],
            "positive_highlights": fb_obj.get("positive_highlights") or [],
            "negative_risks": fb_obj.get("negative_risks") or [],
            "action_advice": fb_obj.get("action_advice") or "",
            "sentiment_fixes": [],
            "added_to_feed": web_live_hits,
            "sources_links": [
                {
                    "id": x["id"], "title": (x.get("text") or "")[:140], "author": x.get("author") or x.get("source") or "News",
                    "source": x.get("source") or "NEWS", "url": x.get("url") or "",
                    "date_ist": x.get("date_ist") or "", "time_str": x.get("time_str") or "",
                    "sentiment": x.get("sentiment") or "neutral", "from_web": bool(x.get("_from_web_search")),
                }
                for x in db_matched if x.get("url")
            ][:18],
            "items": db_matched[:50],
            "quota": _user_ai_quota_info(user["email"]),
        }

    # Step 3 (Last Resort): 0 matches across News + X + FB + DB (or force_ai=True) -> Escalate to Fast AI!
    ai_res = await api_ai_search(
        AiSearchReq(
            q=q_clean, date=target_date, division=div_key,
            include_archive=req.include_archive, verify_sentiment=True, code_only=False,
        ),
        user=user,
    )
    ai_res["source_mode"] = "ai_fallback" if not req.force_ai else "ai_forced"
    ai_res["used_ai"] = not bool(ai_res.get("ai_fallback"))
    ai_res["db_hits"] = len(db_matched)
    ai_res["original_query"] = q_raw
    ai_res["corrected_query"] = q_clean
    ai_res["was_corrected"] = bool(ac.get("was_corrected"))
    ai_res["search_variants"] = search_variants
    ai_res["elapsed_ms"] = int((time.time() - t0) * 1000)
    return ai_res


# ---- Per-Card Ask AI + Deep Gather + Follow-Up Question (With Code Fallback!) ----
class AiExplainReq(BaseModel):
    item_id: str
    text: str = ""
    author: str = ""
    source: str = ""
    district: str = ""
    question: str = ""
    force: bool = False


@app.post("/api/ai/explain")
async def api_ai_explain(req: AiExplainReq, user: Dict[str, Any] = Depends(require_user)):
    is_adm = bool(user.get("is_admin"))
    q_extra = clean_text(req.question)[:120]

    # 0. Shared Persistent Cache Check (0 AI tokens, 0 quota on repeat click by ANY user!)
    if not req.force:
        cached_exp, cache_meta = AI_SHARED_CACHE.lookup(
            kind="explain", query=q_extra or req.item_id, division="", date_str="card", extra=req.item_id, allow_similar=bool(q_extra),
        )
        if cached_exp is not None:
            out = dict(cached_exp)
            out["cache_hit"] = True
            out["cache_info"] = cache_meta
            out["provider"] = _public_provider_label(out.get("provider", ""), is_adm, fallback=bool(out.get("ai_fallback")))
            out["quota"] = _user_ai_quota_info(user["email"])
            out["ai_status"] = get_ai_providers_status() if is_adm else {}
            return out

    quota = _consume_ai_quota(user["email"])
    it = _find_item(req.item_id)
    text = clean_text(it["text"] if it else req.text)[:500]
    author = (it.get("author") if it else req.author) or "Unknown"
    src = (it.get("source") if it else req.source) or "NEWS"
    dist = (it.get("district") if it else req.district) or "Rajasthan"
    cur_sent = (it.get("sentiment") if it else "neutral") or "neutral"
    if not text:
        raise HTTPException(404, "Post not found.")

    toks = extract_learning_tokens(text)
    kw_probe = " ".join(toks[:2]) if toks else dist
    related: List[Dict[str, Any]] = []
    seen_r: Set[str] = {req.item_id}
    if kw_probe:
        for b in DAY_STORES.values():
            for sub in ("tweets", "media"):
                for r_it in b[sub].values():
                    if r_it["id"] not in seen_r and r_it["id"] not in HIDDEN_ITEM_IDS and matches_any_keyword(r_it.get("text", ""), [kw_probe]):
                        seen_r.add(r_it["id"])
                        related.append(r_it)
                        if len(related) >= 6:
                            break
        if GSHEET_WEBHOOK_URL and len(related) < 4:
            try:
                gs_bg = await asyncio.wait_for(gsheet_query_cached(q=kw_probe, limit=15), timeout=3.0)
                for r_it in gs_bg:
                    if r_it["id"] not in seen_r and r_it["id"] not in HIDDEN_ITEM_IDS:
                        seen_r.add(r_it["id"])
                        related.append(r_it)
                        if len(related) >= 8:
                            break
            except Exception:
                pass

    web_hits_exp = 0
    if len(related) < 2 or q_extra:
        web_q = f"{q_extra[:60]} {kw_probe}".strip() if q_extra else f"{kw_probe} {dist}".strip()
        try:
            w_items, _ = await asyncio.wait_for(_live_web_search_for_ai(web_q), timeout=3.5)
            if w_items:
                ingest_items(w_items[:6])
                FEED_PAYLOAD_CACHE.clear()
            for wit in w_items[:5]:
                if wit["id"] not in seen_r:
                    seen_r.add(wit["id"])
                    related.append(wit)
                    web_hits_exp += 1
        except Exception:
            pass
    article_excerpt = ""
    item_url = (it.get("url") if it else "") or ""
    if item_url and src != "X" and not any(d in item_url.lower() for d in ("x.com/", "twitter.com/", "youtube.com/", "youtu.be/")):
        try:
            _is_fb_u = "facebook.com" in item_url.lower() or "fb.com" in item_url.lower()
            cr = await asyncio.wait_for(
                crawl_module.read_article_text(item_url, _sem_get, _sem_post, allow_js=_is_fb_u, max_chars=1600),
                timeout=12.0,
            )
            if cr.get("ok") and cr.get("text"):
                article_excerpt = f"\nFull Article / Post Text ({cr.get('engine','Web')}): {cr['text'][:1400]}"
        except Exception:
            pass
    related.sort(key=lambda x: x.get("ts", 0), reverse=True)
    bg_ctx = ai_cache_engine.compress_items_for_prompt(related, max_items=6, max_chars=120, include_id=False) or "Use post text & factual knowledge."
    if article_excerpt:
        bg_ctx = article_excerpt.strip() + "\n" + bg_ctx

    brain_ctx = _build_ai_brain_context(max_tokens_n=8, max_fb=3)
    sys_p = (
        "You are CIU Watch Rajasthan Intelligence AI. Be crisp & factual. "
        "NEVER reply 'not found'. Classify sentiment from Rajasthan Govt/BJP perspective (POSITIVE/NEGATIVE/NEUTRAL).\n" + brain_ctx
    )
    extra_q = f"\nFollow-up: {q_extra}" if q_extra else ""
    usr_p = (
        f"{src}|{author}|{dist}|cur={cur_sent.upper()}\nPost: {text}\n"
        f"Related ({len(related)}):\n{bg_ctx}{extra_q}\n"
        'Return strict JSON ONLY: {"verified_sentiment": "positive|negative|neutral", '
        '"sentiment_reason": "1 short line", '
        '"deep_summary": "2-3 crisp lines on background & impact", '
        '"key_facts": ["fact 1", "fact 2", "fact 3"], '
        '"recommended_action": "1 line"}'
    )
    ai_fallback = False
    raw_txt = ""
    admin_note = ""
    ai_trace: Dict[str, Any] = {}
    try:
        raw_txt, provider, ai_trace = await _call_ai_with_trace(
            sys_p, usr_p, tier="fast", max_tokens=420, json_mode=True,
            feature="Ask AI", enable_grounding=(len(related) < 2), web_hits=web_hits_exp,
        )
        parsed = _parse_ai_json(raw_txt)
    except HTTPException as ai_exc:
        quota = _refund_ai_quota(user["email"])
        ai_fallback = True
        provider = "Code Fallback Engine"
        admin_note = str(ai_exc.detail or "")[:200]
        parsed = _build_code_explain_fallback(text, author, src, dist, cur_sent, related)

    ver_sent = str(parsed.get("verified_sentiment") or cur_sent).strip().lower()
    if ver_sent not in ("positive", "negative", "neutral"):
        ver_sent = cur_sent

    record_user_event(user["email"], "AI_EXPLAIN", f"[{src}] {author}: {text[:80]} -> {ver_sent.upper()} ({provider})", ip=user["ip"], device=user["device"], actor_name=user["name"])
    exp_payload = {
        "ok": True,
        "cache_hit": False,
        "cache_info": {"cache_hit": False, "cached_at_ist": datetime.now(IST).strftime("%d %b, %I:%M %p IST")},
        "provider": provider,
        "ai_fallback": ai_fallback,
        "web_hits": web_hits_exp,
        "item_id": req.item_id,
        "current_sentiment": cur_sent,
        "verified_sentiment": ver_sent,
        "sentiment_changed": ver_sent != cur_sent,
        "sentiment_reason": parsed.get("sentiment_reason") or "",
        "deep_summary": parsed.get("deep_summary") or raw_txt[:500],
        "key_facts": parsed.get("key_facts") or [],
        "recommended_action": parsed.get("recommended_action") or "",
        "related_count": len(related),
        "added_to_feed": web_hits_exp,
        "item_url": item_url,
        "related_items": [
            {"id": r["id"], "source": r.get("source"), "author": r.get("author"), "date_ist": r.get("date_ist"), "time_str": r.get("time_str"), "sentiment": r.get("sentiment"), "text": r.get("text", "")[:180], "url": r.get("url", ""), "district": r.get("district", "Statewide"), "ts": r.get("ts", time.time()), "from_web": bool(r.get("_from_web_search"))}
            for r in related[:10]
        ],
    }
    if not ai_fallback:
        AI_SHARED_CACHE.store(
            kind="explain", query=q_extra or req.item_id, payload=exp_payload,
            division="", date_str="card", extra=req.item_id, saved_by=user["email"],
        )
        _schedule_ai_cache_persist()

    out_exp = dict(exp_payload)
    out_exp["provider"] = _public_provider_label(provider, is_adm, fallback=ai_fallback)
    out_exp["admin_note"] = admin_note if is_adm else ""
    out_exp["ai_trace"] = ai_trace if is_adm else {}
    out_exp["ai_status"] = get_ai_providers_status() if is_adm else {}
    out_exp["quota"] = quota
    return out_exp


class AiApplySentimentReq(BaseModel):
    item_id: str
    sentiment: str
    text: str = ""
    teach_brain: bool = True


@app.post("/api/ai/apply-sentiment")
async def api_ai_apply_sentiment(req: AiApplySentimentReq, user: Dict[str, Any] = Depends(require_user)):
    target = (req.sentiment or "").strip().lower()
    if target not in ("positive", "negative", "neutral"):
        raise HTTPException(400, "Invalid sentiment")
    it = _find_item(req.item_id)
    text = clean_text(it["text"] if it else req.text)
    if not text:
        raise HTTPException(404, "Post not found")
    ITEM_OVERRIDES[req.item_id] = {"sentiment": target, "by_user": f"AI+{user['email']}", "flagged": False, "ts": time.time()}
    if req.teach_brain:
        for tok in extract_learning_tokens(text)[:8]:
            rec = LEARNED_LEXICON.setdefault(tok, {"positive": 0.0, "negative": 0.0, "neutral": 0.0, "samples": 0, "quarantined": 0})
            rec[target] = round(float(rec.get(target, 0.0)) + 0.85, 2)
            rec["samples"] = int(rec.get("samples", 0)) + 1
    FEEDBACK_LOG.append({"ts": time.time(), "item_id": req.item_id, "by": f"AI:{user['email']}", "snippet": text[:100], "from": (it.get("sentiment") if it else ""), "to": target, "flagged": False, "tokens": extract_learning_tokens(text)[:3]})
    reevaluate_all_stores()
    if GSHEET_WEBHOOK_URL and it:
        GSHEET_SYNCED_IDS.discard(req.item_id)
        GSHEET_PENDING[req.item_id] = it
    mark_meta_dirty()
    schedule_save(2.0)
    return {"ok": True, "item_id": req.item_id, "sentiment": target, "message": f"Sentiment updated to {target.upper()} & saved to AI Brain!"}


# ---- Main Page Social Media & News Buzz Heatmap (Instant + AI Deep Analysis with Graceful Fallback) ----
def _enrich_heatmap_tile_metrics(tile: Dict[str, Any], pool: List[Dict[str, Any]]) -> Dict[str, Any]:
    sq = str(tile.get("search_query") or tile.get("topic") or "").strip()
    hits = [
        x for x in pool
        if matches_any_keyword(f"{x.get('text','')} {x.get('district','')} {x.get('author','')} {x.get('department','')}", [sq])
    ] if sq else []
    p_c = sum(1 for x in hits if x.get("sentiment") == "positive")
    n_c = sum(1 for x in hits if x.get("sentiment") == "negative")
    u_c = sum(1 for x in hits if x.get("sentiment") == "neutral")
    tot = len(hits) or max(1, int(tile.get("mentions") or 0))
    if hits:
        tile["mentions"] = len(hits)
        tile["positive"], tile["negative"], tile["neutral"] = p_c, n_c, u_c
    else:
        p_c, n_c, u_c = int(tile.get("positive") or 0), int(tile.get("negative") or 0), int(tile.get("neutral") or 0)
    tot_s = max(1, p_c + n_c + u_c)
    tile["pos_pct"] = round(p_c * 100 / tot_s)
    tile["neg_pct"] = round(n_c * 100 / tot_s)
    tile["neu_pct"] = max(0, 100 - tile["pos_pct"] - tile["neg_pct"])

    pc: Dict[str, int] = {}
    d_cnt: Dict[str, int] = {}
    l_cnt: Dict[str, int] = {}
    ldr_names = {ld["id"]: ld["name"] for ld in LEADERS_CONFIG}
    for x in hits:
        src = (x.get("source") or "NEWS").upper()
        pk = "X" if src == "X" else ("Paper" if src == "NEWSPAPER" else ("YouTube" if src == "YOUTUBE" else ("FB/IG" if src in ("FACEBOOK", "INSTAGRAM") else "Web")))
        pc[pk] = pc.get(pk, 0) + 1
        d = x.get("district") or "Statewide"
        if d != "Statewide":
            d_cnt[d] = d_cnt.get(d, 0) + 1
        for lid in (x.get("leaders") or []):
            if lid != "cmo":
                ln = ldr_names.get(lid, lid.title())
                l_cnt[ln] = l_cnt.get(ln, 0) + 1

    tile["platform_counts"] = pc
    tile["top_districts"] = [k for k, _ in sorted(d_cnt.items(), key=lambda kv: kv[1], reverse=True)[:3]]
    tile["top_leaders"] = [k for k, _ in sorted(l_cnt.items(), key=lambda kv: kv[1], reverse=True)[:3]]
    tile["sample_headline"] = (hits[0].get("text") or "")[:115] if hits else ""
    heat = int(tile.get("heat") or 50)
    if tile.get("sentiment") == "negative" and (heat >= 75 or n_c >= 5):
        tile["risk_level"] = "CRITICAL"
    elif tile.get("sentiment") == "negative":
        tile["risk_level"] = "ELEVATED"
    elif tile.get("sentiment") == "positive" and (heat >= 65 or p_c >= 4):
        tile["risk_level"] = "POSITIVE"
    else:
        tile["risk_level"] = "WATCH"
    return tile


def _build_quant_heatmap(pool: List[Dict[str, Any]], active_date: str, div_key: str, full_state_pool: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """
    Regional Multi-News & X Same-Story Heatmap + Live Incident Spike Engine:
      - Strictly excludes pure city/district names from topics.
      - Preserves complete readable news/tweet text (no '...' cutoffs).
      - Emits rich `live_ticker_posts` (up to 30 varied recent regional posts) so the vertical live stream cycles smoothly across many stories.
    """
    now_ts = time.time()
    state_pool = full_state_pool if full_state_pool is not None else pool

    story_clusters = _cluster_regional_stories(pool, max_clusters=12)
    ht = compute_rajasthan_hot_topics(pool, active_date=active_date, is_archive=False)
    ht_topics = [t for t in (ht.get("topics") or []) if t.get("kind") != "District" and not _is_city_only_label(t.get("topic", ""))]

    max_buzz = max(
        [float(c.get("buzz_score", 1.0)) for c in story_clusters] + [float(t.get("buzz_score", 1.0)) for t in ht_topics],
        default=1.0,
    )
    tiles: List[Dict[str, Any]] = []
    seen_tile_k: Set[str] = set()

    for cl in story_clusters[:8]:
        tk = compact_text(cl["title"])[:32]
        if not tk or tk in seen_tile_k:
            continue
        seen_tile_k.add(tk)
        heat = int(max(24, min(100, round((float(cl["buzz_score"]) / max_buzz) * 100))))
        x_part = f"𝕏 {cl['x_count']} tweets · " if cl["x_count"] else ""
        base_t = {
            "topic": cl["title"],
            "kind": "X + News Story" if cl["x_count"] >= 2 else "Regional Story",
            "is_story_cluster": True,
            "heat": heat,
            "sentiment": cl["sentiment"],
            "mentions": cl["total"],
            "x_count": cl["x_count"],
            "positive": cl["pos"],
            "negative": cl["neg"],
            "neutral": cl["neu"],
            "recent_3h": cl["r3h"],
            "r45": cl["r45"],
            "is_surging": bool(cl["is_surging"]),
            "platforms": cl["platforms"],
            "platform_counts": cl["platform_counts"],
            "top_districts": cl["top_districts"],
            "search_query": cl["search_query"],
            "why_hot": f"{x_part}{cl['total']} matching posts ({cl['unique_voices']} voices) across {', '.join(cl['platforms'] or ['Social'])}",
            "stream_posts": cl["stream_posts"][:12],
        }
        tiles.append(_enrich_heatmap_tile_metrics(base_t, pool))

    for t in ht_topics:
        if len(tiles) >= 12:
            break
        tk = compact_text(t["topic"])[:32]
        if not tk or tk in seen_tile_k or _is_city_only_label(t["topic"]):
            continue
        seen_tile_k.add(tk)
        heat = int(max(18, min(100, round((float(t.get("buzz_score", 0)) / max_buzz) * 100))))
        base_t = {
            "topic": t["topic"],
            "kind": t.get("kind", "Issue / Topic"),
            "heat": heat,
            "sentiment": t.get("sentiment", "neutral"),
            "mentions": t.get("total_mentions", 0),
            "positive": t.get("positive", 0),
            "negative": t.get("negative", 0),
            "neutral": t.get("neutral", 0),
            "recent_3h": t.get("recent_3h", 0),
            "is_surging": bool(t.get("is_surging")),
            "platforms": t.get("platforms", []),
            "search_query": t.get("search_query", t["topic"]),
            "why_hot": f"{t.get('total_mentions', 0)} posts ({t.get('unique_voices', 0)} voices) across {', '.join(t.get('platforms', []) or ['Social'])}",
        }
        tiles.append(_enrich_heatmap_tile_metrics(base_t, pool))

    dist_buckets: Dict[str, List[Dict[str, Any]]] = {}
    div_buckets: Dict[str, List[Dict[str, Any]]] = {d: [] for d in RAJASTHAN_DIVISIONS}
    for it in state_pool:
        if _PROMO_SPAM_RX.search(it.get("text") or ""):
            continue
        d = it.get("district") or "Statewide"
        dv = it.get("division") or detect_division(d, it.get("text", ""))
        if d != "Statewide":
            dist_buckets.setdefault(d, []).append(it)
        if dv in div_buckets:
            div_buckets[dv].append(it)

    district_heat: List[Dict[str, Any]] = []
    live_spikes: List[Dict[str, Any]] = []

    for d_name, d_items in dist_buckets.items():
        dv_of_d = _DISTRICT_TO_DIVISION.get(d_name) or detect_division(d_name, "")
        tot = len(d_items)
        pos = sum(1 for x in d_items if x.get("sentiment") == "positive")
        neg = sum(1 for x in d_items if x.get("sentiment") == "negative")
        neu = max(0, tot - pos - neg)
        x_cnt = sum(1 for x in d_items if x.get("source") == "X")
        r45 = sum(1 for x in d_items if 0 <= (now_ts - float(x.get("ts") or 0.0)) <= 2700)
        r2h = sum(1 for x in d_items if 0 <= (now_ts - float(x.get("ts") or 0.0)) <= 7200)
        neg45 = sum(1 for x in d_items if x.get("sentiment") == "negative" and 0 <= (now_ts - float(x.get("ts") or 0.0)) <= 2700)

        d_clusters = _cluster_regional_stories(d_items, max_clusters=4)
        top_cl = d_clusters[0] if d_clusters else None
        if top_cl:
            top_iss = top_cl["title"]
            top_iss_q = top_cl["search_query"]
        else:
            sub_t = _extract_district_topics(d_items, max_topics=1)
            if sub_t and not _is_city_only_label(sub_t[0]["topic"]):
                top_iss = sub_t[0]["topic"]
                top_iss_q = sub_t[0]["search_query"]
            else:
                best_single = sorted(
                    d_items,
                    key=lambda x: (1 if x.get("sentiment") == "negative" else 0, int(x.get("likes") or 0) + int(x.get("retweets") or 0), float(x.get("ts") or 0.0)),
                    reverse=True,
                )[0]
                top_iss = _clean_story_headline(best_single.get("text") or "")
                top_iss_q = _cluster_search_query(_strip_city_from_sig(_story_signature(best_single)), top_iss) or d_name

        spike_cl = None
        for cl in d_clusters:
            if cl["is_incident"] and (cl["r45"] >= 2 or cl["r2h"] >= 3 or cl["neg"] >= 2):
                spike_cl = cl
                break
        if spike_cl is None:
            for cl in d_clusters:
                if (cl["unique_voices"] >= 2) and ((cl["x_count"] >= 3 and cl["r2h"] >= 2) or (cl["total"] >= 4 and len(cl["platforms"]) >= 2 and cl["r2h"] >= 2)):
                    if not _SPORTS_ENT_RX.search(cl["title"]):
                        spike_cl = cl
                        break

        spike_level = "NONE"
        spike_type = ""
        vel = 1.0
        uniq_d_authors = {str(x.get("handle") or x.get("author") or "").lower() for x in d_items if (x.get("handle") or x.get("author"))}
        if spike_cl:
            vel = max(1.4, float(spike_cl["velocity"] or 1.5))
            if spike_cl["is_incident"] and (spike_cl["r45"] >= 2 or spike_cl["neg"] >= 3 or spike_cl["total"] >= 5):
                spike_level = "CRITICAL"
                spike_type = "INCIDENT"
            else:
                spike_level = "SURGE"
                spike_type = "INCIDENT" if spike_cl["is_incident"] else "X_VIRAL"
        elif len(uniq_d_authors) >= 2 and (neg45 >= 2 or (r45 >= 3 and neg >= 2)):
            older_d = max(0, tot - r45)
            vel = round(r45 / max(0.5, older_d / 12.0), 1)
            spike_level = "CRITICAL" if neg45 >= 2 else "SURGE"
            spike_type = "INCIDENT"

        if spike_cl and spike_cl.get("stream_posts"):
            d_stream = spike_cl["stream_posts"][:15]
        elif top_cl and top_cl.get("stream_posts"):
            d_stream = top_cl["stream_posts"][:15]
        else:
            d_stream = [_pack_stream_post(x) for x in sorted(d_items, key=lambda x: (1 if x.get("sentiment") == "negative" else 0, float(x.get("ts") or 0.0)), reverse=True)[:12]]

        latest_hl = d_stream[0]["text"] if d_stream else ""
        compact_issues = [
            {
                "title": cl["title"], "search_query": cl["search_query"],
                "total": cl["total"], "x_count": cl["x_count"],
                "pos": cl["pos"], "neg": cl["neg"], "neu": cl["neu"],
                "sentiment": cl["sentiment"], "r45": cl["r45"],
                "platforms": cl["platforms"], "is_incident": cl["is_incident"],
                "stream_posts": cl["stream_posts"][:12],
            }
            for cl in d_clusters[:3]
        ]

        district_heat.append({
            "district": d_name, "division": dv_of_d,
            "total": tot, "x_count": x_cnt, "pos": pos, "neg": neg, "neu": neu,
            "r45": r45, "r2h": r2h, "neg45": neg45,
            "top_issue": top_iss, "top_issue_query": top_iss_q,
            "issues": compact_issues,
            "spike_level": spike_level, "spike_type": spike_type, "velocity": vel,
            "latest_headline": latest_hl,
            "stream_posts": d_stream,
        })

        if spike_level != "NONE":
            sp_story = spike_cl["title"] if spike_cl else top_iss
            sp_q = spike_cl["search_query"] if spike_cl else top_iss_q
            sp_posts = spike_cl["stream_posts"] if spike_cl else d_stream
            live_spikes.append({
                "id": f"sp_{d_name.lower()}_{hid(sp_story)[:8]}",
                "district": d_name,
                "division": dv_of_d,
                "story": sp_story,
                "search_query": sp_q,
                "spike_level": spike_level,
                "spike_type": spike_type or "INCIDENT",
                "total": spike_cl["total"] if spike_cl else tot,
                "x_count": spike_cl["x_count"] if spike_cl else x_cnt,
                "r45": spike_cl["r45"] if spike_cl else r45,
                "r2h": spike_cl["r2h"] if spike_cl else r2h,
                "neg": spike_cl["neg"] if spike_cl else neg,
                "pos": spike_cl["pos"] if spike_cl else pos,
                "velocity": vel,
                "platforms": spike_cl["platforms"] if spike_cl else sorted({_platform_bucket(x.get("source", "NEWS")) for x in d_items}),
                "latest_headline": sp_posts[0]["text"] if sp_posts else latest_hl,
                "stream_posts": sp_posts[:18],
            })

    if not live_spikes and story_clusters:
        for cl in story_clusters[:4]:
            if cl["total"] >= 2 and (cl["unique_voices"] >= 2 or len(cl["platforms"]) >= 2) and not _SPORTS_ENT_RX.search(cl["title"]):
                d0 = cl["top_districts"][0] if cl["top_districts"] else (div_key or "Jaipur")
                dv0 = _DISTRICT_TO_DIVISION.get(d0) or div_key or "Jaipur"
                live_spikes.append({
                    "id": f"sp_st_{hid(cl['title'])[:8]}",
                    "district": d0,
                    "division": dv0,
                    "story": cl["title"],
                    "search_query": cl["search_query"],
                    "spike_level": "CRITICAL" if (cl["is_incident"] and cl["neg"] >= 2) else "SURGE",
                    "spike_type": "INCIDENT" if cl["is_incident"] else "X_VIRAL",
                    "total": cl["total"],
                    "x_count": cl["x_count"],
                    "r45": cl["r45"],
                    "r2h": cl["r2h"],
                    "neg": cl["neg"],
                    "pos": cl["pos"],
                    "velocity": max(1.3, float(cl["velocity"] or 1.5)),
                    "platforms": cl["platforms"],
                    "latest_headline": cl["stream_posts"][0]["text"] if cl["stream_posts"] else cl["title"],
                    "stream_posts": cl["stream_posts"][:18],
                })

    live_spikes.sort(
        key=lambda s: (1 if s["spike_level"] == "CRITICAL" else 0, 1 if s["spike_type"] == "INCIDENT" else 0, s["r45"], s["x_count"], s["total"]),
        reverse=True,
    )
    district_heat.sort(key=lambda x: (1 if x["spike_level"] == "CRITICAL" else 0, x["x_count"], x["neg"], x["total"]), reverse=True)

    # Build a rich, diverse 30-post Live Ticker Queue across ALL spikes + top stories + recent regional news/X
    live_ticker_posts: List[Dict[str, Any]] = []
    seen_tk_ids: Set[str] = set()
    seen_tk_txts: Set[str] = set()

    def _add_ticker_post(p: Dict[str, Any]):
        if len(live_ticker_posts) >= 30:
            return
        pid = p.get("id") or ""
        txt = p.get("text") or ""
        if not txt or len(txt) < 15 or _PROMO_SPAM_RX.search(txt):
            return
        tk = compact_text(txt)[:55]
        if (pid and pid in seen_tk_ids) or (tk and tk in seen_tk_txts):
            return
        if pid:
            seen_tk_ids.add(pid)
        if tk:
            seen_tk_txts.add(tk)
        live_ticker_posts.append(p)

    for sp in live_spikes[:6]:
        for p in (sp.get("stream_posts") or [])[:5]:
            _add_ticker_post(p)
    for cl in story_clusters[:10]:
        for p in (cl.get("stream_posts") or [])[:4]:
            _add_ticker_post(p)
    for it in sorted(pool, key=lambda x: (1 if x.get("sentiment") == "negative" else 0, float(x.get("ts") or 0.0)), reverse=True)[:80]:
        if len(live_ticker_posts) >= 30:
            break
        _add_ticker_post(_pack_stream_post(it))

    div_heat: List[Dict[str, Any]] = []
    for dv_name, dv_items in div_buckets.items():
        tot = len(dv_items)
        pos = sum(1 for x in dv_items if x.get("sentiment") == "positive")
        neg = sum(1 for x in dv_items if x.get("sentiment") == "negative")
        neu = max(0, tot - pos - neg)
        x_cnt = sum(1 for x in dv_items if x.get("source") == "X")
        r45 = sum(1 for x in dv_items if 0 <= (now_ts - float(x.get("ts") or 0.0)) <= 2700)
        dv_clusters = _cluster_regional_stories(dv_items, max_clusters=3) if dv_items else []
        top_iss = dv_clusters[0]["title"] if dv_clusters else ""
        top_iss_q = dv_clusters[0]["search_query"] if dv_clusters else ""
        if not top_iss and dv_items:
            st_sub = _extract_district_topics(dv_items, max_topics=1)
            if st_sub and not _is_city_only_label(st_sub[0]["topic"]):
                top_iss, top_iss_q = st_sub[0]["topic"], st_sub[0]["search_query"]
        sp_cnt = sum(1 for s in live_spikes if s["division"] == dv_name)
        rl = "CRITICAL" if (sp_cnt > 0 or neg >= 6) else ("ELEVATED" if neg >= 3 else ("POSITIVE" if pos > neg and pos >= 3 else ("ACTIVE" if tot > 0 else "WATCH")))
        div_heat.append({
            "division": dv_name, "total": tot, "x_count": x_cnt, "neg": neg, "pos": pos, "neu": neu,
            "r45": r45, "spike_count": sp_cnt,
            "top_issue": top_iss, "top_issue_query": top_iss_q,
            "issues": [
                {"title": c["title"], "search_query": c["search_query"], "total": c["total"], "x_count": c["x_count"], "sentiment": c["sentiment"], "neg": c["neg"]}
                for c in dv_clusters[:3]
            ],
            "risk_level": rl,
        })
    div_heat.sort(key=lambda x: (x["spike_count"], x["total"], x["neg"]), reverse=True)

    return {
        "ok": True,
        "date": active_date,
        "division": div_key,
        "ai_enhanced": False,
        "ai_headline": "",
        "scanned": len(pool),
        "updated_at": datetime.now(IST).strftime("%I:%M %p IST"),
        "tiles": tiles,
        "division_heat": div_heat,
        "district_heat": district_heat[:41],
        "live_spikes": live_spikes[:10],
        "live_ticker_posts": live_ticker_posts[:30],
    }


@app.get("/api/ai/heatmap")
async def api_ai_heatmap(
    date: str = Query(default=""),
    division: str = Query(default=""),
    use_ai: bool = Query(default=False),
    force: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    is_adm = bool(user.get("is_admin"))
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    dw = validate_date(date, today_str)
    is_archive = dw is not None and dw[0] != today_str
    active_date = dw[0] if is_archive else today_str
    div_key = resolve_division_name(division)

    if is_archive:
        await ensure_day_loaded(active_date)
        b = _day_bucket(active_date)
        pool = list(b["tweets"].values()) + list(b["media"].values()) + [m for m in MANUAL_STORE.values() if m.get("date_ist") == active_date]
    else:
        now_ts = time.time()
        pool_by_id: Dict[str, Dict[str, Any]] = {}
        for it_hm in (
            all_recent_tweets(now_ts, hours_back=24)
            + all_recent_media(now_ts, hours_back=48)
            + [m for m in MANUAL_STORE.values() if m.get("ts", 0) >= now_ts - 48 * 3600]
        ):
            if it_hm.get("id"):
                pool_by_id[it_hm["id"]] = it_hm
        # Merge ALL 7 Divisions' sticky caches + warm div_web/div_paper caches so switching away from a division NEVER erases it from Heatmap!
        for dk_hm, lg_hm in list(DIVISION_LAST_GOOD_CACHE.items()):
            if (now_ts - float(lg_hm.get("ts", 0))) <= 24 * 3600:
                for it_hm in (lg_hm.get("x") or []) + (lg_hm.get("media") or []):
                    if isinstance(it_hm, dict) and it_hm.get("id") and it_hm["id"] not in pool_by_id:
                        pool_by_id[it_hm["id"]] = it_hm
        for dk_hm in RAJASTHAN_DIVISIONS.keys():
            for pfx_hm in ("div_web", "div_paper", "div_yt"):
                ent_hm = CACHE.get(f"{pfx_hm}:{dk_hm}:live")
                if ent_hm and isinstance(ent_hm.get("val"), list):
                    for it_hm in ent_hm["val"]:
                        if isinstance(it_hm, dict) and it_hm.get("id") and it_hm["id"] not in pool_by_id:
                            pool_by_id[it_hm["id"]] = it_hm
        pool = list(pool_by_id.values())

    full_state_pool = [it for it in pool if it["id"] not in HIDDEN_ITEM_IDS] if HIDDEN_ITEM_IDS else list(pool)
    if div_key:
        pool = [it for it in full_state_pool if item_matches_division(it, div_key)]
    else:
        pool = full_state_pool

    base_hm = _build_quant_heatmap(pool, active_date, div_key, full_state_pool=full_state_pool)

    # 1. Shared Persistent AI Heatmap Cache (RAM + Upstash Redis -> 0 AI Tokens, 0 Quota on repeat clicks!)
    if not force:
        cached_hm, cache_meta = AI_SHARED_CACHE.lookup(
            kind="heatmap", query=div_key or "all_rajasthan", division=div_key, date_str=active_date, allow_similar=False,
        )
        if cached_hm is not None:
            out = dict(cached_hm)
            out["cache_hit"] = True
            out["cache_info"] = cache_meta
            out["provider"] = _public_provider_label(out.get("provider", ""), is_adm, fallback=False)
            out["division_heat"] = base_hm["division_heat"]
            out["district_heat"] = base_hm["district_heat"]
            out["live_spikes"] = base_hm["live_spikes"]
            out["live_ticker_posts"] = base_hm["live_ticker_posts"]
            out["quota"] = _user_ai_quota_info(user["email"])
            return out

    if not use_ai:
        base_hm["cache_hit"] = False
        base_hm["quota"] = _user_ai_quota_info(user["email"])
        return base_hm

    # Single-flight lock so concurrent users clicking AI Analyze don't double-spend tokens!
    sf_lock = AI_SHARED_CACHE.get_lock(f"hm:{active_date}:{div_key or 'ALL'}")
    async with sf_lock:
        if not force:
            cached_hm2, cache_meta2 = AI_SHARED_CACHE.lookup(
                kind="heatmap", query=div_key or "all_rajasthan", division=div_key, date_str=active_date, allow_similar=False,
            )
            if cached_hm2 is not None:
                out = dict(cached_hm2)
                out["cache_hit"] = True
                out["cache_info"] = cache_meta2
                out["provider"] = _public_provider_label(out.get("provider", ""), is_adm, fallback=False)
                out["division_heat"] = base_hm["division_heat"]
                out["district_heat"] = base_hm["district_heat"]
                out["live_spikes"] = base_hm["live_spikes"]
                out["live_ticker_posts"] = base_hm["live_ticker_posts"]
                out["quota"] = _user_ai_quota_info(user["email"])
                return out

        quota = _consume_ai_quota(user["email"])
        top_ranked = sorted(pool, key=lambda x: (x.get("likes", 0) + x.get("retweets", 0), x.get("ts", 0)), reverse=True)
        # Token-compressed top 18 unique posts (60% fewer tokens & 3x faster!)
        sample_lines = ai_cache_engine.compress_items_for_prompt(top_ranked, max_items=18, max_chars=115, include_id=False) or "Minimal posts."

        brain_ctx = _build_ai_brain_context(max_tokens_n=6, max_fb=2)
        sys_p = (
            "You are CIU Watch Rajasthan Buzz Heatmap Analyst. "
            "Identify top hot issues on social media & news and assign heat (1-100) and sentiment (Govt/BJP perspective).\n" + brain_ctx
        )
        usr_p = (
            f"Scope: {div_key + ' Div' if div_key else 'All RJ'} | Date: {active_date} | Posts: {len(pool)}\n"
            f"Quant Topics: {', '.join(t['topic'] + '(' + str(t['mentions']) + ')' for t in base_hm['tiles'][:8])}\n"
            f"Top Posts:\n{sample_lines}\n"
            'Return strict JSON ONLY: {"ai_headline": "1-2 crisp sentences on biggest buzz today", '
            '"tiles": [{"topic": "2-4 word issue", "heat": 85, "sentiment": "negative|positive|neutral", '
            '"why_hot": "1 short line", "search_query": "1-2 word filter"}]} (6-8 tiles sorted by heat desc)'
        )
        try:
            raw_txt, provider, _ = await _call_ai_with_trace(sys_p, usr_p, tier="fast", max_tokens=520, json_mode=True, feature="AI Heatmap")
            parsed = _parse_ai_json(raw_txt)
        except HTTPException as ai_exc:
            quota = _refund_ai_quota(user["email"])
            top_names = ", ".join(t["topic"] for t in base_hm["tiles"][:3]) or "regional developments"
            base_hm["ai_headline"] = f"Live Buzz Summary ({div_key + ' Division' if div_key else 'All Rajasthan'}): Highest discussion around {top_names}."
            base_hm["ai_fallback"] = True
            base_hm["cache_hit"] = False
            base_hm["provider"] = _public_provider_label("Code Fallback Engine", is_adm, fallback=True)
            base_hm["admin_note"] = str(ai_exc.detail or "")[:180] if is_adm else ""
            base_hm["quota"] = quota
            return base_hm

        ai_tiles_raw = parsed.get("tiles") if isinstance(parsed.get("tiles"), list) else []
        merged_tiles = []
        for t in ai_tiles_raw[:8]:
            if not isinstance(t, dict) or not t.get("topic"):
                continue
            sq = clean_text(str(t.get("search_query") or t.get("topic")))[:40]
            hits = [x for x in pool if matches_any_keyword(f"{x.get('text','')} {x.get('district','')} {x.get('author','')}", [sq])]
            p_c = sum(1 for x in hits if x.get("sentiment") == "positive")
            n_c = sum(1 for x in hits if x.get("sentiment") == "negative")
            u_c = sum(1 for x in hits if x.get("sentiment") == "neutral")
            sent = str(t.get("sentiment") or "neutral").strip().lower()
            if sent not in ("positive", "negative", "neutral"):
                sent = "negative" if n_c > max(p_c, u_c) else ("positive" if p_c > max(n_c, u_c) else "neutral")
            merged_tiles.append(_enrich_heatmap_tile_metrics({
                "topic": clean_text(str(t["topic"]))[:50],
                "kind": "AI Buzz",
                "heat": max(15, min(100, int(t.get("heat") or 60))),
                "sentiment": sent,
                "mentions": len(hits),
                "positive": p_c, "negative": n_c, "neutral": u_c,
                "is_surging": int(t.get("heat") or 0) >= 75,
                "platforms": sorted({_platform_bucket(x.get("source", "")) for x in hits}),
                "search_query": sq,
                "why_hot": clean_text(str(t.get("why_hot") or ""))[:140],
            }, pool))

        result = {
            "ok": True,
            "cache_hit": False,
            "cache_info": {"cache_hit": False, "cached_at_ist": datetime.now(IST).strftime("%d %b, %I:%M %p IST")},
            "date": active_date,
            "division": div_key,
            "ai_enhanced": True,
            "provider": provider,
            "ai_headline": clean_text(str(parsed.get("ai_headline") or ""))[:320],
            "scanned": len(pool),
            "updated_at": datetime.now(IST).strftime("%I:%M %p IST"),
            "tiles": merged_tiles or base_hm["tiles"],
            "division_heat": base_hm["division_heat"],
            "district_heat": base_hm["district_heat"],
        }
        AI_SHARED_CACHE.store(
            kind="heatmap", query=div_key or "all_rajasthan", payload=result, division=div_key,
            date_str=active_date, saved_by=user["email"],
        )
        _schedule_ai_cache_persist()
        record_user_event(user["email"], "AI_HEATMAP", f"AI Heatmap ({div_key or 'All RJ'}) force={force} via {provider}", ip=user["ip"], device=user["device"], actor_name=user["name"])
        out_res = dict(result)
        out_res["provider"] = _public_provider_label(provider, is_adm, fallback=False)
        return {**out_res, "quota": quota}


@app.get("/api/heatmap/posts")
async def api_heatmap_posts(
    q: str = Query(default=""),
    division: str = Query(default=""),
    district: str = Query(default=""),
    leader: str = Query(default=""),
    sentiment: str = Query(default=""),
    source: str = Query(default="ALL"),
    date: str = Query(default=""),
    limit: int = Query(default=120, ge=10, le=300),
    user: Dict[str, Any] = Depends(require_user),
):
    """Interactive Heatmap Drill-Down: Returns exact matching posts when user clicks any tile, sentiment bar, platform pill, district, or division."""
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    dw = validate_date(date, today_str)
    is_archive = dw is not None and dw[0] != today_str
    active_date = dw[0] if is_archive else today_str
    div_key = resolve_division_name(division)

    if is_archive:
        await ensure_day_loaded(active_date)
        b = _day_bucket(active_date)
        pool = list(b["tweets"].values()) + list(b["media"].values()) + [m for m in MANUAL_STORE.values() if m.get("date_ist") == active_date]
    else:
        now_ts = time.time()
        pool = all_recent_tweets(now_ts, hours_back=24) + all_recent_media(now_ts, hours_back=24) + [m for m in MANUAL_STORE.values() if m.get("ts", 0) >= now_ts - 86400]

    q_clean = clean_text(q)[:80]
    dist_f = clean_text(district).strip().lower()
    ldr_f = clean_text(leader).strip().lower()
    sent_f = (sentiment or "").strip().lower()
    if sent_f not in ("positive", "negative", "neutral"):
        sent_f = ""
    src_f = (source or "ALL").strip().upper()

    matched: List[Dict[str, Any]] = []
    pos_c = neg_c = neu_c = 0
    plat_counts: Dict[str, int] = {}
    seen_ids: Set[str] = set()

    for it in sorted(pool, key=lambda x: float(x.get("ts", 0)), reverse=True):
        if it["id"] in HIDDEN_ITEM_IDS or it["id"] in seen_ids:
            continue
        if div_key and not item_matches_division(it, div_key):
            continue
        if dist_f and (it.get("district") or "").lower() != dist_f and dist_f not in (it.get("text") or "").lower():
            continue
        if ldr_f:
            ldr_hay = f"{' '.join(it.get('leaders') or [])} {it.get('author','')} {it.get('text','')}".lower()
            if ldr_f not in ldr_hay and not matches_any_keyword(ldr_hay, [ldr_f]):
                continue
        if q_clean and not matches_any_keyword(f"{it.get('text','')} {it.get('district','')} {it.get('author','')} {it.get('department','')}", [q_clean]):
            continue
        rsrc = (it.get("source") or "NEWS").upper()
        if src_f == "X" and rsrc != "X":
            continue
        if src_f == "WEB" and rsrc != "NEWS":
            continue
        if src_f == "PAPER" and rsrc != "NEWSPAPER":
            continue
        if src_f == "YOUTUBE" and rsrc != "YOUTUBE":
            continue
        if src_f in ("FB", "FB/IG", "SOCIAL") and rsrc not in ("FACEBOOK", "INSTAGRAM"):
            continue
        seen_ids.add(it["id"])
        s = it.get("sentiment", "neutral")
        if s == "positive":
            pos_c += 1
        elif s == "negative":
            neg_c += 1
        else:
            neu_c += 1
        pk = "X" if rsrc == "X" else ("Paper" if rsrc == "NEWSPAPER" else ("YouTube" if rsrc == "YOUTUBE" else ("FB/IG" if rsrc in ("FACEBOOK", "INSTAGRAM") else "Web")))
        plat_counts[pk] = plat_counts.get(pk, 0) + 1
        if sent_f and s != sent_f:
            continue
        matched.append(it)

    return {
        "ok": True,
        "date": active_date,
        "q": q_clean,
        "division": div_key,
        "district": district,
        "leader": leader,
        "sentiment": sent_f or "all",
        "source": src_f,
        "total": len(matched),
        "totals": {"positive": pos_c, "negative": neg_c, "neutral": neu_c},
        "platform_counts": plat_counts,
        "items": matched[:limit],
    }


# ---- 1-PER-DAY ULTRA-LOW-CREDIT DAILY DIVISION & DISTRICT HOT-TOPIC AI DIGEST ----
def _extract_district_topics(items: List[Dict[str, Any]], max_topics: int = 3) -> List[Dict[str, Any]]:
    """Zero-credit deterministic topic & hashtag extractor for a district/division."""
    counts: Dict[str, Dict[str, Any]] = {}
    tag_rx = re.compile(r"#[\w\u0900-\u097F]{2,32}")
    for it in items:
        txt = it.get("text", "")
        low = txt.lower()
        sent = it.get("sentiment", "neutral")
        hit_any = False
        for code, rx in _TOPIC_CANON_RX:
            if rx.search(low):
                lbl = _HOT_TOPIC_LABELS.get(code, code.replace("T:", "").title())
                sq = lbl.split("/")[0].split("&")[0].strip()
                r = counts.setdefault(code, {"topic": lbl, "search_query": sq, "count": 0, "pos": 0, "neg": 0, "neu": 0})
                r["count"] += 1
                r["pos" if sent == "positive" else ("neg" if sent == "negative" else "neu")] += 1
                hit_any = True
        for tg in set(tag_rx.findall(txt)):
            tl = tg.lower()
            if tl in ("#rajasthan", "#राजस्थान", "#india", "#news", "#breaking", "#jaipur", "#जयपुर"):
                continue
            r = counts.setdefault(f"TAG:{tl}", {"topic": tg, "search_query": tg, "count": 0, "pos": 0, "neg": 0, "neu": 0})
            r["count"] += 1
            r["pos" if sent == "positive" else ("neg" if sent == "negative" else "neu")] += 1
            hit_any = True
        if not hit_any:
            dept = it.get("department") or "General / Admin"
            if dept != "General / Admin":
                r = counts.setdefault(f"DEPT:{dept}", {"topic": dept, "search_query": dept.split("&")[0].strip(), "count": 0, "pos": 0, "neg": 0, "neu": 0})
                r["count"] += 1
                r["pos" if sent == "positive" else ("neg" if sent == "negative" else "neu")] += 1
    ranked = sorted(counts.values(), key=lambda x: (x["count"], x["neg"]), reverse=True)
    return ranked[:max_topics]


def _build_all_divisions_quant_digest(
    target_date: str,
    day_pool: List[Dict[str, Any]],
    prev_pool: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """
    Zero-AI-credit full Rajasthan Division -> District breakdown + Yesterday comparison.
    """
    all_divs = get_all_divisions()
    prev_div_counts: Dict[str, Dict[str, int]] = {}
    prev_dist_counts: Dict[str, Dict[str, int]] = {}
    for pit in prev_pool:
        pd = pit.get("district") or "Statewide"
        pdiv = pit.get("division") or detect_division(pd, pit.get("text", ""))
        ps = pit.get("sentiment", "neutral")
        if pdiv in all_divs:
            row = prev_div_counts.setdefault(pdiv, {"total": 0, "neg": 0})
            row["total"] += 1
            if ps == "negative":
                row["neg"] += 1
        if pd and pd != "Statewide":
            drow = prev_dist_counts.setdefault(pd, {"total": 0, "neg": 0})
            drow["total"] += 1
            if ps == "negative":
                drow["neg"] += 1

    def _trend_tag(cur_tot: int, cur_neg: int, prev_obj: Optional[Dict[str, int]]) -> Dict[str, Any]:
        if not prev_obj or prev_obj.get("total", 0) == 0:
            return {"status": "new" if cur_tot > 0 else "quiet", "label": "🆕 Fresh Activity" if cur_tot > 0 else "Quiet", "delta_total": cur_tot, "delta_neg": cur_neg}
        dt = cur_tot - prev_obj["total"]
        dn = cur_neg - prev_obj["neg"]
        if dn >= 2 or (dt >= 4 and cur_neg >= prev_obj["neg"]):
            return {"status": "rising", "label": f"📈 Rising (+{dt} posts, {dn:+d} neg vs prev day)", "delta_total": dt, "delta_neg": dn}
        if dn <= -2 or dt <= -4:
            return {"status": "cooling", "label": f"📉 Cooling ({dt:+d} posts, {dn:+d} neg vs prev day)", "delta_total": dt, "delta_neg": dn}
        return {"status": "steady", "label": f"➡ Steady ({dt:+d} posts vs prev day)", "delta_total": dt, "delta_neg": dn}

    divisions_out: Dict[str, Dict[str, Any]] = {}
    for div_name, dist_list in all_divs.items():
        div_items = [it for it in day_pool if item_matches_division(it, div_name)]
        div_pos = sum(1 for x in div_items if x.get("sentiment") == "positive")
        div_neg = sum(1 for x in div_items if x.get("sentiment") == "negative")
        div_neu = len(div_items) - div_pos - div_neg
        div_x = sum(1 for x in div_items if x.get("source") == "X")
        div_topics = _extract_district_topics(div_items, max_topics=4)
        div_trend = _trend_tag(len(div_items), div_neg, prev_div_counts.get(div_name))

        dist_rows: List[Dict[str, Any]] = []
        for dist_name in dist_list:
            aliases = [dist_name.lower()] + [a.lower() for a in DISTRICTS.get(dist_name, [])]
            d_items = [
                it for it in div_items
                if (it.get("district") == dist_name) or any(a in (it.get("text", "").lower()) for a in aliases if len(a) >= 3)
            ]
            d_pos = sum(1 for x in d_items if x.get("sentiment") == "positive")
            d_neg = sum(1 for x in d_items if x.get("sentiment") == "negative")
            d_neu = len(d_items) - d_pos - d_neu if False else (len(d_items) - d_pos - d_neg)
            d_topics = _extract_district_topics(d_items, max_topics=3)
            top_topic = d_topics[0]["topic"] if d_topics else ("General Civic Updates" if d_items else "No major spike")
            top_sq = d_topics[0]["search_query"] if d_topics else dist_name
            d_sorted = sorted(d_items, key=lambda x: (1 if x.get("sentiment") == "negative" else 0, x.get("likes", 0) + x.get("retweets", 0), x.get("ts", 0)), reverse=True)
            samples = [
                {"source": x.get("source", "NEWS"), "author": x.get("author", ""), "text": x.get("text", "")[:140], "url": x.get("url", ""), "sentiment": x.get("sentiment", "neutral"), "time_str": x.get("time_str", "")}
                for x in d_sorted[:2]
            ]
            dom_s = "negative" if d_neg > max(d_pos, d_neu) else ("positive" if d_pos > max(d_neg, d_neu) else "neutral")
            dist_rows.append({
                "district": dist_name,
                "total": len(d_items),
                "positive": d_pos,
                "negative": d_neg,
                "neutral": d_neu,
                "sentiment": dom_s,
                "hot_topic": top_topic,
                "search_query": top_sq,
                "topics": d_topics,
                "why_hot": (samples[0]["text"][:115] if samples else "Quiet activity on this date."),
                "trend": _trend_tag(len(d_items), d_neg, prev_dist_counts.get(dist_name)),
                "samples": samples,
            })

        dist_rows.sort(key=lambda r: (r["total"], r["negative"]), reverse=True)
        hottest_d = dist_rows[0] if (dist_rows and dist_rows[0]["total"] > 0) else None
        div_top_topic = div_topics[0]["topic"] if div_topics else (hottest_d["hot_topic"] if hottest_d else "Low Activity")
        div_dom_s = "negative" if div_neg > max(div_pos, div_neu) else ("positive" if div_pos > max(div_neg, div_neu) else "neutral")

        divisions_out[div_name] = {
            "division": div_name,
            "total": len(div_items),
            "x_count": div_x,
            "media_count": len(div_items) - div_x,
            "positive": div_pos,
            "negative": div_neg,
            "neutral": div_neu,
            "sentiment": div_dom_s,
            "hot_topic": div_top_topic,
            "search_query": div_topics[0]["search_query"] if div_topics else div_name,
            "hottest_district": hottest_d["district"] if hottest_d else (dist_list[0] if dist_list else div_name),
            "hottest_district_topic": hottest_d["hot_topic"] if hottest_d else div_top_topic,
            "summary": (
                f"{div_name} Division recorded {len(div_items)} posts (+{div_pos}/-{div_neg}) on {target_date}, "
                f"led by {hottest_d['district']} ({hottest_d['total']} posts) around {div_top_topic}."
                if hottest_d else
                f"{div_name} Division had minimal recorded activity ({len(div_items)} posts) on {target_date}."
            ),
            "trend": div_trend,
            "top_topics": div_topics,
            "districts": dist_rows,
        }

    ranked_divs = sorted(divisions_out.values(), key=lambda x: (x["total"], x["negative"]), reverse=True)
    hottest_div = ranked_divs[0]["division"] if (ranked_divs and ranked_divs[0]["total"] > 0) else "Jaipur"
    hottest_dist_overall = ranked_divs[0]["hottest_district"] if (ranked_divs and ranked_divs[0]["total"] > 0) else "Jaipur"
    top_state_topic = ranked_divs[0]["hot_topic"] if (ranked_divs and ranked_divs[0]["total"] > 0) else "Rajasthan Governance Updates"

    return {
        "date": target_date,
        "total_scanned": len(day_pool),
        "hottest_division": hottest_div,
        "hottest_district": hottest_dist_overall,
        "top_state_topic": top_state_topic,
        "state_summary": (
            f"On {target_date}, {hottest_div} Division ({hottest_dist_overall} district) saw the highest buzz "
            f"across {len(day_pool)} total posts, centered on {top_state_topic}."
            if day_pool else f"No archived posts found yet for {target_date}."
        ),
        "divisions": divisions_out,
    }


async def _load_day_pool_for_digest(target_date: str, today_str: str) -> List[Dict[str, Any]]:
    is_arch = (target_date != today_str)
    await ensure_day_loaded(target_date)
    b = _day_bucket(target_date)
    pool_map: Dict[str, Dict[str, Any]] = {}
    for sub in ("tweets", "media"):
        for iid, it in b[sub].items():
            if iid not in HIDDEN_ITEM_IDS and it.get("date_ist") == target_date:
                pool_map[iid] = it
    for iid, it in MANUAL_STORE.items():
        if iid not in HIDDEN_ITEM_IDS and it.get("date_ist") == target_date:
            pool_map[iid] = it
    if GSHEET_WEBHOOK_URL and (len(pool_map) < 25 or is_arch):
        try:
            gs_rows = await gsheet_query_cached(date=target_date, limit=500)
            for it in gs_rows:
                if it.get("id") and it["id"] not in pool_map and it["id"] not in HIDDEN_ITEM_IDS:
                    pool_map[it["id"]] = it
        except Exception:
            pass
    return list(pool_map.values())


async def _load_cached_daily_digest(target_date: str) -> Optional[Dict[str, Any]]:
    mem = DAILY_DIGESTS_CACHE.get(target_date)
    if mem:
        return mem
    raw = await _kv_get_key(DIGEST_KEY_PREFIX + target_date)
    if raw:
        try:
            obj = _json_loads(raw)
            if isinstance(obj, dict) and obj.get("date") == target_date:
                DAILY_DIGESTS_CACHE[target_date] = obj
                return obj
        except Exception:
            pass
    return None


async def _save_cached_daily_digest(target_date: str, obj: Dict[str, Any]):
    DAILY_DIGESTS_CACHE[target_date] = obj
    if len(DAILY_DIGESTS_CACHE) > 20:
        for old_d in sorted(DAILY_DIGESTS_CACHE.keys())[:len(DAILY_DIGESTS_CACHE) - 20]:
            DAILY_DIGESTS_CACHE.pop(old_d, None)
    try:
        packed = _kv_pack(_json_dumps(obj))
        await _kv_set_key(DIGEST_KEY_PREFIX + target_date, packed, ttl=14 * 86400)
    except Exception as e:
        log.warning("Save daily digest(%s) fail: %s", target_date, e)


@app.get("/api/division/daily-digest")
async def api_division_daily_digest(
    date: str = Query(default=""),
    division: str = Query(default=""),
    force: bool = Query(default=False),
    generate: bool = Query(default=True),
    user: Dict[str, Any] = Depends(require_user),
):
    """
    Ultra-Low-Credit 1x/Day Daily Division & District Hot-Topic AI Digest:
      - ONE single compact AI call covers ALL 7 Divisions + their hottest Districts for that date,
        and caches the result in Upstash Redis for 14 days (0 credits for all subsequent views & all divisions!).
      - Normal users NEVER burn extra AI credits or personal quota; only Admin can pass force=true to re-analyze.
    """
    is_adm = bool(user.get("is_admin"))
    if force and not is_adm:
        raise HTTPException(403, "Only an Administrator can trigger a manual AI re-analysis today.")

    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    dw = validate_date(date, today_str)
    target_date = dw[0] if dw else today_str
    div_key = resolve_division_name(division)

    prev_dt = (datetime.strptime(target_date, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
    day_pool, prev_pool = await asyncio.gather(
        _load_day_pool_for_digest(target_date, today_str),
        _load_day_pool_for_digest(prev_dt, today_str),
    )
    quant = _build_all_divisions_quant_digest(target_date, day_pool, prev_pool)

    # 1. Check persistent 1x/day cache FIRST (memory + Upstash Redis) -> 0 AI credits!
    cached = await _load_cached_daily_digest(target_date)
    ai_block: Optional[Dict[str, Any]] = cached if (cached and not force) else None
    used_fresh_ai = False
    ai_err_note = ""

    # 2. Run ONE single compact AI call ONLY if not yet analyzed for this date (or Admin clicked Force Re-Analyze)
    if ai_block is None and (generate or force) and len(day_pool) >= 3:
        lock = LOCKS.setdefault(f"digest_lock:{target_date}", asyncio.Lock())
        async with lock:
            # Double-check inside single-flight lock so concurrent users NEVER fire 2 AI calls!
            recheck = await _load_cached_daily_digest(target_date)
            if recheck and not force:
                ai_block = recheck
            else:
                # Build ultra-compact pre-aggregated prompt (~450 tokens) covering ALL 7 divisions & their active districts!
                compact_lines: List[str] = []
                for dname, dobj in quant["divisions"].items():
                    active_dists = [dr for dr in dobj["districts"] if dr["total"] > 0][:4]
                    if not active_dists and dobj["total"] == 0:
                        continue
                    d_bits = "; ".join(
                        f"{dr['district']}({dr['total']}p,+{dr['positive']}/-{dr['negative']},top:{dr['hot_topic']},ex:{dr['why_hot'][:65]})"
                        for dr in active_dists
                    )
                    compact_lines.append(f"- {dname} Div (tot={dobj['total']}, +{dobj['positive']}/-{dobj['negative']}): {d_bits or dobj['hot_topic']}")

                sys_p = (
                    "You are CIU Watch Rajasthan Daily Intelligence Analyst. "
                    "Given pre-aggregated division & district counts for one date, identify the #1 hottest topic in Rajasthan "
                    "and the #1 hottest topic + hottest district for each active Division. Be crisp, factual, and concise."
                )
                usr_p = (
                    f"Date: {target_date} | Total Posts: {len(day_pool)}\n"
                    f"Division & District Data:\n" + ("\n".join(compact_lines[:8]) or "Minimal posts.") + "\n\n"
                    'Return strict JSON ONLY:\n'
                    '{"state_summary": "2-3 crisp sentences on Rajasthan\'s biggest hot topics today across divisions", '
                    '"hottest_division": "DivisionName", "hottest_district": "DistrictName", "top_state_topic": "Short 3-6 word topic", '
                    '"divisions": {"Jaipur": {"hot_topic": "Short topic", "hottest_district": "District", "summary": "1-2 short sentences", '
                    '"district_notes": {"DistrictName": "1 crisp line on hot issue in this district"}}}}'
                    " (Include every active division from the data above.)"
                )
                try:
                    # Prefer fast/low-cost tier first to minimize AI token & credit usage!
                    raw_txt, provider, _ = await _call_ai_with_trace(
                        sys_p, usr_p, tier="fast", max_tokens=1100, json_mode=True,
                        feature=f"Daily Digest ({target_date})",
                    )
                    parsed = _parse_ai_json(raw_txt)
                    if parsed and isinstance(parsed, dict) and (parsed.get("state_summary") or parsed.get("divisions")):
                        ai_block = {
                            "date": target_date,
                            "ai_generated": True,
                            "generated_at_ts": time.time(),
                            "generated_at_ist": datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST"),
                            "generated_by": user["email"] if force else "auto_daily_once",
                            "provider": provider,
                            "posts_at_ai_run": len(day_pool),
                            "state_summary": clean_text(str(parsed.get("state_summary") or ""))[:500],
                            "hottest_division": clean_text(str(parsed.get("hottest_division") or quant["hottest_division"]))[:40],
                            "hottest_district": clean_text(str(parsed.get("hottest_district") or quant["hottest_district"]))[:40],
                            "top_state_topic": clean_text(str(parsed.get("top_state_topic") or quant["top_state_topic"]))[:90],
                            "divisions": parsed.get("divisions") if isinstance(parsed.get("divisions"), dict) else {},
                        }
                        await _save_cached_daily_digest(target_date, ai_block)
                        used_fresh_ai = True
                        record_user_event(
                            user["email"], "AI_DIGEST",
                            f"{'Admin forced' if force else 'Auto 1x/day'} AI Digest for {target_date} ({len(day_pool)} posts, {provider})",
                            ip=user["ip"], device=user["device"], actor_name=user["name"],
                        )
                except Exception as e:
                    ai_err_note = str(getattr(e, "detail", e))[:180]
                    log.warning("Daily AI digest(%s) fallback to quant: %s", target_date, ai_err_note)

    # 3. Merge live quantitative district stats with cached 1x/day AI narrative (0 credits!)
    ai_divs = (ai_block.get("divisions") or {}) if isinstance(ai_block, dict) else {}
    for dname, dobj in quant["divisions"].items():
        # Match division key case-insensitively
        ai_d = ai_divs.get(dname) or next((v for k, v in ai_divs.items() if isinstance(v, dict) and k.lower().startswith(dname.lower())), None)
        if isinstance(ai_d, dict):
            if ai_d.get("hot_topic"):
                dobj["hot_topic"] = clean_text(str(ai_d["hot_topic"]))[:90]
            if ai_d.get("hottest_district"):
                dobj["hottest_district"] = clean_text(str(ai_d["hottest_district"]))[:45]
            if ai_d.get("summary"):
                dobj["summary"] = clean_text(str(ai_d["summary"]))[:320]
            dnotes = ai_d.get("district_notes") if isinstance(ai_d.get("district_notes"), dict) else {}
            for dr in dobj["districts"]:
                dn_txt = dnotes.get(dr["district"]) or next((v for k, v in dnotes.items() if k.lower() == dr["district"].lower()), "")
                if dn_txt:
                    dr["why_hot"] = clean_text(str(dn_txt))[:160]

    posts_at_run = int(ai_block.get("posts_at_ai_run", 0)) if ai_block else 0
    new_since_ai = max(0, len(day_pool) - posts_at_run) if ai_block else len(day_pool)

    resp: Dict[str, Any] = {
        "ok": True,
        "date": target_date,
        "today_date": today_str,
        "division": div_key,
        "ai_cached": bool(ai_block and not used_fresh_ai),
        "ai_generated": bool(ai_block),
        "used_fresh_ai": used_fresh_ai,
        "generated_at_ist": ai_block.get("generated_at_ist", "") if ai_block else "",
        "generated_by": (ai_block.get("generated_by", "") if is_adm else "") if ai_block else "",
        "provider": _public_provider_label(ai_block.get("provider", ""), is_adm, fallback=not bool(ai_block)) if ai_block else "Live Analytics Engine (0 AI Credits)",
        "total_scanned": len(day_pool),
        "posts_at_ai_run": posts_at_run,
        "new_posts_since_ai": new_since_ai,
        "state_summary": (ai_block.get("state_summary") if ai_block and ai_block.get("state_summary") else quant["state_summary"]),
        "hottest_division": (ai_block.get("hottest_division") if ai_block and ai_block.get("hottest_division") else quant["hottest_division"]),
        "hottest_district": (ai_block.get("hottest_district") if ai_block and ai_block.get("hottest_district") else quant["hottest_district"]),
        "top_state_topic": (ai_block.get("top_state_topic") if ai_block and ai_block.get("top_state_topic") else quant["top_state_topic"]),
        "can_force_refresh": is_adm,
        "admin_note": ai_err_note if is_adm else "",
        "active_division_digest": quant["divisions"].get(div_key) if div_key else None,
        "divisions": sorted(quant["divisions"].values(), key=lambda x: (x["total"], x["negative"]), reverse=True),
    }
    return resp


# ---- ADMIN AI ROUTER MONITOR (ALL ADMINS) + SUPER ADMIN CODE PATCHER ----
@app.get("/api/admin/ai-health")
async def admin_ai_health(admin: Dict[str, Any] = Depends(require_admin)):
    failing_sources = [
        {"name": n, "error": h.get("error", ""), "age_s": int(time.time() - h.get("ts", 0))}
        for n, h in sorted(SOURCE_HEALTH.items()) if not h.get("ok")
    ]
    return {
        "ok": True,
        "is_super_admin": bool(admin.get("is_super_admin")),
        "providers": get_ai_providers_status(),
        "failing_sources": failing_sources,
        "recent_errors": list(reversed(SERVER_ERROR_LOG[-20:])),
        "ai_brain": {"learned_tokens": len(LEARNED_LEXICON), "overrides": len(ITEM_OVERRIDES), "recent_feedback": len(FEEDBACK_LOG)},
        "x_pool": get_x_pool_report(),
        "gsheet": get_gsheet_status_local(),
    }


@app.post("/api/admin/ai-reset-cooldowns")
async def admin_ai_reset_cooldowns(admin: Dict[str, Any] = Depends(require_admin)):
    reset_all_ai_cooldowns()
    record_user_event(admin["email"], "AI_AUTOFIX", "Reset all AI provider cooldowns", ip=admin["ip"], device=admin["device"])
    return {"ok": True, "providers": get_ai_providers_status()}


class AdminAiModeReq(BaseModel):
    mode: str  # balanced | failover


@app.post("/api/admin/ai-mode")
async def admin_set_ai_mode(req: AdminAiModeReq, admin: Dict[str, Any] = Depends(require_admin)):
    m = (req.mode or "").strip().lower()
    if m not in ("balanced", "failover"):
        raise HTTPException(400, "Mode must be 'balanced' or 'failover'.")
    AUTH_SETTINGS["ai_smart_mode"] = m
    record_user_event(admin["email"], "AI_AUTOFIX", f"Switched AI Router mode -> {m}", ip=admin["ip"], device=admin["device"])
    mark_auth_dirty(urgent=True)
    schedule_save(1.0)
    return {"ok": True, "mode": m, "providers": get_ai_providers_status()}


@app.post("/api/admin/ai-test-all")
async def admin_test_all_ai(admin: Dict[str, Any] = Depends(require_admin)):
    """Tests ALL configured AI providers (Groq, Gemini, NVIDIA, Cloudflare, OpenRouter) in parallel right now."""
    reset_all_ai_cooldowns()
    sys_p = "Reply with OK in JSON."
    usr_p = 'Return {"status":"OK"}'
    fn_map = {
        "groq": lambda: _try_groq(sys_p, usr_p, "fast", 25, True),
        "gemini": lambda: _try_gemini(sys_p, usr_p, "fast", 25, True, False),
        "nvidia": lambda: _try_nvidia(sys_p, usr_p, "fast", 25, True),
        "cloudflare": lambda: _try_cloudflare(sys_p, usr_p, "fast", 25, True),
        "openrouter": lambda: _try_openrouter(sys_p, usr_p, "fast", 25, True),
    }
    configured = [p for p in AI_PROVIDERS_ALL if _provider_configured(p)]
    results_map: Dict[str, Dict[str, Any]] = {}
    if configured:
        raw_res = await asyncio.gather(*(fn_map[p]() for p in configured), return_exceptions=True)
        for p, r in zip(configured, raw_res):
            if isinstance(r, tuple) and r[0]:
                results_map[p] = {"ok": True, "label": r[1], "error": ""}
            elif isinstance(r, tuple):
                results_map[p] = {"ok": False, "label": AI_PROVIDER_LABELS[p], "error": r[2]}
            else:
                results_map[p] = {"ok": False, "label": AI_PROVIDER_LABELS[p], "error": str(r)[:120]}
    ok_cnt = sum(1 for v in results_map.values() if v["ok"])
    return {
        "ok": ok_cnt > 0,
        "tested": len(configured),
        "working": ok_cnt,
        "results": results_map,
        "providers": get_ai_providers_status(),
    }


def _extract_code_context(instruction: str, filename: str = "main.py") -> str:
    """Locates the most relevant code window in main.py or index.html based on keywords in the Super Admin's request."""
    safe_f = "index.html" if "index" in (filename or "").lower() or "html" in (filename or "").lower() else "main.py"
    p = Path(__file__).parent / safe_f
    if not p.exists():
        return ""
    lines = p.read_text(encoding="utf-8", errors="ignore").splitlines()
    kws = [w.lower() for w in re.findall(r"[a-zA-Z_]{3,}", instruction or "") if w.lower() not in {"the", "and", "for", "fix", "error", "bug", "code", "please", "karo", "thik", "hai", "mein", "kar", "rahi", "raha", "nahi"}]
    best_line = 0
    best_score = 0
    for i, ln in enumerate(lines):
        low = ln.lower()
        sc = sum(2 if f"def {k}" in low or f"function {k}" in low else (1 if k in low else 0) for k in kws[:8])
        if sc > best_score:
            best_score = sc
            best_line = i
    if best_score == 0:
        return ""
    lo = max(0, best_line - 25)
    hi = min(len(lines), best_line + 55)
    return f"--- {safe_f} (L{lo+1}-L{hi}) ---\n" + "\n".join(f"{j+1}: {lines[j]}" for j in range(lo, hi))


class AdminAiDiagnoseReq(BaseModel):
    instruction: str
    target_file: str = "auto"  # auto | main.py | index.html


@app.post("/api/admin/ai-diagnose")
async def admin_ai_diagnose(req: AdminAiDiagnoseReq, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    inst = clean_text(req.instruction)[:600]
    if len(inst) < 3:
        raise HTTPException(400, "Please describe the error or instruction for AI.")

    failing = [f"- {n}: {h.get('error','')}" for n, h in SOURCE_HEALTH.items() if not h.get("ok")]
    errs = [f"- {e.get('msg','')}" for e in SERVER_ERROR_LOG[-12:]]
    brain_ctx = _build_ai_brain_context(max_tokens_n=20, max_fb=6)
    tf = req.target_file if req.target_file in ("main.py", "index.html") else ("index.html" if any(w in inst.lower() for w in ("ui", "button", "html", "css", "frontend", "popup", "color", "chart", "modal")) else "main.py")
    code_ctx = _extract_code_context(inst + " " + " ".join(failing[:3]), tf)

    sys_p = (
        "You are CIU Watch Super Admin AI Engineer & Auto-Fix Agent. "
        "You can diagnose live server errors, suggest safe instant runtime fixes, teach new sentiment rules to AI Brain, "
        "AND propose exact, minimal, syntax-valid find/replace patches for main.py or index.html.\n"
        "Allowed runtime_actions items:\n"
        '  {"action": "reset_x_cooldowns"}\n'
        '  {"action": "reset_ai_cooldowns"}\n'
        '  {"action": "clear_cache"}\n'
        '  {"action": "sync_gsheet"}\n'
        '  {"action": "reevaluate_sentiments"}\n'
        '  {"action": "teach_ai_brain", "token": "word or phrase", "sentiment": "positive|negative|neutral", "weight": 2.0}\n'
        '  {"action": "delete_brain_token", "token": "word"}\n'
        "Return strict JSON ONLY."
    )
    usr_p = (
        f"Super Admin Instruction: {inst}\n\n"
        f"Current Failing Sources:\n{chr(10).join(failing) or 'None'}\n\n"
        f"Recent Server Error Logs:\n{chr(10).join(errs) or 'None'}\n\n"
        f"AI Brain Memory:\n{brain_ctx}\n\n"
        f"Relevant Code Snippet:\n{code_ctx or 'No specific snippet matched'}\n\n"
        'Return strict JSON:\n'
        '{"diagnosis": "Clear root cause explanation in simple Hinglish/English", '
        '"severity": "low|medium|high", '
        '"runtime_actions": [], '
        '"code_patch": {"needed": false, "file": "main.py", "summary": "", "find": "exact substring from snippet", "replace": "fixed replacement"}}'
    )
    raw_txt, provider = await _call_ai(sys_p, usr_p, tier="smart", max_tokens=1100, json_mode=True)
    parsed = _parse_ai_json(raw_txt)
    record_user_event(super_admin["email"], "AI_AUTOFIX", f"Diagnosed: {inst[:90]} ({provider})", ip=super_admin["ip"], device=super_admin["device"])
    return {
        "ok": True,
        "provider": provider,
        "diagnosis": parsed.get("diagnosis") or raw_txt[:800],
        "severity": parsed.get("severity") or "medium",
        "runtime_actions": parsed.get("runtime_actions") if isinstance(parsed.get("runtime_actions"), list) else [],
        "code_patch": parsed.get("code_patch") if isinstance(parsed.get("code_patch"), dict) else {"needed": False},
        "github_autopush_ready": bool(GITHUB_TOKEN and GITHUB_REPO),
    }


async def _push_file_to_github(filename: str, content_str: str, commit_msg: str) -> Tuple[bool, str]:
    if not GITHUB_TOKEN or not GITHUB_REPO:
        return False, "GITHUB_TOKEN / GITHUB_REPO not set"
    url = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{filename}"
    hdrs = {"Authorization": f"Bearer {GITHUB_TOKEN}", "Accept": "application/vnd.github+json"}
    try:
        r_get = await _sem_get(url, kind="http", headers=hdrs, params={"ref": GITHUB_BRANCH}, timeout=12)
        sha = r_get.json().get("sha") if r_get.status_code == 200 else None
        payload: Dict[str, Any] = {
            "message": commit_msg[:120],
            "content": base64.b64encode(content_str.encode("utf-8")).decode("ascii"),
            "branch": GITHUB_BRANCH,
        }
        if sha:
            payload["sha"] = sha
        r_put = await HTTP.put(url, headers=hdrs, json=payload, timeout=18)
        if r_put.status_code in (200, 201):
            return True, r_put.json().get("commit", {}).get("html_url", "Committed to GitHub")
        return False, f"GitHub HTTP {r_put.status_code}: {r_put.text[:140]}"
    except Exception as e:
        return False, str(e)[:140]


class AdminAiApplyFixReq(BaseModel):
    runtime_actions: List[Dict[str, Any]] = []
    apply_code_patch: bool = False
    code_patch: Optional[Dict[str, Any]] = None
    push_github: bool = False


@app.post("/api/admin/ai-apply-fix")
async def admin_ai_apply_fix(req: AdminAiApplyFixReq, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    global X_CF_PAUSE_UNTIL
    results: List[str] = []
    need_reeval = False

    for act in (req.runtime_actions or [])[:15]:
        if not isinstance(act, dict):
            continue
        kind = str(act.get("action") or "").strip().lower()
        if kind == "reset_x_cooldowns":
            X_CF_PAUSE_UNTIL = 0.0
            X_COOLDOWN.clear()
            X_CLIENTS.clear()
            for st in X_POOL_STATS.values():
                st["cooldown_until"] = 0.0
                if st.get("status") in ("COOLDOWN", "CF_WAIT", "ERROR", "DEAD"):
                    st["status"] = "IDLE"
            results.append("Reset all X API cookie cooldowns.")
        elif kind == "reset_ai_cooldowns":
            reset_all_ai_cooldowns()
            results.append("Reset all AI provider cooldowns (Groq, Gemini, Cloudflare, NVIDIA, OpenRouter).")
        elif kind == "clear_cache":
            CACHE.clear()
            FEED_PAYLOAD_CACHE.clear()
            _bump_data_version()
            results.append("Cleared all dashboard & API caches.")
        elif kind == "sync_gsheet":
            if GSHEET_WEBHOOK_URL:
                await flush_gsheet_queue(batch_size=100)
                results.append("Flushed pending items to Google Sheet.")
        elif kind == "teach_ai_brain":
            tok = clean_text(str(act.get("token") or "")).lower()[:40]
            sent = str(act.get("sentiment") or "").strip().lower()
            wt = max(0.5, min(5.0, float(act.get("weight") or 2.0)))
            if tok and sent in ("positive", "negative", "neutral"):
                rec = LEARNED_LEXICON.setdefault(tok, {"positive": 0.0, "negative": 0.0, "neutral": 0.0, "samples": 0, "quarantined": 0})
                rec[sent] = round(float(rec.get(sent, 0.0)) + wt, 2)
                rec["samples"] = int(rec.get("samples", 0)) + 2
                need_reeval = True
                mark_meta_dirty()
                results.append(f"AI Brain learned '{tok}' -> {sent.upper()} (+{wt}).")
        elif kind == "delete_brain_token":
            tok = clean_text(str(act.get("token") or "")).lower()
            if tok in LEARNED_LEXICON:
                LEARNED_LEXICON.pop(tok, None)
                need_reeval = True
                mark_meta_dirty()
                results.append(f"Removed '{tok}' from AI Brain.")
        elif kind == "reevaluate_sentiments":
            need_reeval = True

    if need_reeval:
        reevaluate_all_stores()
        schedule_save(1.5)
        results.append("Re-evaluated all stored posts with updated AI Brain.")

    patch_status: Dict[str, Any] = {"applied": False}
    if req.apply_code_patch and isinstance(req.code_patch, dict):
        fname = str(req.code_patch.get("file") or "").strip()
        find_s = str(req.code_patch.get("find") or "")
        repl_s = str(req.code_patch.get("replace") or "")
        if fname not in ("main.py", "index.html"):
            raise HTTPException(400, "Only main.py or index.html can be patched.")
        if not find_s or find_s == repl_s:
            raise HTTPException(400, "Invalid find/replace patch.")
        fpath = Path(__file__).parent / fname
        orig = fpath.read_text(encoding="utf-8")
        if find_s not in orig:
            raise HTTPException(409, f"Exact match for patch not found in {fname}. Re-run AI Diagnose.")
        patched = orig.replace(find_s, repl_s, 1)
        if fname == "main.py":
            import ast as _ast_chk
            try:
                _ast_chk.parse(patched)
            except SyntaxError as se:
                raise HTTPException(400, f"Safety AST check blocked broken Python patch: {se}")
        (Path(__file__).parent / (fname + ".bak")).write_text(orig, encoding="utf-8")
        fpath.write_text(patched, encoding="utf-8")
        patch_status = {"applied": True, "file": fname, "download_url": f"/api/admin/ai-download-patched/{fname}"}
        results.append(f"Verified & applied safe code patch to {fname} (backup saved).")
        if req.push_github:
            gh_ok, gh_msg = await _push_file_to_github(fname, patched, f"AI Auto-Fix ({fname}): {clean_text(str(req.code_patch.get('summary') or 'patch'))[:70]}")
            patch_status["github_pushed"] = gh_ok
            patch_status["github_msg"] = gh_msg
            results.append(f"GitHub Push: {gh_msg}")

    record_user_event(super_admin["email"], "AI_AUTOFIX", "Applied: " + "; ".join(results)[:200], ip=super_admin["ip"], device=super_admin["device"])
    return {"ok": True, "results": results, "patch_status": patch_status}


@app.get("/api/admin/ai-download-patched/{filename}")
async def admin_ai_download_patched(filename: str, super_admin: Dict[str, Any] = Depends(require_super_admin)):
    if filename not in ("main.py", "index.html"):
        raise HTTPException(400, "Invalid filename")
    fpath = Path(__file__).parent / filename
    if not fpath.exists():
        raise HTTPException(404, "File not found")
    return Response(
        content=fpath.read_bytes(),
        media_type="text/plain; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


# ============================================================================
# UNIFIED UPGRADES ENDPOINTS: SURGE ALERTS, TELEGRAM, FB PAGES & YT TRANSCRIPT
# ============================================================================
@app.get("/api/intel/status")
async def api_intel_status(
    force: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    if (not user.get("is_admin")) and ("INTEL_DRAWER" in _get_effective_hidden_tabs(user)):
        return {
            "ok": True, "hidden": True, "updated_at": datetime.now(IST).strftime("%I:%M:%S %p IST"),
            "surges": [], "telegram_count": 0, "telegram_items": [], "telegram_channels": [],
            "fb_pages_count": 0, "fb_pages_items": [], "fb_watch_pages": [],
        }
    now_ts = time.time()
    tg_items, fb_pg_items = await asyncio.gather(
        intel_upgrades_module.fetch_telegram_channels(_sem_get, build_item, parse_timestamp, health_ok, health_fail, force=force),
        intel_upgrades_module.fetch_fb_watchlist_pages(
            fb_gql_module, build_item, parse_timestamp,
            serper_search_fn=_fb_search_serper_direct,
            health_ok_fn=health_ok, health_fail_fn=health_fail, force=force,
        ),
        return_exceptions=True,
    )
    tg_list = tg_items if isinstance(tg_items, list) else []
    fb_pg_list = fb_pg_items if isinstance(fb_pg_items, list) else []
    if tg_list:
        ingest_items(tg_list)
    if fb_pg_list:
        ingest_items(fb_pg_list)

    recent_pool = all_recent_tweets(now_ts, hours_back=2) + all_recent_media(now_ts, hours_back=2) + tg_list + fb_pg_list
    surges = intel_upgrades_module.detect_cross_platform_surges(recent_pool, window_minutes=45)
    return {
        "ok": True,
        "updated_at": datetime.now(IST).strftime("%I:%M:%S %p IST"),
        "surges": surges,
        "telegram_count": len(tg_list),
        "telegram_items": tg_list[:40],
        "telegram_channels": list(intel_upgrades_module.TG_CHANNELS_DB),
        "fb_pages_count": len(fb_pg_list),
        "fb_pages_items": fb_pg_list[:40],
        "fb_watch_pages": list(intel_upgrades_module.FB_WATCH_PAGES_DB),
    }


@app.get("/api/youtube/transcript")
async def api_youtube_transcript(
    video_id: str = Query(..., min_length=5),
    force: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    res = await intel_upgrades_module.get_youtube_transcript(video_id, force=force)
    return res


class WatchTargetReq(BaseModel):
    target: str
    name: str = ""
    category: str = "CUSTOM"


@app.post("/api/admin/intel/fb-pages")
async def admin_add_fb_page(req: WatchTargetReq, admin: Dict[str, Any] = Depends(require_admin)):
    ok, msg = intel_upgrades_module.add_fb_page(req.target, req.name, req.category)
    if not ok:
        raise HTTPException(400, msg)
    mark_meta_dirty()
    schedule_save()
    return {"ok": True, "message": msg, "fb_watch_pages": list(intel_upgrades_module.FB_WATCH_PAGES_DB)}


@app.delete("/api/admin/intel/fb-pages/{slug}")
async def admin_del_fb_page(slug: str, admin: Dict[str, Any] = Depends(require_admin)):
    intel_upgrades_module.remove_fb_page(slug)
    mark_meta_dirty()
    schedule_save()
    return {"ok": True, "fb_watch_pages": list(intel_upgrades_module.FB_WATCH_PAGES_DB)}


@app.post("/api/admin/intel/tg-channels")
async def admin_add_tg_channel(req: WatchTargetReq, admin: Dict[str, Any] = Depends(require_admin)):
    ok, msg = intel_upgrades_module.add_tg_channel(req.target, req.name, req.category)
    if not ok:
        raise HTTPException(400, msg)
    mark_meta_dirty()
    schedule_save()
    return {"ok": True, "message": msg, "tg_channels": list(intel_upgrades_module.TG_CHANNELS_DB)}


@app.delete("/api/admin/intel/tg-channels/{username}")
async def admin_del_tg_channel(username: str, admin: Dict[str, Any] = Depends(require_admin)):
    intel_upgrades_module.remove_tg_channel(username)
    mark_meta_dirty()
    schedule_save()
    return {"ok": True, "tg_channels": list(intel_upgrades_module.TG_CHANNELS_DB)}


# ============================================================================
# ADMIN UI TAB VISIBILITY (HIDE / UNHIDE TOP TABS & FEATURES FOR USERS)
# ============================================================================
CONTROLLABLE_UI_TABS: List[str] = [
    "FILTERS_BAR", "SEARCH",
    "ALL", "LEADERS", "TOP_NEWS", "HOT_TOPICS", "ARCHIVE_INTEL", "POLITICAL_INTEL", "TRENDING", "WATCHLIST",
    "X", "HANDLES", "ACCOUNTS", "SOCIAL", "FB_VISUAL",
    "NEWSPAPER", "NEWS", "HINDI", "ENGLISH", "YOUTUBE", "LIVE_TV",
    "INTEL_DRAWER",
    "OS_NARRATIVES", "OS_WAR_ROOM", "OS_EARLY_WARNING", "OS_INFLUENCERS",
    "OS_ADS", "OS_CLAIMS", "OS_SCHEMES", "OS_MEMORY", "OS_RELIABILITY", "OS_ALERTS",
]


class UiVisibilityReq(BaseModel):
    hidden_tabs: List[str] = []


class UserVisibilityReq(BaseModel):
    email: str
    hidden_tabs: List[str] = []


@app.get("/api/ui-config")
async def api_ui_config(user: Dict[str, Any] = Depends(require_user)):
    is_adm = bool(user.get("is_admin"))
    return {
        "hidden_tabs": list(AUTH_SETTINGS.get("hidden_tabs") or []) if is_adm else _get_effective_hidden_tabs(user),
        "global_hidden_tabs": list(AUTH_SETTINGS.get("hidden_tabs") or []) if is_adm else [],
        "available_tabs": CONTROLLABLE_UI_TABS,
    }


@app.post("/api/admin/user-visibility")
async def admin_set_user_visibility(req: UserVisibilityReq, admin: Dict[str, Any] = Depends(require_admin)):
    """Per-user / per-department feature access control (hides whole hubs or individual OS modules with 404 backend guard)."""
    em = (req.email or "").strip().lower()
    if not em:
        raise HTTPException(400, "User email or Department ID is required.")
    if is_admin_email(em):
        raise HTTPException(400, "Administrator accounts always retain full access.")
    u = USERS_DB.get(em)
    if not u:
        raise HTTPException(404, "User or Department account not found.")
    cleaned = sorted({
        str(t).strip().upper()
        for t in (req.hidden_tabs or [])
        if str(t).strip().upper() in CONTROLLABLE_UI_TABS
    })
    u["hidden_tabs"] = cleaned
    mark_auth_dirty(urgent=True)
    await save_state()
    record_user_event(
        admin["email"], "AUTH_SETTING",
        f"Updated per-user hidden features for {em}: {', '.join(cleaned) if cleaned else 'NONE (Full User Access)'}",
        ip=admin["ip"], device=admin["device"], actor_name=admin["name"],
    )
    return {"ok": True, "email": em, "hidden_tabs": cleaned}


@app.post("/api/admin/ui-visibility")
async def admin_set_ui_visibility(req: UiVisibilityReq, admin: Dict[str, Any] = Depends(require_admin)):
    cleaned = sorted({
        str(t).strip().upper()
        for t in (req.hidden_tabs or [])
        if str(t).strip().upper() in CONTROLLABLE_UI_TABS
    })
    AUTH_SETTINGS["hidden_tabs"] = cleaned
    mark_auth_dirty(urgent=True)
    await save_state()
    record_user_event(
        admin["email"], "AUTH_SETTING",
        f"Updated hidden tabs for users: {', '.join(cleaned) if cleaned else 'NONE (All ON)'}",
        ip=admin["ip"], device=admin["device"], actor_name=admin["name"],
    )
    return {"ok": True, "hidden_tabs": cleaned, "available_tabs": CONTROLLABLE_UI_TABS}


# ============================================================================
# 50K+ GOOGLE SHEET ARCHIVE INTELLIGENCE (PPCA / TOPIC CLUSTERING + DAILY SENTIMENT)
# ============================================================================
_ARCHIVE_THEMES: List[Tuple[str, str, List[str]]] = [
    ("CMO, Govt & Politics", "🏛️", ["bhajanlal", "भजनलाल", "cmo", "rajcmo", "bjp", "भाजपा", "बीजेपी", "congress", "कांग्रेस", "gehlot", "गहलोत", "pilot", "पायलट", "dotasra", "डोटासरा", "minister", "मंत्री", "विधानसभा", "सरकार", "चुनाव", "विधायक", "सांसद", "budget", "बजट", "modi", "मोदी", "diya", "दिया", "vasundhara", "वसुंधरा", "kirodi", "किरोड़ी", "jully", "जूली", "beniwal", "बेनीवाल"]),
    ("Education, RPSC & Jobs", "🎓", ["rpsc", "reet", "paper", "leak", "पेपर", "लीक", "exam", "परीक्षा", "bharti", "भर्ती", "student", "छात्र", "school", "स्कूल", "teacher", "शिक्षक", "university", "नौकरी", "बेरोजगारी", "rssb", "dilawar", "दिलावर"]),
    ("Law & Order / Police / ACB", "🚔", ["police", "पुलिस", "crime", "अपराध", "acb", "arrest", "गिरफ्तार", "murder", "हत्या", "scam", "घोटाला", "corruption", "भ्रष्टाचार", "bribe", "रिश्वत", "gangster", "गैंगस्टर", "protest", "धरना", "प्रदर्शन", "लाठीचार्ज", "थाना", "cyber"]),
    ("Water, Power & Infrastructure", "⚡", ["water", "पानी", "पेयजल", "ercp", "bijli", "बिजली", "power", "electricity", "discom", "road", "सड़क", "highway", "हाईवे", "metro", "मेट्रो", "jda", "नगर", "अतिक्रमण", "traffic", "solar", "सोलर"]),
    ("Farmers, Rural & Welfare", "🌾", ["farmer", "kisan", "किसान", "crop", "फसल", "mandi", "मंडी", "msp", "urea", "खाद", "यूरिया", "yojana", "योजना", "subsidy", "सब्सिडी", "मुआवजा", "पेंशन", "लाभार्थी", "राहत", "पशु", "पंचायत"]),
    ("Health & Public Services", "🏥", ["hospital", "अस्पताल", "doctor", "डॉक्टर", "health", "स्वास्थ्य", "medical", "चिकित्सा", "मरीज", "sms", "dengue", "disease", "medicine", "दवा"]),
]


def _build_local_fallback_rollup(days_limit: int = 60) -> Dict[str, Any]:
    """Fallback rollup from in-memory DAY_STORES when Apps Script v2 rollup action is not yet installed."""
    daily_out: List[Dict[str, Any]] = []
    tot_all = tot_pos = tot_neg = tot_neu = tot_media = 0
    dist_c: Counter = Counter()
    dept_c: Counter = Counter()
    ldr_c: Counter = Counter()
    src_c: Counter = Counter()
    term_stats: Dict[str, Dict[str, int]] = {}

    for d in sorted(DAY_STORES.keys(), reverse=True)[:days_limit]:
        b = DAY_STORES[d]
        items = list(b["tweets"].values()) + list(b["media"].values())
        if not items:
            continue
        p = n = u = xc = nc = yc = fc = 0
        d_dist: Counter = Counter()
        d_dept: Counter = Counter()
        d_ldr: Counter = Counter()
        d_terms: Counter = Counter()
        samples: List[Dict[str, Any]] = []
        for it in items:
            s = it.get("sentiment", "neutral")
            src = it.get("source", "X")
            tot_all += 1
            src_c[src] += 1
            if s == "positive":
                p += 1; tot_pos += 1
            elif s == "negative":
                n += 1; tot_neg += 1
            else:
                u += 1; tot_neu += 1
            if src == "X":
                xc += 1
            elif src == "YOUTUBE":
                yc += 1; tot_media += 1
            elif src in ("FACEBOOK", "INSTAGRAM"):
                fc += 1; tot_media += 1
            else:
                nc += 1; tot_media += 1
            ds = it.get("district", "Statewide")
            dp = it.get("department", "General / Admin")
            if ds and ds != "Statewide":
                d_dist[ds] += 1; dist_c[ds] += 1
            if dp:
                d_dept[dp] += 1; dept_c[dp] += 1
            for ld in (it.get("leaders") or []):
                d_ldr[ld] += 1; ldr_c[ld] += 1
            for tok in extract_learning_tokens(it.get("text", ""))[:8]:
                if " " in tok:
                    continue
                d_terms[tok] += 1
                ts_r = term_stats.setdefault(tok, {"count": 0, "positive": 0, "negative": 0, "neutral": 0})
                ts_r["count"] += 1
                ts_r[s] += 1
            if len(samples) < 8:
                samples.append({"s": s[0], "src": src, "e": int(it.get("likes", 0)) + int(it.get("retweets", 0)), "a": str(it.get("author", ""))[:30], "t": str(it.get("text", ""))[:140]})
        tot_d = max(1, p + n + u)
        daily_out.append({
            "date": d, "total": p + n + u, "positive": p, "negative": n, "neutral": u,
            "net_score": round((p - n) / tot_d * 100.0, 1),
            "x_count": xc, "news_count": nc, "yt_count": yc, "fb_count": fc,
            "top_district": (d_dist.most_common(1)[0][0] if d_dist else "Statewide"),
            "top_department": (d_dept.most_common(1)[0][0] if d_dept else "General / Admin"),
            "top_leaders": ", ".join(k for k, _ in d_ldr.most_common(3)),
            "top_topics": [{"name": k, "count": v} for k, v in d_terms.most_common(8)],
            "samples": samples,
        })

    top_terms = sorted(
        [{"term": k, **v} for k, v in term_stats.items()],
        key=lambda x: x["count"], reverse=True,
    )[:40]
    return {
        "summary": {
            "total_rows": tot_all, "positive": tot_pos, "negative": tot_neg, "neutral": tot_neu, "media": tot_media,
            "days_count": len(daily_out),
            "date_from": daily_out[-1]["date"] if daily_out else "",
            "date_to": daily_out[0]["date"] if daily_out else "",
            "updated_at_ist": datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST"),
            "sources": dict(src_c),
            "top_districts": [{"name": k, "count": v} for k, v in dist_c.most_common(12)],
            "top_departments": [{"name": k, "count": v} for k, v in dept_c.most_common(10)],
            "top_leaders": [{"name": k, "count": v} for k, v in ldr_c.most_common(12)],
            "top_terms": top_terms,
        },
        "daily": daily_out,
        "fallback_mode": True,
    }


async def _fetch_sheet_rollup_raw(days: int = 60, rebuild: bool = False) -> Dict[str, Any]:
    if not GSHEET_WEBHOOK_URL:
        fb = _build_local_fallback_rollup(days)
        fb["needs_script_upgrade"] = False
        fb["sheet_configured"] = False
        return fb

    cache_key = f"gs_rollup:{days}"

    async def factory():
        try:
            params: Dict[str, Any] = {"action": "rollup", "days": days}
            if rebuild:
                params["rebuild"] = "1"
            if GSHEET_SECRET:
                params["secret"] = GSHEET_SECRET
            r = await _sem_get(GSHEET_WEBHOOK_URL, kind="gsheet", params=params, timeout=45 if rebuild else 18)
            r.raise_for_status()
            data = r.json()
            if data.get("ok") and isinstance(data.get("daily"), list):
                data["fallback_mode"] = False
                data["needs_script_upgrade"] = False
                data["sheet_configured"] = True
                return data
            err_s = str(data.get("error") or "").lower()
            fb = _build_local_fallback_rollup(days)
            fb["needs_script_upgrade"] = ("unknown" in err_s or "action" in err_s or "rollup" in err_s)
            fb["sheet_configured"] = True
            fb["script_error"] = str(data.get("error") or "")[:140]
            return fb
        except Exception as e:
            fb = _build_local_fallback_rollup(days)
            fb["needs_script_upgrade"] = False
            fb["sheet_configured"] = True
            fb["script_error"] = str(e)[:140]
            return fb

    return await swr(cache_key, 600, factory, force=rebuild, min_gap=20)


def _compute_ppca_clusters_and_anomalies(summary: Dict[str, Any], daily: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Deterministic PPCA / Thematic Topic Clustering + Daily Sentiment Anomaly Detection across 50K+ rows:
      - Groups top bilingual keywords into Thematic Clusters with exact sentiment splits
      - Detects abnormal Positive/Negative spike days using mean & standard deviation
      - Computes 7-day momentum shift (Last 7 days vs Previous 7 days)
    """
    top_terms = summary.get("top_terms") or []
    clusters_map: Dict[str, Dict[str, Any]] = {}
    used_terms: Set[str] = set()

    for cname, icon, hints in _ARCHIVE_THEMES:
        c_tot = c_pos = c_neg = c_neu = 0
        matched_kw: List[Dict[str, Any]] = []
        for t in top_terms:
            tl = str(t.get("term") or "").lower()
            if not tl:
                continue
            if any(h in tl or tl in h for h in hints):
                cnt = int(t.get("count", 0))
                p = int(t.get("positive", 0))
                n = int(t.get("negative", 0))
                u = int(t.get("neutral", 0))
                c_tot += cnt; c_pos += p; c_neg += n; c_neu += u
                matched_kw.append({"term": t["term"], "count": cnt})
                used_terms.add(tl)
        if c_tot > 0:
            denom = max(1, c_pos + c_neg + c_neu)
            clusters_map[cname] = {
                "name": cname, "icon": icon, "mentions": c_tot,
                "positive": c_pos, "negative": c_neg, "neutral": c_neu,
                "pos_pct": round(c_pos / denom * 100, 1),
                "neg_pct": round(c_neg / denom * 100, 1),
                "neu_pct": round(c_neu / denom * 100, 1),
                "net_score": round((c_pos - c_neg) / denom * 100, 1),
                "keywords": sorted(matched_kw, key=lambda x: x["count"], reverse=True)[:8],
            }

    em_tot = em_pos = em_neg = em_neu = 0
    em_kws: List[Dict[str, Any]] = []
    for t in top_terms:
        tl = str(t.get("term") or "").lower()
        if tl and tl not in used_terms:
            cnt = int(t.get("count", 0))
            em_tot += cnt
            em_pos += int(t.get("positive", 0))
            em_neg += int(t.get("negative", 0))
            em_neu += int(t.get("neutral", 0))
            em_kws.append({"term": t["term"], "count": cnt})
    if em_tot > 0:
        denom = max(1, em_pos + em_neg + em_neu)
        clusters_map["Emerging & Local Buzz"] = {
            "name": "Emerging & Local Buzz", "icon": "🔥", "mentions": em_tot,
            "positive": em_pos, "negative": em_neg, "neutral": em_neu,
            "pos_pct": round(em_pos / denom * 100, 1),
            "neg_pct": round(em_neg / denom * 100, 1),
            "neu_pct": round(em_neu / denom * 100, 1),
            "net_score": round((em_pos - em_neg) / denom * 100, 1),
            "keywords": sorted(em_kws, key=lambda x: x["count"], reverse=True)[:8],
        }

    clusters = sorted(clusters_map.values(), key=lambda x: x["mentions"], reverse=True)

    valid_days = [d for d in daily if int(d.get("total", 0)) >= 5]
    avg_net = sum(float(d.get("net_score", 0)) for d in valid_days) / max(1, len(valid_days))
    var_net = sum((float(d.get("net_score", 0)) - avg_net) ** 2 for d in valid_days) / max(1, len(valid_days))
    std_net = max(4.0, var_net ** 0.5)
    avg_vol = sum(int(d.get("total", 0)) for d in valid_days) / max(1, len(valid_days))

    enriched_daily: List[Dict[str, Any]] = []
    spikes: List[Dict[str, Any]] = []
    for d in daily:
        tot = max(1, int(d.get("total", 0)))
        pos = int(d.get("positive", 0))
        neg = int(d.get("negative", 0))
        neu = int(d.get("neutral", 0))
        net = float(d.get("net_score", round((pos - neg) / tot * 100, 1)))
        z = (net - avg_net) / std_net
        spike_flag = ""
        if int(d.get("total", 0)) >= 10:
            if z <= -1.25 or (neg / tot >= 0.45):
                spike_flag = "NEG_SPIKE"
            elif z >= 1.25 or (pos / tot >= 0.45):
                spike_flag = "POS_SURGE"
            elif int(d.get("total", 0)) >= avg_vol * 1.65:
                spike_flag = "VOL_SURGE"
        top_t = (d.get("top_topics") or [])
        top_topic_str = ", ".join(str(x.get("name", "")) for x in top_t[:4] if x.get("name"))
        row = {
            **d,
            "pos_pct": round(pos / tot * 100, 1),
            "neg_pct": round(neg / tot * 100, 1),
            "neu_pct": round(neu / tot * 100, 1),
            "net_score": round(net, 1),
            "spike_flag": spike_flag,
            "top_topic_str": top_topic_str,
        }
        enriched_daily.append(row)
        if spike_flag:
            spikes.append({
                "date": row["date"], "flag": spike_flag, "total": row["total"],
                "pos_pct": row["pos_pct"], "neg_pct": row["neg_pct"], "net_score": row["net_score"],
                "top_topic": top_topic_str or row.get("top_department", ""),
                "top_district": row.get("top_district", "Statewide"),
            })

    rec7 = enriched_daily[:7]
    prv7 = enriched_daily[7:14]
    rec7_net = round(sum(x["net_score"] for x in rec7) / max(1, len(rec7)), 1) if rec7 else 0.0
    prv7_net = round(sum(x["net_score"] for x in prv7) / max(1, len(prv7)), 1) if prv7 else rec7_net
    shift = round(rec7_net - prv7_net, 1)
    direction = "IMPROVING" if shift >= 2.0 else ("DECLINING" if shift <= -2.0 else "STABLE")

    return {
        "clusters": clusters,
        "daily": enriched_daily,
        "spikes": spikes[:10],
        "momentum": {
            "recent_7d_net": rec7_net,
            "prev_7d_net": prv7_net,
            "shift": shift,
            "direction": direction,
            "avg_daily_volume": int(round(avg_vol)),
            "baseline_net": round(avg_net, 1),
        },
    }


@app.get("/api/archive-intel")
async def api_archive_intel(
    days: int = Query(default=60, ge=7, le=365),
    rebuild: bool = Query(default=False),
    regen_ai: bool = Query(default=False),
    user: Dict[str, Any] = Depends(require_user),
):
    """
    50K+ Google Sheet Archive Intelligence (PPCA Thematic Clustering + Daily Sentiment + Shared AI Brief):
      - Reads pre-computed Daily_Rollup from Google Sheet in <1s (zero raw 50K scan per request!).
      - Computes thematic topic clusters, daily sentiment trend, 7-day shift & anomaly spikes.
      - Runs ONE shared 6-hour cached AI executive brief across all 50K+ rows (0 credits for team!).
    """
    is_adm = bool(user.get("is_admin"))
    do_rebuild = bool(rebuild and is_adm)
    do_regen_ai = bool(regen_ai and is_adm)

    raw = await _fetch_sheet_rollup_raw(days=days, rebuild=do_rebuild)
    summary = raw.get("summary") or {}
    daily_raw = raw.get("daily") or []

    tot_rows = max(0, int(summary.get("total_rows", 0) or sum(int(d.get("total", 0)) for d in daily_raw)))
    tot_pos = int(summary.get("positive", 0) or sum(int(d.get("positive", 0)) for d in daily_raw))
    tot_neg = int(summary.get("negative", 0) or sum(int(d.get("negative", 0)) for d in daily_raw))
    tot_neu = int(summary.get("neutral", 0) or sum(int(d.get("neutral", 0)) for d in daily_raw))
    denom = max(1, tot_pos + tot_neg + tot_neu)

    analytics = _compute_ppca_clusters_and_anomalies(summary, daily_raw)
    daily_enriched = analytics["daily"]
    clusters = analytics["clusters"]
    spikes = analytics["spikes"]
    momentum = analytics["momentum"]

    ai_cache_key = f"archive_intel_ai:{days}:{summary.get('date_to', '')}:{tot_rows // 250}"
    ai_brief = None
    if not do_regen_ai:
        try:
            _cb_val, _ = AI_SHARED_CACHE.lookup(
                kind="archive_intel", query=ai_cache_key, division="",
                date_str=str(summary.get("date_to") or ""), allow_similar=False,
            )
            if isinstance(_cb_val, dict):
                ai_brief = _cb_val
        except Exception:
            ai_brief = None
    if ai_brief is None and tot_rows >= 5:
        try:
            recent_lines = []
            for d in daily_enriched[:14]:
                samp_t = " | ".join(str(x.get("t", ""))[:75] for x in (d.get("samples") or [])[:2])
                recent_lines.append(
                    f"{d['date']}: total={d['total']}, +{d['pos_pct']}% / -{d['neg_pct']}% (net {d['net_score']:+.1f}) "
                    f"[{d.get('spike_flag') or 'NORMAL'}] topics=({d.get('top_topic_str', '')}) dist={d.get('top_district', '')} :: {samp_t}"
                )
            cluster_lines = [
                f"- {c['name']}: {c['mentions']} mentions (+{c['pos_pct']}% / -{c['neg_pct']}%, net {c['net_score']:+.1f}) kws={[k['term'] for k in c['keywords'][:5]]}"
                for c in clusters[:7]
            ]
            top_dists = ", ".join(f"{x['name']}({x['count']})" for x in (summary.get("top_districts") or [])[:6])
            top_ldrs = ", ".join(f"{x['name']}({x['count']})" for x in (summary.get("top_leaders") or [])[:6])

            sys_p = (
                "You are a senior Rajasthan Political & Media Data Scientist analyzing a large multi-week social & news archive "
                "(50,000+ posts). Return STRICT valid JSON only with keys: "
                '"headline" (1 crisp English+Hindi executive headline), '
                '"overall_verdict" (2-3 crisp sentences on overall public sentiment & mood shift), '
                '"what_is_happening" (array of 4-5 concise bullet strings summarizing the biggest recurring themes/narratives across the archive), '
                '"daily_trend_story" (array of 3-4 bullet strings explaining the biggest daily sentiment spikes, dips, and recent 7-day movement), '
                '"watchouts" (array of 2-3 actionable strategic recommendations). Keep language sharp, factual, zero fluff.'
            )
            usr_p = (
                f"ARCHIVE OVERVIEW: {tot_rows:,} total posts across {len(daily_enriched)} days ({summary.get('date_from', '')} to {summary.get('date_to', '')}).\n"
                f"OVERALL SENTIMENT: Positive {round(tot_pos/denom*100,1)}% ({tot_pos:,}), Negative {round(tot_neg/denom*100,1)}% ({tot_neg:,}), Neutral {round(tot_neu/denom*100,1)}% ({tot_neu:,}), Net Score {round((tot_pos-tot_neg)/denom*100,1):+.1f}.\n"
                f"7-DAY MOMENTUM: Recent 7d net {momentum['recent_7d_net']:+.1f} vs Prev 7d {momentum['prev_7d_net']:+.1f} ({momentum['direction']}, shift {momentum['shift']:+.1f}).\n"
                f"TOP DISTRICTS: {top_dists}\nTOP LEADERS: {top_ldrs}\n\n"
                f"THEMATIC CLUSTERS:\n" + "\n".join(cluster_lines) + "\n\n"
                f"RECENT 14 DAYS DAILY ROLLUP & SAMPLE HEADLINES:\n" + "\n".join(recent_lines)
            )
            raw_ai, prov, _ = await _call_ai_with_trace(
                sys_p, usr_p, tier="smart", max_tokens=700, json_mode=True, feature="Archive 50K Intel",
            )
            parsed = _parse_ai_json(raw_ai)
            if isinstance(parsed, dict) and (parsed.get("overall_verdict") or parsed.get("what_is_happening")):
                ai_brief = {
                    "headline": clean_text(str(parsed.get("headline") or ""))[:180],
                    "overall_verdict": clean_text(str(parsed.get("overall_verdict") or ""))[:520],
                    "what_is_happening": [clean_text(str(x))[:220] for x in (parsed.get("what_is_happening") or [])[:6] if str(x).strip()],
                    "daily_trend_story": [clean_text(str(x))[:220] for x in (parsed.get("daily_trend_story") or [])[:5] if str(x).strip()],
                    "watchouts": [clean_text(str(x))[:220] for x in (parsed.get("watchouts") or [])[:4] if str(x).strip()],
                    "provider": prov,
                    "generated_at_ist": datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST"),
                }
                AI_SHARED_CACHE.store(
                    kind="archive_intel", query=ai_cache_key, payload=ai_brief,
                    division="", date_str=str(summary.get("date_to") or ""), saved_by=user["email"],
                )
                _schedule_ai_cache_persist()
        except Exception as e:
            log.warning("archive-intel AI skip: %s", e)

    return {
        "ok": True,
        "sheet_configured": bool(GSHEET_WEBHOOK_URL),
        "fallback_mode": bool(raw.get("fallback_mode")),
        "needs_script_upgrade": bool(raw.get("needs_script_upgrade")),
        "script_error": raw.get("script_error", "") if is_adm else "",
        "sheet_url": raw.get("sheet_url", "") if is_adm else "",
        "overview": {
            "total_rows": tot_rows,
            "positive": tot_pos, "negative": tot_neg, "neutral": tot_neu,
            "pos_pct": round(tot_pos / denom * 100, 1),
            "neg_pct": round(tot_neg / denom * 100, 1),
            "neu_pct": round(tot_neu / denom * 100, 1),
            "net_score": round((tot_pos - tot_neg) / denom * 100, 1),
            "days_count": len(daily_enriched),
            "date_from": summary.get("date_from") or (daily_enriched[-1]["date"] if daily_enriched else ""),
            "date_to": summary.get("date_to") or (daily_enriched[0]["date"] if daily_enriched else ""),
            "updated_at_ist": summary.get("updated_at_ist") or datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST"),
            "sources": summary.get("sources") or {},
        },
        "momentum": momentum,
        "clusters": clusters,
        "spikes": spikes,
        "top_districts": (summary.get("top_districts") or [])[:12],
        "top_departments": (summary.get("top_departments") or [])[:10],
        "top_leaders": (summary.get("top_leaders") or [])[:12],
        "top_terms": (summary.get("top_terms") or [])[:30],
        "daily": daily_enriched,
        "ai_brief": ai_brief,
    }



# ============================================================================
# ENTERPRISE POLITICAL INTELLIGENCE OS ROUTER & MODULAR FRONTEND ASSET
# ============================================================================
_OS_UI_CACHE: Dict[str, Any] = {"mtime": 0.0, "raw": b"", "gz": b"", "etag": ""}


@app.get("/intel_os_ui.js")
async def serve_intel_os_ui(request: Request):
    p = Path(__file__).parent / "intel_os_ui.js"
    if not p.exists():
        raise HTTPException(404, "intel_os_ui.js not found")
    mt = p.stat().st_mtime
    if not _OS_UI_CACHE["raw"] or _OS_UI_CACHE["mtime"] != mt:
        raw = p.read_bytes()
        import gzip as _gz
        _OS_UI_CACHE.update({
            "mtime": mt,
            "raw": raw,
            "gz": _gz.compress(raw, compresslevel=6),
            "etag": '"' + hashlib.md5(raw).hexdigest()[:16] + '"',
        })
    inm = (request.headers.get("if-none-match") or "").strip()
    if inm and inm == _OS_UI_CACHE["etag"]:
        return Response(status_code=304, headers={"ETag": _OS_UI_CACHE["etag"], "Cache-Control": "no-cache"})
    ae = (request.headers.get("accept-encoding") or "").lower()
    if "gzip" in ae and _OS_UI_CACHE["gz"]:
        return Response(
            content=_OS_UI_CACHE["gz"],
            media_type="application/javascript; charset=utf-8",
            headers={"Content-Encoding": "gzip", "Vary": "Accept-Encoding", "ETag": _OS_UI_CACHE["etag"], "Cache-Control": "no-cache"},
        )
    return Response(
        content=_OS_UI_CACHE["raw"],
        media_type="application/javascript; charset=utf-8",
        headers={"ETag": _OS_UI_CACHE["etag"], "Cache-Control": "no-cache"},
    )


app.include_router(
    create_intel_os_router(
        engine=INTEL_OS,
        require_user=require_user,
        require_admin=require_admin,
        consume_ai_quota=_consume_ai_quota_atomic,
        refund_ai_quota=_refund_ai_quota_atomic,
        record_audit=record_user_event,
        get_effective_hidden_tabs=_get_effective_hidden_tabs,
    )
)
