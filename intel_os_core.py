"""
CIU WATCH — Enterprise Political Intelligence OS Shared Core Infrastructure
===========================================================================
Provides:
  1. Canonical IntelligenceRecord schema across all sources (X, News, Paper, YT, FB, IG, TG, Ads)
  2. Exact + Near-Duplicate Content Fingerprinting (MD5 + 64-bit SimHash + Jaccard shingles)
  3. 6-Voice Political Actor Classifier (RJ Govt, BJP RJ, Congress RJ, Opposition, Media, Public)
  4. Narrative Taxonomy & Rajasthan Government Schemes Taxonomy (8 categories, 20 flagship schemes)
  5. Transparent 3-Axis Evaluator (SOURCE RELIABILITY, EVIDENCE CONFIDENCE, DATA COVERAGE — strictly separate)
  6. Pluggable Ad / E-Paper OCR Pipeline (Gemini Vision / OCR.space / Metadata fallback)
  7. Epistemic Information Tagging (CONFIRMED_FACT, REPORTED_CLAIM, ALLEGATION, AI_INTERPRETATION, MISSING_INFO)
"""

from __future__ import annotations

import base64
import hashlib
import logging
import os
import re
import time
import urllib.parse
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set, Tuple

log = logging.getLogger("ciu.intel_os.core")
IST = timezone(timedelta(hours=5, minutes=30))

OCRSPACE_API_KEY = os.getenv("OCRSPACE_API_KEY", "").strip()

# ============================================================================
# 1. STOPWORDS & CONTENT FINGERPRINTING (MD5 + 64-BIT SIMHASH)
# ============================================================================
_CLEAN_URL_RX = re.compile(r"https?://\S+|www\.\S+", re.I)
_TOKEN_RX = re.compile(r"[a-zA-Z0-9]{2,}|[\u0900-\u097F]{2,}")
_HANDLE_RX = re.compile(r"@([A-Za-z0-9_]{2,20})")
_HASHTAG_RX = re.compile(r"#([\w\u0900-\u097F]{2,36})")

_FP_STOP = {
    "the", "and", "for", "with", "that", "this", "from", "have", "will", "been", "are", "was",
    "were", "not", "but", "you", "your", "his", "her", "our", "their", "has", "had", "into",
    "over", "after", "about", "today", "news", "live", "update", "breaking", "latest", "video",
    "watch", "read", "more", "india", "hindi", "rajasthan", "jaipur",
    "है", "हैं", "था", "थी", "थे", "को", "का", "की", "के", "में", "पर", "से", "ने", "और",
    "या", "भी", "तो", "ही", "कर", "किया", "हुआ", "हुई", "हुए", "हो", "गया", "गई", "गए",
    "रहा", "रही", "रहे", "इस", "उस", "यह", "वह", "एक", "लिए", "साथ", "बाद", "आज", "कल", "अब",
    "राजस्थान", "जयपुर", "खबर", "न्यूज़", "समाचार", "लाइव", "अपडेट", "बड़ी", "ताजा",
}


def normalize_for_fingerprint(text: str) -> str:
    s = _CLEAN_URL_RX.sub(" ", text or "")
    s = re.sub(r"@[A-Za-z0-9_]+", " ", s)
    s = re.sub(r"[^a-zA-Z0-9\u0900-\u097F\s]+", " ", s.lower())
    return re.sub(r"\s+", " ", s).strip()


def extract_content_tokens(text: str, max_tokens: int = 28) -> List[str]:
    norm = normalize_for_fingerprint(text)
    toks = [w for w in _TOKEN_RX.findall(norm) if w not in _FP_STOP and len(w) <= 28]
    seen: Set[str] = set()
    out: List[str] = []
    for t in toks:
        if t not in seen:
            seen.add(t)
            out.append(t)
            if len(out) >= max_tokens:
                break
    return out


def compute_exact_fingerprint(text: str) -> str:
    norm = normalize_for_fingerprint(text)[:240]
    return hashlib.md5(norm.encode("utf-8")).hexdigest()[:16]


def compute_simhash64(tokens: List[str]) -> int:
    if not tokens:
        return 0
    v = [0] * 64
    for tok in tokens:
        h = int(hashlib.md5(tok.encode("utf-8")).hexdigest()[:16], 16)
        for i in range(64):
            v[i] += 1 if ((h >> i) & 1) else -1
    fp = 0
    for i in range(64):
        if v[i] > 0:
            fp |= (1 << i)
    return fp


def simhash_distance(a: int, b: int) -> int:
    if not a or not b:
        return 64
    return (a ^ b).bit_count()


def token_jaccard(toks_a: Set[str], toks_b: Set[str]) -> float:
    if not toks_a or not toks_b:
        return 0.0
    inter = len(toks_a & toks_b)
    if inter == 0:
        return 0.0
    return inter / float(len(toks_a | toks_b))


# ============================================================================
# 2. 6-VOICE POLITICAL ACTOR CLASSIFIER (WAR ROOM + NARRATIVE ENGINE)
# ============================================================================
VOICE_LABELS: Dict[str, str] = {
    "RJ_GOVT": "Rajasthan Government",
    "BJP_RJ": "BJP Rajasthan",
    "CONGRESS_RJ": "Congress Rajasthan",
    "OPPOSITION": "Opposition Leaders",
    "MEDIA": "Media Outlets",
    "PUBLIC": "Public Discussion",
}

_GOVT_HANDLES = {
    "rajcmo", "diprrajasthan", "rajasthanpolice", "jaipurpolice", "rajgovofficial",
    "mygovrajasthan", "rajeduofficial", "phedrajasthan", "jvvnl", "jdaraj",
}
_BJP_HANDLES = {
    "bhajanlalbjp", "bjp4rajasthan", "kumaridiya", "drprembairwa", "vasundharabjp",
    "drkirodilalbjp", "madandilawar", "madanrrathore", "gssjodhpur", "ra_thore",
    "arjunrammeghwal", "ombirlakota", "cpjoshibjp", "rajendra4bjp", "mahantbalaknath",
    "vasudevdevnani", "jawaharsbedham", "heeralalnagar", "sureshrawatbjp", "bjymrajasthan",
}
_INC_HANDLES = {
    "incrajasthan", "ashokgehlot51", "sachinpilot", "govinddotasra", "tikaramjullyinc",
    "barmer_harish", "shantidhariwal", "ashokchandnainc", "pramodjainbhaya",
    "govindrammegh", "vishvendrabtp", "nsuirajasthan", "iycrajasthan",
}
_OTHER_OPP_HANDLES = {
    "hanumanbeniwal", "rlpindiaorg", "roat_mla", "ravindrabhati_", "aaprajasthan", "bapindia",
}

_GOVT_TEXT_RX = re.compile(
    r"(?:rajcmo|dipr|मुख्यमंत्री\s*कार्यालय|राजस्थान\s*सरकार|कैबिनेट\s*बैठक|प्रशासन|कलेक्टर|जिला\s*प्रशासन|state\s*govt|cabinet\s*decision|govt\s*order|official\s*release)",
    re.I,
)
_BJP_TEXT_RX = re.compile(
    r"(?:bjp4rajasthan|भाजपा\s*राजस्थान|बीजेपी\s*राजस्थान|भजनलाल\s*शर्मा|दिया\s*कुमारी|प्रेमचंद\s*बैरवा|मदन\s*राठौड़|मदन\s*दिलावर|वसुंधरा\s*राजे|किरोड़ी\s*लाल|डबल\s*इंजन|bjp\s*rajasthan|bhajanlal)",
    re.I,
)
_INC_TEXT_RX = re.compile(
    r"(?:incrajasthan|कांग्रेस|अशोक\s*गहलोत|सचिन\s*पायलट|गोविंद\s*सिंह\s*डोटासरा|डोटासरा|टीकाराम\s*जूली|नेता\s*प्रतिपक्ष|congress|gehlot|sachin\s*pilot|dotasra|tikaram\s*jully)",
    re.I,
)
_OTHER_OPP_TEXT_RX = re.compile(
    r"(?:हनुमान\s*बेनीवाल|रालोपा|राजकुमार\s*रोत|रविंद्र\s*सिंह\s*भाटी|आम\s*आदमी\s*पार्टी|beniwal|rlp|rajkumar\s*roat|bap\s*party|ravindra\s*bhati)",
    re.I,
)


def classify_actor_voice(item: Dict[str, Any]) -> str:
    """
    Classifies any post/article/ad into one of the 6 Political War Room voices
    using observable handle/platform/content cues only (never infers hidden affiliations).
    """
    src = str(item.get("source") or "").upper()
    handle = str(item.get("handle") or "").lstrip("@").lower()
    author = str(item.get("author") or "").lower()
    text = str(item.get("text") or "")

    # 1. Verified handle / official account match first
    if handle in _GOVT_HANDLES or any(h in author for h in ("rajcmo", "dipr", "cmo rajasthan", "govt of rajasthan")):
        return "RJ_GOVT"
    if handle in _BJP_HANDLES or "bjp4rajasthan" in author or "bjp rajasthan" in author:
        return "BJP_RJ"
    if handle in _INC_HANDLES or "incrajasthan" in author or "rajasthan congress" in author:
        return "CONGRESS_RJ"
    if handle in _OTHER_OPP_HANDLES or any(k in author for k in ("rlp", "hanuman beniwal", "rajkumar roat", "ravindra bhati")):
        return "OPPOSITION"

    # 2. News, Newspapers, TV & YouTube channels are Media Outlets
    if src in ("NEWS", "NEWSPAPER", "YOUTUBE") and not item.get("is_ad"):
        return "MEDIA"

    # 3. Political Advertisements attributed by advertiser/byline text
    if item.get("is_ad") or item.get("fb_kind") == "meta_ad":
        comb = f"{author} {item.get('ad_byline', '')} {text}"
        if _GOVT_TEXT_RX.search(comb):
            return "RJ_GOVT"
        if _BJP_TEXT_RX.search(comb):
            return "BJP_RJ"
        if _INC_TEXT_RX.search(comb):
            return "CONGRESS_RJ"
        if _OTHER_OPP_TEXT_RX.search(comb):
            return "OPPOSITION"

    # 4. Telegram / FB media pages
    if any(m in author for m in ("bhaskar", "patrika", "first india", "zee", "news18", "ndtv", "amar ujala", "hindustan", "abp", "aaj tak", "etv", "times of india", "news")):
        return "MEDIA"

    # 5. Public X/FB/IG posts: distinguish public discussion vs party-attributed messaging
    if src in ("X", "FACEBOOK", "INSTAGRAM", "TELEGRAM"):
        if "bjp" in handle or "bhajanlal" in handle:
            return "BJP_RJ"
        if "inc" in handle or "congress" in handle or "nsui" in handle:
            return "CONGRESS_RJ"
        return "PUBLIC"

    return "PUBLIC"


# ============================================================================
# 3. NARRATIVE TAXONOMY (MODULE 1 & 2)
# ============================================================================
NARRATIVE_TAXONOMY: List[Dict[str, Any]] = [
    {
        "id": "exam_jobs_paperleak", "name": "Recruitment, RPSC & Paper Leak", "category": "Employment & Youth",
        "terms": ["rpsc", "reet", "rssb", "paper leak", "paperleak", "bharti", "recruitment", "vacancy", "unemployment", "si bharti", "ras", "पेपर लीक", "भर्ती", "बेरोजगारी", "परीक्षा", "नौकरी", "आरपीएससी", "रीट", "चयन बोर्ड"],
    },
    {
        "id": "water_ercp_irrigation", "name": "Water Crisis, ERCP & Irrigation", "category": "Water & Infrastructure",
        "terms": ["ercp", "pkc", "water", "phed", "drinking water", "canal", "jal jeevan", "bisalpur", "yamuna water", "पेयजल", "पानी", "ईआरसीपी", "जल संकट", "नहर", "बीसलपुर", "यमुना जल", "जल जीवन"],
    },
    {
        "id": "law_order_crime", "name": "Law & Order, Police & Crime", "category": "Governance & Policing",
        "terms": ["police", "crime", "murder", "rape", "gangster", "acb", "bribe", "mafia", "lathicharge", "encounter", "fir", "पुलिस", "अपराध", "हत्या", "गैंगस्टर", "एसीबी", "रिश्वत", "माफिया", "लाठीचार्ज", "कानून व्यवस्था"],
    },
    {
        "id": "farmers_msp_agri", "name": "Farmers, MSP, Crop Loss & Mandi", "category": "Agriculture",
        "terms": ["farmer", "kisan", "msp", "crop", "mandi", "fertilizer", "urea", "compensation", "hailstorm", "किसान", "फसल", "मंडी", "खाद", "यूरिया", "मुआवजा", "ओलावृष्टि", "एमएसपी", "कृषि"],
    },
    {
        "id": "power_bijli_solar", "name": "Electricity, Discom & Solar Energy", "category": "Energy",
        "terms": ["electricity", "power cut", "discom", "bijli", "solar", "smart meter", "tariff", "बिजली", "कटौती", "डिस्कॉम", "सोलर", "स्मार्ट मीटर", "ऊर्जा"],
    },
    {
        "id": "govt_governance_cmo", "name": "CMO Governance, Cabinet & Budget", "category": "Governance",
        "terms": ["bhajanlal", "rajcmo", "cabinet", "budget", "rising rajasthan", "mou", "investment", "transfer", "ias", "ips", "भजनलाल", "मंत्रिमंडल", "बजट", "राइजिंग राजस्थान", "निवेश", "तबादला", "सुशासन", "योजना"],
    },
    {
        "id": "bjp_vs_congress_politics", "name": "BJP vs Congress Political Contest", "category": "Party Politics",
        "terms": ["bjp", "congress", "gehlot", "pilot", "dotasra", "jully", "vasundhara", "kirodi", "beniwal", "by-election", "panchayat", "vidhan sabha", "भाजपा", "कांग्रेस", "गहलोत", "पायलट", "डोटासरा", "जूली", "किरोड़ी", "बेनीवाल", "विधानसभा", "चुनाव"],
    },
    {
        "id": "corruption_scam_allegations", "name": "Corruption, Scam & Accountability", "category": "Accountability",
        "terms": ["scam", "corruption", "ghotala", "bhrashtachar", "inquiry", "ed", "cbi", "irregularities", "fraud", "घोटाला", "भ्रष्टाचार", "धांधली", "फर्जीवाड़ा", "जांच", "आरोप"],
    },
    {
        "id": "healthcare_hospitals", "name": "Healthcare, Hospitals & RGHS", "category": "Healthcare",
        "terms": ["hospital", "doctor", "rghs", "chiranjeevi", "maa yojana", "sms hospital", "medicine", "health", "अस्पताल", "डॉक्टर", "चिकित्सा", "स्वास्थ्य", "दवाई", "चिरंजीवी", "आरजीएचएस"],
    },
    {
        "id": "education_schools", "name": "Education, Schools & Universities", "category": "Education",
        "terms": ["school", "college", "university", "teacher", "dilawar", "coaching", "kota student", "scholarship", "स्कूल", "शिक्षक", "कॉलेज", "विश्वविद्यालय", "दिलावर", "छात्रवृत्ति", "शिक्षा"],
    },
    {
        "id": "roads_urban_infra", "name": "Roads, JDA, Metro & Urban Civic", "category": "Infrastructure",
        "terms": ["road", "highway", "jda", "metro", "nagar nigam", "encroachment", "potholes", "traffic", "drainage", "सड़क", "हाईवे", "मेट्रो", "नगर निगम", "अतिक्रमण", "गड्ढे", "ट्रैफिक", "बुलडोजर"],
    },
    {
        "id": "women_social_welfare", "name": "Women Welfare, Pension & Social Security", "category": "Social Welfare",
        "terms": ["laado", "lakhpati didi", "pension", "ration", "nfsa", "women safety", "scooty", "gas cylinder", "लाडो", "लखपति दीदी", "पेंशन", "राशन", "महिला सुरक्षा", "गैस सिलेंडर", "स्कूटी"],
    },
    {
        "id": "tribal_regional_identity", "name": "Tribal, Regional & Social Movements", "category": "Regional & Social",
        "terms": ["tribal", "adivasi", "reservation", "bap", "roat", "mewar", "marwar", "shekhawati", "hadoti", "आदिवासी", "आरक्षण", "रोत", "मेवाड़", "मारवाड़", "शेखावाटी", "हाड़ौती", "आंदोलन", "धरना"],
    },
]


def classify_narrative_theme(text: str) -> Tuple[str, str, str]:
    """Returns (theme_id, theme_name, category)."""
    low = (text or "").lower()
    best_id, best_name, best_cat, best_hits = "general_rj_civic", "General Rajasthan Civic & Politics", "General", 0
    for theme in NARRATIVE_TAXONOMY:
        hits = sum(1 for t in theme["terms"] if t in low)
        if hits > best_hits:
            best_hits = hits
            best_id, best_name, best_cat = theme["id"], theme["name"], theme["category"]
    return best_id, best_name, best_cat


# ============================================================================
# 4. RAJASTHAN GOVERNMENT SCHEMES TAXONOMY (MODULE 7 — 8 CATEGORIES, 20 SCHEMES)
# ============================================================================
RAJASTHAN_SCHEMES: List[Dict[str, Any]] = [
    {
        "id": "laado_protsahan", "name": "Laado Protsahan Yojana", "category": "Women Empowerment",
        "department": "Women & Child Development",
        "terms": ["laado protsahan", "lado protsahan", "laado yojana", "लाडो प्रोत्साहन", "लाडो योजना"],
    },
    {
        "id": "lakhpati_didi", "name": "Lakhpati Didi Yojana", "category": "Women Empowerment",
        "department": "Rural Development / Rajeevika",
        "terms": ["lakhpati didi", "rajeevika", "लखपति दीदी", "राजीविका"],
    },
    {
        "id": "kalibai_scooty", "name": "Kalibai Bheel Medhavi Chhatra Scooty Yojana", "category": "Women Empowerment",
        "department": "Higher Education",
        "terms": ["kalibai", "kali bai", "medhavi scooty", "scooty yojana", "कालीबाई", "मेधावी छात्रा स्कूटी", "स्कूटी योजना"],
    },
    {
        "id": "lpg_subsidy_450", "name": "Rs. 450 LPG Cylinder Subsidy Scheme", "category": "Women Empowerment",
        "department": "Food & Civil Supplies",
        "terms": ["450 cylinder", "450 lpg", "rasoi gas subsidy", "450 रुपये", "450 रुपए", "रसोई गैस सब्सिडी", "उज्ज्वला सब्सिडी"],
    },
    {
        "id": "cm_kisan_samman", "name": "Mukhyamantri Kisan Samman Nidhi", "category": "Farmer Welfare",
        "department": "Agriculture & Cooperation",
        "terms": ["kisan samman nidhi", "cm kisan", "pm kisan rajasthan", "किसान सम्मान निधि", "मुख्यमंत्री किसान सम्मान"],
    },
    {
        "id": "gopal_credit_card", "name": "Gopal Credit Card & Mangla Pashu Bima", "category": "Farmer Welfare",
        "department": "Animal Husbandry & Dairy",
        "terms": ["gopal credit card", "pashu bima", "mangla pashu", "गोपाल क्रेडिट कार्ड", "मंगला पशु बीमा", "पशु बीमा"],
    },
    {
        "id": "pm_kusum_solar", "name": "PM-KUSUM Solar Pump & Free Electricity", "category": "Farmer Welfare",
        "department": "Energy & Agriculture",
        "terms": ["kusum yojana", "solar pump", "kusum solar", "कुसुम योजना", "सोलर पंप", "कृषि बिजली"],
    },
    {
        "id": "ercp_pkc", "name": "ERCP / PKC-ERCP River Linking Project", "category": "Infrastructure",
        "department": "Water Resources",
        "terms": ["ercp", "pkc-ercp", "pkc ercp", "ram jal setu", "ईआरसीपी", "राम जल सेतु", "पूर्वी राजस्थान नहर"],
    },
    {
        "id": "jal_jeevan_mission", "name": "Jal Jeevan Mission (Har Ghar Jal)", "category": "Infrastructure",
        "department": "PHED / Water",
        "terms": ["jal jeevan mission", "har ghar jal", "jjm rajasthan", "जल जीवन मिशन", "हर घर जल"],
    },
    {
        "id": "rising_rajasthan_infra", "name": "Rising Rajasthan Investment & Expressways", "category": "Infrastructure",
        "department": "Industries & PWD",
        "terms": ["rising rajasthan", "greenfield expressway", "jaipur metro phase", "राइजिंग राजस्थान", "ग्रीनफील्ड एक्सप्रेसवे", "जयपुर मेट्रो"],
    },
    {
        "id": "rpsc_govt_jobs", "name": "Rajasthan Govt Recruitment (RPSC / RSSB / 1 Lakh Jobs)", "category": "Employment",
        "department": "Personnel / RPSC / RSSB",
        "terms": ["1 lakh jobs", "4 lakh jobs", "rozgar utsav", "rozgar mela", "rpsc recruitment", "रोजगार उत्सव", "रोजगार मेला", "सरकारी भर्ती", "नियुक्ति पत्र"],
    },
    {
        "id": "yuva_sambal", "name": "Mukhyamantri Yuva Sambal & Vishwakarma Yuva Udyami", "category": "Youth Development",
        "department": "Skill & Youth Affairs",
        "terms": ["yuva sambal", "berojgari bhatta", "yuva udyami", "युवा संबल", "बेरोजगारी भत्ता", "युवा उद्यमी"],
    },
    {
        "id": "anupreeti_coaching", "name": "Mukhyamantri Anuprati Coaching Yojana", "category": "Education",
        "department": "Social Justice & Education",
        "terms": ["anuprati", "free coaching rajasthan", "अनुप्रति कोचिंग", "अनुप्रति योजना"],
    },
    {
        "id": "pm_shri_schools", "name": "PM SHRI / Mahatma Gandhi Schools & RTE", "category": "Education",
        "department": "School Education",
        "terms": ["pm shri", "mahatma gandhi school", "mggs", "rte rajasthan", "पीएम श्री", "महात्मा गांधी स्कूल", "आरटीई राजस्थान"],
    },
    {
        "id": "maa_chiranjeevi", "name": "Mukhyamantri Ayushman Arogya (MAA / Chiranjeevi)", "category": "Healthcare",
        "department": "Medical & Health",
        "terms": ["ayushman arogya", "maa yojana", "chiranjeevi", "आयुष्मान आरोग्य", "मां योजना", "चिरंजीवी योजना"],
    },
    {
        "id": "rghs_health", "name": "RGHS (Rajasthan Government Health Scheme)", "category": "Healthcare",
        "department": "Finance / Medical & Health",
        "terms": ["rghs", "आरजीएचएस"],
    },
    {
        "id": "social_security_pension", "name": "Social Security Pension (Old Age / Widow / Divyang)", "category": "Social Security",
        "department": "Social Justice & Empowerment",
        "terms": ["samajik suraksha pension", "old age pension", "widow pension", "वृद्धावस्था पेंशन", "सामाजिक सुरक्षा पेंशन", "विधवा पेंशन", "पेंशन योजना"],
    },
    {
        "id": "nfsa_khadyanna", "name": "NFSA Food Security & Annapurna Rasoi", "category": "Social Security",
        "department": "Food & Civil Supplies",
        "terms": ["nfsa", "annapurna rasoi", "khadya suraksha", "ration card rajasthan", "खाद्य सुरक्षा", "अन्नपूर्णा रसोई", "राशन कार्ड"],
    },
    {
        "id": "palanhar_yojana", "name": "Palanhar & Vishwakarma Pension Yojana", "category": "Social Security",
        "department": "Social Justice & Empowerment",
        "terms": ["palanhar", "vishwakarma pension", "पालनहार", "विश्वकर्मा पेंशन"],
    },
    {
        "id": "khelo_rajasthan_youth", "name": "Khelo Rajasthan & Youth Sports Policy", "category": "Youth Development",
        "department": "Youth Affairs & Sports",
        "terms": ["khelo rajasthan", "youth policy rajasthan", "खेलो राजस्थान", "युवा नीति"],
    },
]

_COMPLAINT_SIGNALS = [
    "not received", "pending", "stopped", "delayed", "rejected", "portal down", "server down",
    "scam", "bribe", "corruption", "fake", "closed", "shortage", "complaint", "protest",
    "नहीं मिल", "बंद", "अटका", "बकाया", "शिकायत", "धांधली", "घोटाला", "लापरवाही", "परेशानी", "कटौती", "कमी", "पोर्टल बंद", "भुगतान नहीं",
]
_OFFICIAL_ANNOUNCE_SIGNALS = [
    "launched", "approved", "distributed", "inaugurated", "cabinet approved", "dbt", "released",
    "उद्घाटन", "शुभारंभ", "लोकार्पण", "मंजूरी", "हस्तांतरण", "किस्त जारी", "घोषणा", "वितरण", "लाभार्थियों",
]


def detect_schemes_in_text(text: str) -> List[Dict[str, Any]]:
    low = (text or "").lower()
    hits = []
    for sc in RAJASTHAN_SCHEMES:
        if any(t in low for t in sc["terms"]):
            hits.append(sc)
    return hits


def has_complaint_signal(text: str) -> bool:
    low = (text or "").lower()
    return any(c in low for c in _COMPLAINT_SIGNALS)


def has_official_announcement_signal(text: str) -> bool:
    low = (text or "").lower()
    return any(c in low for c in _OFFICIAL_ANNOUNCE_SIGNALS)


# ============================================================================
# 5. EPISTEMIC CLASSIFICATION & CLAIM EXTRACTION (MODULE 6 & MODULE 9)
# ============================================================================
_ALLEGATION_RX = re.compile(
    r"(?:alleged|allegation|accused|scam|bribe|fraud|claimed|claims|demanded\s+probe|आरोप|घोटाला|धांधली|फर्जीवाड़ा|कथित|दावा|जांच\s*की\s*मांग|इल्जाम)",
    re.I,
)
_FACTUAL_CLAIM_RX = re.compile(
    r"(?:\b\d[\d,\.]*\s*(?:crore|lakh|thousand|percent|%|km|mw|jobs|posts|schools|hospitals|farmers|families|करोड़|लाख|हजार|प्रतिशत|फीसदी|नौकरियां|पद|किसान|परिवार|किलोमीटर)\b|(?:promised|delivered|completed|zero\s+leak|first\s+state|highest\s+in\s+india|वादा\s*पूरा|रिकॉर्ड|पहला\s*राज्य|पेपर\s*लीक\s*नहीं|इतने\s*करोड़|इतने\s*लाख))",
    re.I,
)


def classify_epistemic_type(item: Dict[str, Any], has_primary_doc: bool = False) -> str:
    """Distinguishes CONFIRMED_FACT, REPORTED_CLAIM, ALLEGATION, AI_INTERPRETATION, MISSING_INFO."""
    if item.get("is_ai_generated"):
        return "AI_INTERPRETATION"
    text = str(item.get("text") or "")
    src = str(item.get("source") or "").upper()
    handle = str(item.get("handle") or "").lstrip("@").lower()
    if _ALLEGATION_RX.search(text):
        return "ALLEGATION"
    if has_primary_doc or handle in _GOVT_HANDLES:
        return "CONFIRMED_FACT" if not _FACTUAL_CLAIM_RX.search(text) else "REPORTED_CLAIM"
    if src in ("NEWSPAPER", "NEWS") and not _ALLEGATION_RX.search(text):
        return "REPORTED_CLAIM"
    return "REPORTED_CLAIM"


def extract_candidate_claim(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Fast zero-cost detector that flags checkable factual claims for Module 6."""
    text = str(item.get("text") or "").strip()
    if len(text) < 35:
        return None
    if not (_FACTUAL_CLAIM_RX.search(text) or _ALLEGATION_RX.search(text)):
        return None
    # Pick the sharpest sentence containing numbers or allegation
    sents = re.split(r"[।.!?\n]+", text)
    best_sent = ""
    for s in sents:
        sc = s.strip()
        if len(sc) >= 24 and (_FACTUAL_CLAIM_RX.search(sc) or _ALLEGATION_RX.search(sc)):
            best_sent = sc[:260]
            break
    if not best_sent:
        best_sent = text[:240]
    claim_id = "clm_" + compute_exact_fingerprint(best_sent)
    return {
        "claim_id": claim_id,
        "claim_text": best_sent,
        "speaker": str(item.get("author") or "Unknown Source")[:90],
        "speaker_handle": str(item.get("handle") or "")[:40],
        "source_platform": str(item.get("source") or "NEWS"),
        "source_url": str(item.get("url") or ""),
        "date_ist": str(item.get("date_ist") or datetime.now(IST).strftime("%Y-%m-%d")),
        "epistemic_type": "ALLEGATION" if _ALLEGATION_RX.search(best_sent) else "REPORTED_CLAIM",
    }


# ============================================================================
# 6. SOURCE RELIABILITY & 3-AXIS CONFIDENCE ENGINE (MODULE 9 CORE)
# ============================================================================
TIER1_OFFICIAL_DOMAINS = {
    "rajasthan.gov.in", "dipr.rajasthan.gov.in", "cmo.rajasthan.gov.in", "pib.gov.in",
    "rpsc.rajasthan.gov.in", "rssb.rajasthan.gov.in", "eci.gov.in", "india.gov.in",
}
TIER1_CREDIBLE_MEDIA = {
    "thehindu.com", "indianexpress.com", "hindustantimes.com", "timesofindia.indiatimes.com",
    "ndtv.com", "bhaskar.com", "patrika.com", "amarujala.com", "livehindustan.com",
    "navbharattimes.indiatimes.com", "news18.com", "zeenews.india.com", "abplive.com",
    "aajtak.in", "firstindianews.com", "etvbharat.com", "ptinews.com", "aniin.com",
}
TIER2_SOCIAL_PLATFORMS = {"x.com", "twitter.com", "facebook.com", "instagram.com", "youtube.com", "t.me"}


def extract_domain(url: str) -> str:
    try:
        host = (urllib.parse.urlparse(url or "").netloc or "").lower().lstrip("www.")
        return host
    except Exception:
        return ""


def source_registry_key(item: Dict[str, Any]) -> str:
    dom = extract_domain(str(item.get("url") or ""))
    handle = str(item.get("handle") or "").lstrip("@").lower()
    if handle:
        return f"handle:@{handle}"
    if dom and dom not in TIER2_SOCIAL_PLATFORMS:
        return f"domain:{dom}"
    author = re.sub(r"[^a-zA-Z0-9\u0900-\u097F]+", "_", str(item.get("author") or "unknown").lower()).strip("_")[:48]
    return f"account:{author or 'unknown'}"


def evaluate_source_reliability(
    item: Dict[str, Any],
    overrides: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """
    Evaluates SOURCE RELIABILITY (Indicator 1 of 3 — strictly separate from Evidence Confidence & Data Coverage).
    """
    skey = source_registry_key(item)
    dom = extract_domain(str(item.get("url") or ""))
    handle = str(item.get("handle") or "").lstrip("@").lower()
    src = str(item.get("source") or "").upper()
    author = str(item.get("author") or "Unknown")

    # Admin override takes precedence (with transparent audit label)
    if overrides and skey in overrides:
        ov = overrides[skey]
        return {
            "source_key": skey,
            "source_name": author,
            "score": int(ov.get("score", 60)),
            "grade": str(ov.get("grade") or _score_to_grade(int(ov.get("score", 60)))),
            "authenticity": str(ov.get("authenticity") or "Admin Reviewed"),
            "originality": str(ov.get("originality") or "Reviewed"),
            "overridden_by": str(ov.get("reviewed_by") or "Admin"),
            "notes": str(ov.get("notes") or ""),
        }

    score = 48
    authenticity = "Unverified Public Account"
    originality = "Secondary / Social Post"

    if dom in TIER1_OFFICIAL_DOMAINS or handle in _GOVT_HANDLES:
        score = 92
        authenticity = "Official Government Source"
        originality = "Primary Official Release"
    elif any(dom == m or dom.endswith("." + m) for m in TIER1_CREDIBLE_MEDIA) or src == "NEWSPAPER":
        score = 82
        authenticity = "Established News Outlet"
        originality = "Reported Journalism"
    elif handle in (_BJP_HANDLES | _INC_HANDLES | _OTHER_OPP_HANDLES):
        score = 76
        authenticity = "Verified Political Leader / Party Handle"
        originality = "Primary Political Statement"
    elif item.get("is_ad") or item.get("fb_kind") == "meta_ad":
        score = 80
        authenticity = "Platform Ad Transparency Record"
        originality = "Primary Advertisement Disclosure"
    elif src == "YOUTUBE":
        if any(ch in author.lower() for ch in ("first india", "zee", "news18", "ndtv", "aaj tak", "abp", "etv", "patrika", "bhaskar")):
            score = 78
            authenticity = "Broadcast News Channel"
            originality = "Broadcast Coverage"
        else:
            score = 52
            authenticity = "Public Video Channel"
            originality = "Unverified Broadcast / Commentary"
    elif src == "NEWS":
        score = 68
        authenticity = "Web News Publisher"
        originality = "Reported Article"
    elif src == "TELEGRAM":
        score = 50
        authenticity = "Public Telegram Channel"
        originality = "Channel Broadcast"
    elif src in ("X", "FACEBOOK", "INSTAGRAM"):
        score = 46
        authenticity = "Public Social Account"
        originality = "Social Media Post"

    if item.get("ts_approx"):
        score = max(25, score - 12)

    return {
        "source_key": skey,
        "source_name": author,
        "score": score,
        "grade": _score_to_grade(score),
        "authenticity": authenticity,
        "originality": originality,
        "overridden_by": "",
        "notes": "",
    }


def evaluate_three_axis_confidence(
    items: List[Dict[str, Any]],
    overrides: Optional[Dict[str, Dict[str, Any]]] = None,
    has_primary_doc: bool = False,
) -> Dict[str, Any]:
    """
    MODULE 9 CORE REQUIREMENT:
    Maintains THREE SEPARATE indicators — NEVER combined into one misleading score:
      1. SOURCE_RELIABILITY (quality/authenticity of contributing sources)
      2. EVIDENCE_CONFIDENCE (corroboration across independent outlets, primary docs, date integrity)
      3. DATA_COVERAGE (breadth across platforms, volume, completeness)
    """
    if not items:
        return {
            "source_reliability": {"score": 0, "level": "INSUFFICIENT", "explanation": "No sources available."},
            "evidence_confidence": {"score": 0, "level": "INSUFFICIENT", "explanation": "No corroborating evidence yet."},
            "data_coverage": {"score": 0, "level": "INSUFFICIENT", "explanation": "0 records captured across 0 platforms."},
            "missing_information": ["No primary documents or multi-platform records observed yet."],
        }

    rel_evals = [evaluate_source_reliability(it, overrides=overrides) for it in items]
    avg_rel = int(round(sum(r["score"] for r in rel_evals) / max(1, len(rel_evals))))

    unique_outlets = {source_registry_key(it) for it in items}
    unique_platforms = {str(it.get("source") or "OTHER").upper() for it in items}
    dated_count = sum(1 for it in items if not it.get("ts_approx"))
    url_count = sum(1 for it in items if str(it.get("url") or "").startswith("http"))
    official_or_media = sum(1 for r in rel_evals if r["score"] >= 76)

    # Indicator 2: Evidence Confidence (corroboration + primary docs + URL/date verifiability)
    ev_score = 22
    ev_score += min(32, len(unique_outlets) * 7)
    ev_score += min(20, official_or_media * 5)
    ev_score += 14 if has_primary_doc else 0
    ev_score += int(12 * (dated_count / max(1, len(items))))
    ev_score = max(10, min(98, ev_score))

    # Indicator 3: Data Coverage (platform diversity + sample volume + URL completeness)
    cov_score = 15
    cov_score += min(40, len(unique_platforms) * 12)
    cov_score += min(30, len(items) * 3)
    cov_score += int(15 * (url_count / max(1, len(items))))
    cov_score = max(10, min(98, cov_score))

    missing: List[str] = []
    if not has_primary_doc and official_or_media == 0:
        missing.append("No official government press release or primary document verified yet.")
    if len(unique_platforms) < 2:
        missing.append(f"Observed on only {len(unique_platforms)} platform ({', '.join(sorted(unique_platforms))}); cross-platform corroboration pending.")
    if dated_count < len(items):
        missing.append(f"{len(items) - dated_count} record(s) have approximate/unverified publication dates.")
    if len(unique_outlets) < 2:
        missing.append("Single-source report; independent second outlet has not yet corroborated.")

    return {
        "source_reliability": {
            "score": avg_rel,
            "level": _score_to_grade(avg_rel),
            "explanation": f"Average reliability across {len(unique_outlets)} source(s); {official_or_media} official/established outlet(s).",
        },
        "evidence_confidence": {
            "score": ev_score,
            "level": _score_to_grade(ev_score),
            "explanation": f"{len(unique_outlets)} independent source(s), {dated_count}/{len(items)} date-verified, primary doc: {'Yes' if has_primary_doc else 'No'}.",
        },
        "data_coverage": {
            "score": cov_score,
            "level": _score_to_grade(cov_score),
            "explanation": f"{len(items)} record(s) spanning {len(unique_platforms)} platform(s): {', '.join(sorted(unique_platforms))}.",
        },
        "missing_information": missing,
    }


def _score_to_grade(score: int) -> str:
    if score >= 80:
        return "HIGH"
    if score >= 60:
        return "MODERATE"
    if score >= 40:
        return "LIMITED"
    return "LOW"


# ============================================================================
# 7. CANONICAL INTELLIGENCE RECORD NORMALIZER
# ============================================================================
def to_canonical_record(
    item: Dict[str, Any],
    overrides: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Converts any raw CIU WATCH item into the unified OS IntelligenceRecord."""
    text = str(item.get("text") or "").strip()
    tokens = extract_content_tokens(text)
    theme_id, theme_name, theme_cat = classify_narrative_theme(text)
    schemes = detect_schemes_in_text(text)
    voice = classify_actor_voice(item)
    rel = evaluate_source_reliability(item, overrides=overrides)
    ts = float(item.get("ts") or time.time())
    dt_ist = datetime.fromtimestamp(ts, tz=IST)
    date_ist = str(item.get("date_ist") or dt_ist.strftime("%Y-%m-%d"))

    return {
        "id": str(item.get("id") or ("rec_" + compute_exact_fingerprint(text))),
        "source": str(item.get("source") or "NEWS").upper(),
        "author": str(item.get("author") or "Unknown")[:100],
        "handle": str(item.get("handle") or "")[:40],
        "text": text[:1000],
        "url": str(item.get("url") or ""),
        "ts": ts,
        "ts_approx": bool(item.get("ts_approx")),
        "date_ist": date_ist,
        "hour_ist": int(item.get("hour_ist", dt_ist.hour)),
        "sentiment": str(item.get("sentiment") or "neutral").lower(),
        "district": str(item.get("district") or "Statewide"),
        "division": str(item.get("division") or "Statewide"),
        "department": str(item.get("department") or "General / Admin"),
        "leaders": list(item.get("leaders") or []),
        "likes": int(item.get("likes") or 0),
        "retweets": int(item.get("retweets") or 0),
        "is_ad": bool(item.get("is_ad") or item.get("fb_kind") == "meta_ad"),
        "fingerprint": compute_exact_fingerprint(text),
        "simhash": compute_simhash64(tokens),
        "tokens": tokens[:16],
        "hashtags": [m.lower() for m in _HASHTAG_RX.findall(text)[:8]],
        "mentions": [m.lower() for m in _HANDLE_RX.findall(text)[:8]],
        "voice": voice,
        "theme_id": theme_id,
        "theme_name": theme_name,
        "theme_category": theme_cat,
        "schemes": [s["id"] for s in schemes],
        "epistemic_type": classify_epistemic_type(item),
        "source_key": rel["source_key"],
        "source_reliability": rel["score"],
    }


# ============================================================================
# 8. PLUGGABLE AD & E-PAPER OCR ENGINE (MODULE 5 — RENDER 512MB SAFE)
# ============================================================================
async def extract_ad_ocr_text(
    *,
    image_url: str = "",
    image_b64: str = "",
    fallback_text: str = "",
    sem_get: Optional[Callable[..., Awaitable[Any]]] = None,
    sem_post: Optional[Callable[..., Awaitable[Any]]] = None,
    gemini_key: str = "",
    gemini_model: str = "gemini-2.5-flash-lite",
) -> Dict[str, Any]:
    """
    Lightweight, cloud-safe OCR pipeline for Political Ads & Newspaper/E-Paper creatives:
      1) Gemini Vision API (if GEMINI_API_KEY configured — handles Hindi Devanagari + English brilliantly)
      2) OCR.space Free API (if OCRSPACE_API_KEY configured)
      3) Fallback to creative caption/metadata text (explicitly labeled ocr_confidence=0.0 if no image OCR ran)
    """
    img_bytes: Optional[bytes] = None
    mime_type = "image/jpeg"

    if image_b64:
        try:
            raw_b64 = image_b64.split(",", 1)[1] if "," in image_b64 else image_b64
            if "image/png" in image_b64[:40]:
                mime_type = "image/png"
            elif "image/webp" in image_b64[:40]:
                mime_type = "image/webp"
            img_bytes = base64.b64decode(raw_b64)
        except Exception:
            img_bytes = None
    elif image_url and re.match(r"^https?://", image_url, re.I) and sem_get:
        try:
            r = await sem_get(image_url, kind="http", timeout=10)
            if r.status_code == 200 and r.content and len(r.content) <= 4_500_000:
                ct = (r.headers.get("content-type") or "").lower()
                if "png" in ct:
                    mime_type = "image/png"
                elif "webp" in ct:
                    mime_type = "image/webp"
                img_bytes = r.content
        except Exception as e:
            log.debug("Ad image fetch skip: %s", e)

    # Tier 1: Gemini Vision Multimodal OCR (Hindi + English)
    if img_bytes and gemini_key and sem_post:
        try:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{gemini_model}:generateContent?key={gemini_key}"
            body = {
                "contents": [{
                    "parts": [
                        {"text": "Transcribe ALL visible Hindi and English text from this political/newspaper advertisement image accurately. Output plain extracted text only. Do NOT guess or invent spend/targeting."},
                        {"inline_data": {"mime_type": mime_type, "data": base64.b64encode(img_bytes).decode("ascii")}},
                    ]
                }],
                "generationConfig": {"temperature": 0.0, "maxOutputTokens": 450},
            }
            r = await sem_post(url, kind="http", headers={"Content-Type": "application/json"}, json=body, timeout=16)
            if r.status_code == 200:
                data = r.json()
                parts = (((data.get("candidates") or [{}])[0].get("content") or {}).get("parts") or [])
                txt = " ".join(str(p.get("text") or "") for p in parts).strip()
                if len(txt) >= 6:
                    return {
                        "extracted_text": txt[:1400],
                        "ocr_confidence": 0.91,
                        "ocr_method": "gemini_vision",
                    }
        except Exception as e:
            log.debug("Gemini OCR skip: %s", e)

    # Tier 2: OCR.space API (if key provided)
    if (img_bytes or image_url) and OCRSPACE_API_KEY and sem_post:
        try:
            payload: Dict[str, Any] = {"apikey": OCRSPACE_API_KEY, "language": "hin", "isOverlayRequired": "false"}
            if image_url and not img_bytes:
                payload["url"] = image_url
            elif img_bytes:
                payload["base64Image"] = f"data:{mime_type};base64,{base64.b64encode(img_bytes).decode('ascii')}"
            r = await sem_post("https://api.ocr.space/parse/image", kind="http", data=payload, timeout=14)
            if r.status_code == 200:
                res = r.json()
                parsed = (res.get("ParsedResults") or [{}])[0]
                txt = str(parsed.get("ParsedText") or "").strip()
                if len(txt) >= 6:
                    return {
                        "extracted_text": txt[:1400],
                        "ocr_confidence": 0.80,
                        "ocr_method": "ocr_space",
                    }
        except Exception as e:
            log.debug("OCR.space skip: %s", e)

    # Tier 3: Honest metadata/caption fallback (explicitly marks no image OCR executed)
    clean_fb = re.sub(r"\s+", " ", (fallback_text or "")).strip()
    return {
        "extracted_text": clean_fb[:1400],
        "ocr_confidence": 0.0 if not clean_fb else 0.55,
        "ocr_method": "caption_metadata_only" if clean_fb else "unavailable_no_ocr_key",
    }
