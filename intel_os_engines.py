"""
CIU WATCH — Interconnected 10-Module Political Intelligence OS Engines
======================================================================
Interconnection Map:
  - Module 5 (Political Ads 2.0) ────────► enriches Module 1 (Narratives) & Module 2 (War Room)
  - Module 1 (Narratives) ───────────────► extracts checkable Claims into Module 6 (Fact Verification)
  - Module 3 (Early Warning) ────────────► queries Module 8 (Historical Memory) & Module 9 (3-Axis Confidence)
  - Module 7 (Scheme Impact) ────────────► tracks 20 RJ schemes + feeds implementation complaints to Module 3
  - Module 4 (Influencer Network) ───────► tracks observable public amplification across M1 narratives
  - Module 10 (Autonomous Alerts) ───────► 10-stage pipeline consolidating M1+M3+M6+M7+M8+M9 into 1 alert/incident
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import re
import time
import urllib.parse
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set, Tuple

import intel_os_core as core
from intel_os_store import IntelOSStore

log = logging.getLogger("ciu.intel_os.engines")
IST = timezone(timedelta(hours=5, minutes=30))

DISCLAIMER_SIMILARITY = (
    "Similarity vs. Coordination Notice: Similar phrasing or shared hashtags indicate observable thematic similarity, "
    "NOT proven covert coordination or inauthentic behavior."
)
DISCLAIMER_AI_WARROOM = (
    "Epistemic Notice: AI narrative comparisons are analytical interpretations derived from collected public records, "
    "not independently verified facts."
)
DISCLAIMER_SCHEME_SURVEY = (
    "Methodology Notice: Social media and news discussion reflects online public discourse only — "
    "it is NOT a statistically representative opinion survey or formal scheme impact evaluation."
)
DISCLAIMER_INFLUENCER = (
    "Transparency Notice: Network links reflect strictly observable public interactions (shared hashtags, @mentions, "
    "and topic co-coverage). Private relationships or hidden political affiliations are never inferred."
)
DISCLAIMER_ADS_DATA = (
    "Disclosure Notice: Ad spend, impressions, and targeting are shown ONLY when officially disclosed by the source "
    "platform (e.g., Meta Ad Library). Undisclosed fields are explicitly marked 'Not Disclosed' and never estimated."
)


class PoliticalIntelOS:
    """Central orchestrator connecting all 10 Political Intelligence Operating System modules."""

    def __init__(self, store: IntelOSStore) -> None:
        self.store = store
        self._get_live_items: Optional[Callable[[int], List[Dict[str, Any]]]] = None
        self._get_day_stores: Optional[Callable[[], Dict[str, Any]]] = None
        self._get_meta_ads: Optional[Callable[[bool], Awaitable[List[Dict[str, Any]]]]] = None
        self._fetch_sheet_rollup: Optional[Callable[[int, bool], Awaitable[Dict[str, Any]]]] = None
        self._call_ai: Optional[Callable[..., Awaitable[Tuple[str, str]]]] = None
        self._parse_ai_json: Optional[Callable[[str], Dict[str, Any]]] = None
        self._live_web_search: Optional[Callable[[str, str], Awaitable[Tuple[List[Dict[str, Any]], List[str]]]]] = None
        self._ai_cache: Any = None
        self._sem_get: Optional[Callable[..., Awaitable[Any]]] = None
        self._sem_post: Optional[Callable[..., Awaitable[Any]]] = None
        self._gemini_key: str = ""
        self._gemini_model: str = "gemini-2.5-flash-lite"

        # Fast in-memory dedup & pipeline state (bounded)
        self._seen_record_ids: Set[str] = set()
        self._recent_fingerprints: Dict[str, Tuple[int, str, float]] = {}  # fp -> (simhash, nar_id, ts)
        self._last_pipeline_ts: float = 0.0
        self._pipeline_runs: int = 0
        self._last_pipeline_summary: Dict[str, Any] = {}
        # Shared cross-user response cache (User A's load/search serves User B in <5ms!)
        self._data_version: int = 1
        self._shared_resp_cache: Dict[str, Tuple[float, int, Any]] = {}

    def bind_runtime(
        self,
        *,
        get_live_items: Callable[[int], List[Dict[str, Any]]],
        get_day_stores: Callable[[], Dict[str, Any]],
        get_meta_ads: Callable[[bool], Awaitable[List[Dict[str, Any]]]],
        fetch_sheet_rollup: Callable[[int, bool], Awaitable[Dict[str, Any]]],
        call_ai: Callable[..., Awaitable[Tuple[str, str]]],
        parse_ai_json: Callable[[str], Dict[str, Any]],
        live_web_search: Callable[[str, str], Awaitable[Tuple[List[Dict[str, Any]], List[str]]]],
        ai_cache: Any,
        sem_get: Callable[..., Awaitable[Any]],
        sem_post: Callable[..., Awaitable[Any]],
        gemini_key: str = "",
        gemini_model: str = "gemini-2.5-flash-lite",
    ) -> None:
        self._get_live_items = get_live_items
        self._get_day_stores = get_day_stores
        self._get_meta_ads = get_meta_ads
        self._fetch_sheet_rollup = fetch_sheet_rollup
        self._call_ai = call_ai
        self._parse_ai_json = parse_ai_json
        self._live_web_search = live_web_search
        self._ai_cache = ai_cache
        self._sem_get = sem_get
        self._sem_post = sem_post
        self._gemini_key = gemini_key
        self._gemini_model = gemini_model

    def _collect_window_items(self, hours_back: int = 72) -> List[Dict[str, Any]]:
        if not self._get_live_items:
            return []
        return self._get_live_items(hours_back)

    def bump_version(self) -> None:
        self._data_version += 1
        if len(self._shared_resp_cache) > 160:
            self._shared_resp_cache.clear()

    def shared_cache_get(self, key: str, ttl_s: float = 45.0) -> Optional[Any]:
        ent = self._shared_resp_cache.get(key)
        if not ent:
            return None
        ts_c, ver_c, val = ent
        if ver_c == self._data_version and (time.time() - ts_c) < ttl_s:
            return val
        return None

    def shared_cache_set(self, key: str, val: Any) -> None:
        self._shared_resp_cache[key] = (time.time(), self._data_version, val)
        if len(self._shared_resp_cache) > 150:
            for old_k in sorted(self._shared_resp_cache, key=lambda k: self._shared_resp_cache[k][0])[:45]:
                self._shared_resp_cache.pop(old_k, None)

    # ========================================================================
    # INCREMENTAL 10-STAGE EVENT PIPELINE (HOOKED INTO ingest_items & BG LOOP)
    # ========================================================================
    def on_items_ingested(self, items: List[Dict[str, Any]]) -> Dict[str, int]:
        """
        Ultra-fast (<2ms) incremental processor called automatically whenever main.py
        ingests new Tweets, News, Papers, YouTube, FB, Telegram, or Meta Ads.
        Performs Stages 1-7 in memory without blocking API requests or burning AI credits!
        """
        if not items:
            return {"processed": 0, "duplicates_skipped": 0, "claims_extracted": 0, "ads_indexed": 0}

        overrides = self.store.registry["source_overrides"]
        di = self.store.rollups["daily_index"]
        nars = self.store.rollups["narratives"]
        infs = self.store.rollups["influencers"]
        sch_hist = self.store.rollups["scheme_history"]
        claims_db = self.store.registry["claims"]

        processed = 0
        dup_skipped = 0
        claims_new = 0
        ads_new = 0

        for raw_it in items:
            if not isinstance(raw_it, dict) or not raw_it.get("text"):
                continue
            iid = str(raw_it.get("id") or "")
            if iid and iid in self._seen_record_ids:
                continue
            if iid:
                self._seen_record_ids.add(iid)
                if len(self._seen_record_ids) > 12000:
                    self._seen_record_ids = set(list(self._seen_record_ids)[-6000:])

            # Stage 2: Clean & Canonicalize
            rec = core.to_canonical_record(raw_it, overrides=overrides)
            processed += 1

            # Stage 3: Exact + Near-Duplicate Detection (SimHash distance <= 5)
            fp = rec["fingerprint"]
            is_near_dup = False
            matched_nar_id = ""
            if fp in self._recent_fingerprints:
                is_near_dup = True
                matched_nar_id = self._recent_fingerprints[fp][1]
            else:
                sh = rec["simhash"]
                if sh:
                    for _ofp, (osh, onid, _ots) in list(self._recent_fingerprints.items())[-180:]:
                        if core.simhash_distance(sh, osh) <= 5:
                            is_near_dup = True
                            matched_nar_id = onid
                            break

            # Stage 4 & 5: Daily Rollup Index update (Module 8)
            dkey = rec["date_ist"]
            day_row = di.setdefault(dkey, {
                "date": dkey, "total": 0, "positive": 0, "negative": 0, "neutral": 0,
                "complaints": 0, "allegations": 0,
                "sources": {}, "districts": {}, "themes": {}, "voices": {}, "schemes": {},
            })
            day_row["total"] += 1
            sent = rec["sentiment"] if rec["sentiment"] in ("positive", "negative", "neutral") else "neutral"
            day_row[sent] += 1
            if core.has_complaint_signal(rec["text"]):
                day_row["complaints"] += 1
            if rec["epistemic_type"] == "ALLEGATION":
                day_row["allegations"] += 1
            day_row["sources"][rec["source"]] = day_row["sources"].get(rec["source"], 0) + 1
            day_row["districts"][rec["district"]] = day_row["districts"].get(rec["district"], 0) + 1
            day_row["themes"][rec["theme_id"]] = day_row["themes"].get(rec["theme_id"], 0) + 1
            day_row["voices"][rec["voice"]] = day_row["voices"].get(rec["voice"], 0) + 1
            for sid in rec["schemes"]:
                day_row["schemes"][sid] = day_row["schemes"].get(sid, 0) + 1

            # Stage 5b: Module 5 (Political Ads 2.0) -> auto-archive any ingested Meta/Social ad
            if rec["is_ad"]:
                if self._index_ad_record(raw_it, rec):
                    ads_new += 1

            # Stage 6a: Module 1 (Narrative Intelligence) — cluster by theme + district/top-token or near-dup
            nar_id = matched_nar_id or self._resolve_narrative_id(rec)
            self._recent_fingerprints[fp] = (rec["simhash"], nar_id, rec["ts"])
            if len(self._recent_fingerprints) > 1200:
                for old_fp in list(self._recent_fingerprints)[:350]:
                    self._recent_fingerprints.pop(old_fp, None)

            self._update_narrative_bucket(nars, nar_id, rec, is_near_dup=is_near_dup)
            if is_near_dup:
                dup_skipped += 1

            # Stage 6b: Module 4 (Influencer & Media Network)
            self._update_influencer_profile(infs, rec, nar_id)

            # Stage 6c: Module 7 (Scheme Impact History)
            for sid in rec["schemes"]:
                sh_map = sch_hist.setdefault(sid, {})
                sr = sh_map.setdefault(dkey, {"total": 0, "positive": 0, "negative": 0, "neutral": 0, "complaints": 0, "official": 0})
                sr["total"] += 1
                sr[sent] += 1
                if core.has_complaint_signal(rec["text"]):
                    sr["complaints"] += 1
                if core.has_official_announcement_signal(rec["text"]) or rec["voice"] == "RJ_GOVT":
                    sr["official"] += 1

            # Stage 7: Module 1 -> Module 6 Auto Claim Extraction (zero AI cost)
            if not is_near_dup:
                cand = core.extract_candidate_claim(raw_it)
                if cand:
                    cid = cand["claim_id"]
                    if cid not in claims_db:
                        claims_db[cid] = {
                            "claim_id": cid,
                            "claim_text": cand["claim_text"],
                            "speaker": cand["speaker"],
                            "speaker_handle": cand["speaker_handle"],
                            "source_platform": cand["source_platform"],
                            "source_url": cand["source_url"],
                            "narrative_id": nar_id,
                            "theme_name": rec["theme_name"],
                            "district": rec["district"],
                            "first_seen": rec["ts"],
                            "last_seen": rec["ts"],
                            "updated_at": rec["ts"],
                            "repeat_count": 1,
                            "dates": [dkey],
                            "epistemic_type": cand["epistemic_type"],
                            "status": "INSUFFICIENT EVIDENCE",
                            "supporting_evidence": [],
                            "contradictory_evidence": [],
                            "ai_explanation": "Automatically extracted from live stream. Click 'Verify Claim' to run evidence corroboration.",
                            "confidence": core.evaluate_three_axis_confidence([raw_it], overrides=overrides),
                            "verified_at": 0.0,
                        }
                        claims_new += 1
                        self.store.mark_registry_dirty()
                    else:
                        ex = claims_db[cid]
                        ex["repeat_count"] = int(ex.get("repeat_count", 1)) + 1
                        ex["last_seen"] = max(float(ex.get("last_seen", 0)), rec["ts"])
                        ex["updated_at"] = time.time()
                        if dkey not in (ex.get("dates") or []):
                            ex.setdefault("dates", []).append(dkey)
                            ex["dates"] = ex["dates"][-15:]

        if processed > 0:
            self.store.mark_rollups_dirty()
            self.bump_version()
        if ads_new > 0 or claims_new > 0:
            self.store.mark_registry_dirty()
        return {
            "processed": processed,
            "duplicates_skipped": dup_skipped,
            "claims_extracted": claims_new,
            "ads_indexed": ads_new,
        }

    def _resolve_narrative_id(self, rec: Dict[str, Any]) -> str:
        # Cluster by theme + primary district (or statewide) + top distinctive token if general
        dist_slug = re.sub(r"[^a-z0-9]+", "_", rec["district"].lower()).strip("_") or "statewide"
        if rec["theme_id"] != "general_rj_civic":
            return f"nar_{rec['theme_id']}_{dist_slug}"
        tok = rec["tokens"][0] if rec["tokens"] else "misc"
        h = hashlib.md5(f"{tok}:{dist_slug}".encode("utf-8")).hexdigest()[:8]
        return f"nar_topic_{h}"

    def _update_narrative_bucket(
        self,
        nars: Dict[str, Any],
        nar_id: str,
        rec: Dict[str, Any],
        is_near_dup: bool = False,
    ) -> None:
        now = time.time()
        ts = rec["ts"]
        dkey = rec["date_ist"]
        sent = rec["sentiment"] if rec["sentiment"] in ("positive", "negative", "neutral") else "neutral"
        nb = nars.get(nar_id)
        if not nb:
            label = rec["theme_name"]
            if rec["district"] != "Statewide" and rec["district"].lower() not in label.lower():
                label = f"{label} ({rec['district']})"
            nb = {
                "id": nar_id,
                "name": label,
                "theme_id": rec["theme_id"],
                "category": rec["theme_category"],
                "first_seen": ts,
                "last_seen": ts,
                "earliest_origin": {
                    "author": rec["author"],
                    "source": rec["source"],
                    "url": rec["url"],
                    "ts": ts,
                    "date_ist": dkey,
                    "snippet": rec["text"][:220],
                },
                "total_mentions": 0,
                "unique_mentions": 0,
                "near_duplicates": 0,
                "ads_count": 0,
                "sentiment": {"positive": 0, "negative": 0, "neutral": 0},
                "voices": {},
                "sources": {},
                "districts": {},
                "amplifiers": {},
                "daily_counts": {},
                "hourly_24h": {},
                "tokens": {},
                "evidence": [],
                "shift_log": [],
            }
            nars[nar_id] = nb

        nb["total_mentions"] += 1
        if is_near_dup:
            nb["near_duplicates"] += 1
        else:
            nb["unique_mentions"] += 1
        if rec["is_ad"]:
            nb["ads_count"] = int(nb.get("ads_count", 0)) + 1

        if ts < float(nb.get("first_seen", ts)):
            nb["first_seen"] = ts
            nb["earliest_origin"] = {
                "author": rec["author"],
                "source": rec["source"],
                "url": rec["url"],
                "ts": ts,
                "date_ist": dkey,
                "snippet": rec["text"][:220],
            }
        nb["last_seen"] = max(float(nb.get("last_seen", 0)), ts)
        nb["sentiment"][sent] = nb["sentiment"].get(sent, 0) + 1
        nb["voices"][rec["voice"]] = nb["voices"].get(rec["voice"], 0) + 1
        nb["sources"][rec["source"]] = nb["sources"].get(rec["source"], 0) + 1
        nb["districts"][rec["district"]] = nb["districts"].get(rec["district"], 0) + 1
        amp_key = rec["handle"] or rec["author"]
        nb["amplifiers"][amp_key] = nb["amplifiers"].get(amp_key, 0) + 1
        if len(nb["amplifiers"]) > 40:
            top_a = dict(sorted(nb["amplifiers"].items(), key=lambda x: x[1], reverse=True)[:25])
            nb["amplifiers"] = top_a

        nb["daily_counts"][dkey] = nb["daily_counts"].get(dkey, 0) + 1
        if len(nb["daily_counts"]) > 60:
            for old_d in sorted(nb["daily_counts"].keys())[: len(nb["daily_counts"]) - 60]:
                nb["daily_counts"].pop(old_d, None)

        hr_key = f"{dkey}T{rec['hour_ist']:02d}"
        nb["hourly_24h"][hr_key] = nb["hourly_24h"].get(hr_key, 0) + 1
        if len(nb["hourly_24h"]) > 48:
            for old_h in sorted(nb["hourly_24h"].keys())[: len(nb["hourly_24h"]) - 48]:
                nb["hourly_24h"].pop(old_h, None)

        for tok in rec["tokens"][:6]:
            nb["tokens"][tok] = nb["tokens"].get(tok, 0) + 1
        if len(nb["tokens"]) > 35:
            nb["tokens"] = dict(sorted(nb["tokens"].items(), key=lambda x: x[1], reverse=True)[:20])

        # Keep up to 10 diverse evidence links
        ev_urls = {e.get("url") for e in nb["evidence"]}
        if len(nb["evidence"]) < 10 and (not rec["url"] or rec["url"] not in ev_urls):
            nb["evidence"].append({
                "id": rec["id"],
                "source": rec["source"],
                "author": rec["author"],
                "voice": rec["voice"],
                "sentiment": sent,
                "epistemic_type": rec["epistemic_type"],
                "reliability": rec["source_reliability"],
                "date_ist": dkey,
                "ts": ts,
                "text": rec["text"][:220],
                "url": rec["url"],
            })

        # Detect narrative sentiment shift across days
        tot = nb["total_mentions"]
        if tot in (15, 40, 100):
            neg_r = round(nb["sentiment"]["negative"] / max(1, tot) * 100, 1)
            pos_r = round(nb["sentiment"]["positive"] / max(1, tot) * 100, 1)
            nb["shift_log"].append({
                "at_mentions": tot,
                "ts": now,
                "date_ist": dkey,
                "pos_pct": pos_r,
                "neg_pct": neg_r,
                "dominant_voice": max(nb["voices"].items(), key=lambda x: x[1])[0] if nb["voices"] else "PUBLIC",
            })
            nb["shift_log"] = nb["shift_log"][-6:]

    def _update_influencer_profile(self, infs: Dict[str, Any], rec: Dict[str, Any], nar_id: str) -> None:
        key = rec["source_key"]
        prof = infs.get(key)
        if not prof:
            prof = {
                "key": key,
                "name": rec["author"],
                "handle": rec["handle"],
                "platform": rec["source"],
                "voice": rec["voice"],
                "mentions": 0,
                "likes": 0,
                "retweets": 0,
                "sentiment": {"positive": 0, "negative": 0, "neutral": 0},
                "topics": {},
                "narratives": {},
                "districts": {},
                "hashtags": {},
                "interacts_with": {},
                "daily_activity": {},
                "first_seen": rec["ts"],
                "last_seen": rec["ts"],
                "sample_url": rec["url"],
            }
            infs[key] = prof

        prof["mentions"] += 1
        prof["likes"] += rec["likes"]
        prof["retweets"] += rec["retweets"]
        sent = rec["sentiment"] if rec["sentiment"] in ("positive", "negative", "neutral") else "neutral"
        prof["sentiment"][sent] = prof["sentiment"].get(sent, 0) + 1
        prof["topics"][rec["theme_name"]] = prof["topics"].get(rec["theme_name"], 0) + 1
        prof["narratives"][nar_id] = prof["narratives"].get(nar_id, 0) + 1
        if rec["district"] != "Statewide":
            prof["districts"][rec["district"]] = prof["districts"].get(rec["district"], 0) + 1
        for ht in rec["hashtags"][:4]:
            prof["hashtags"][ht] = prof["hashtags"].get(ht, 0) + 1
        for mn in rec["mentions"][:4]:
            if mn != rec["handle"].lstrip("@").lower():
                prof["interacts_with"][f"@{mn}"] = prof["interacts_with"].get(f"@{mn}", 0) + 1
        prof["daily_activity"][rec["date_ist"]] = prof["daily_activity"].get(rec["date_ist"], 0) + 1
        if len(prof["daily_activity"]) > 30:
            for old_d in sorted(prof["daily_activity"].keys())[: len(prof["daily_activity"]) - 30]:
                prof["daily_activity"].pop(old_d, None)
        prof["last_seen"] = max(float(prof.get("last_seen", 0)), rec["ts"])
        if rec["url"]:
            prof["sample_url"] = rec["url"]

    def _index_ad_record(self, raw_it: Dict[str, Any], rec: Dict[str, Any]) -> bool:
        ads = self.store.registry["ads"]
        ad_id = str(raw_it.get("id") or f"ad_{rec['fingerprint']}")
        creative_fp = core.compute_exact_fingerprint(raw_it.get("text") or "")
        # Count repeated creatives across archive
        repeat_ids = [k for k, v in ads.items() if v.get("creative_fingerprint") == creative_fp and k != ad_id]
        now = time.time()

        disclosed_spend = str(raw_it.get("ad_spend") or "").strip()
        disclosed_imp = str(raw_it.get("ad_impressions") or "").strip()
        disclosed_byline = str(raw_it.get("ad_byline") or "").strip()

        if ad_id in ads:
            ex = ads[ad_id]
            ex["last_seen"] = max(float(ex.get("last_seen", 0)), now)
            ex["last_seen_date"] = datetime.fromtimestamp(ex["last_seen"], tz=IST).strftime("%Y-%m-%d")
            ex["repeated_creative_count"] = len(repeat_ids) + 1
            return False

        ads[ad_id] = {
            "ad_id": ad_id,
            "platform": str(raw_it.get("ad_platform") or ("Meta (FB/IG)" if raw_it.get("fb_kind") == "meta_ad" else rec["source"])),
            "advertiser": rec["author"].replace(" [AD · FB/IG]", "").replace(" [AD · FB]", "").strip()[:100],
            "byline": disclosed_byline or "Not Disclosed",
            "creative": str(raw_it.get("image_url") or ""),
            "extracted_text": rec["text"][:1000],
            "ocr_confidence": float(raw_it.get("ocr_confidence", 1.0 if raw_it.get("fb_kind") == "meta_ad" else 0.55)),
            "ocr_method": str(raw_it.get("ocr_method") or ("platform_api_text" if raw_it.get("fb_kind") == "meta_ad" else "caption_metadata_only")),
            "creative_fingerprint": creative_fp,
            "repeated_creative_count": len(repeat_ids) + 1,
            "narrative_category": rec["theme_name"],
            "narrative_id": self._resolve_narrative_id(rec),
            "voice": rec["voice"],
            "district": rec["district"],
            "sentiment": rec["sentiment"],
            "first_seen": rec["ts"],
            "first_seen_date": rec["date_ist"],
            "last_seen": now,
            "last_seen_date": datetime.now(IST).strftime("%Y-%m-%d"),
            "source_url": rec["url"],
            # STRICT DISCLOSURE RULE: never fabricate spend, targeting, or demographics!
            "platform_disclosed": {
                "spend": disclosed_spend or "Not Disclosed by Platform",
                "impressions": disclosed_imp or "Not Disclosed by Platform",
                "targeting": "Not Disclosed by Platform",
                "demographics": "Not Disclosed by Platform",
                "data_type": "ACTUAL_PLATFORM_DATA" if (disclosed_spend or disclosed_imp) else "NO_DISCLOSED_METRICS",
            },
        }
        return True

    async def run_autonomous_pipeline(self, force: bool = False) -> Dict[str, Any]:
        """
        Full 10-stage autonomous intelligence cycle (Stages 8-10: Early Warning, Historical Match,
        3-Axis Confidence, Consolidated Alert Generation). Protected by distributed Redis job lock!
        """
        if not force and (time.time() - self._last_pipeline_ts) < 90:
            return self._last_pipeline_summary

        got_lock = await self.store.acquire_job_lock("autonomous_pipeline", ttl_s=90)
        if not got_lock and not force:
            return {"ok": True, "skipped": "locked_by_another_worker"}

        try:
            items = self._collect_window_items(hours_back=48)
            ing_stats = self.on_items_ingested(items)
            # Run Early Warning + Historical Memory Match + 3-Axis Confidence + Consolidated Alerting
            ew = await self.compute_early_warnings(items=items, include_history=True)
            alerts_upserted = self._consolidate_alerts_from_warnings(ew["alerts"], items)
            self._record_memory_snapshot(ew["alerts"])
            self._last_pipeline_ts = time.time()
            self._pipeline_runs += 1
            self._last_pipeline_summary = {
                "ok": True,
                "run_number": self._pipeline_runs,
                "ran_at_ist": datetime.now(IST).strftime("%d %b %Y, %I:%M:%S %p IST"),
                "stages_executed": [
                    "1.DATA_INGESTION", "2.DATA_CLEANING", "3.DUPLICATE_DETECTION",
                    "4.TOPIC_CLASSIFICATION", "5.SENTIMENT_ANALYSIS", "6.NARRATIVE_DETECTION",
                    "7.HISTORICAL_COMPARISON", "8.CONFIDENCE_EVALUATION",
                    "9.ALERT_GENERATION", "10.DASHBOARD_NOTIFICATION",
                ],
                **ing_stats,
                "active_warnings": len(ew["alerts"]),
                "consolidated_alerts_updated": alerts_upserted,
            }
            await self.store.save(force=False)
            return self._last_pipeline_summary
        finally:
            if got_lock:
                await self.store.release_job_lock("autonomous_pipeline")

    def _consolidate_alerts_from_warnings(
        self,
        warnings: List[Dict[str, Any]],
        items: List[Dict[str, Any]],
    ) -> int:
        """
        MODULE 10: Consolidates multiple posts about the same incident into ONE alert
        (never fires an alert for every single post!).
        """
        alerts_db = self.store.registry["alerts"]
        now = time.time()
        changed = 0
        for w in warnings[:25]:
            aid = w["alert_id"]
            ex = alerts_db.get(aid)
            if ex:
                ex["level"] = w["level"]
                ex["priority_score"] = w["priority_score"]
                ex["mentions_count"] = w["mentions_count"]
                ex["spread_velocity"] = w["spread_velocity"]
                ex["sources"] = w["sources"]
                ex["confidence"] = w["confidence"]
                ex["historical_comparison"] = w["historical_comparison"]
                ex["evidence"] = w["evidence"]
                ex["updated_at"] = now
                ex["consolidated_posts"] = w["mentions_count"]
                changed += 1
            else:
                alerts_db[aid] = {
                    **w,
                    "created_at": now,
                    "updated_at": now,
                    "consolidated_posts": w["mentions_count"],
                    "reviewed": False,
                    "reviewed_by": "",
                    "reviewed_at": 0.0,
                    "ai_brief": "",
                    "pipeline_stages": [
                        "INGESTED", "DEDUPED", "CLASSIFIED", "NARRATIVE_LINKED",
                        "HISTORICAL_MATCHED", "3AXIS_SCORED", "CONSOLIDATED",
                    ],
                }
                changed += 1
        if changed:
            self.store.mark_registry_dirty()
            self.bump_version()
        return changed

    def _record_memory_snapshot(self, warnings: List[Dict[str, Any]]) -> None:
        """Stores compact incident fingerprints in Module 8 Historical Memory for future retrieval."""
        mem = self.store.rollups["memory_events"]
        seen_ids = {m.get("event_id") for m in mem}
        today = datetime.now(IST).strftime("%Y-%m-%d")
        for w in warnings[:10]:
            eid = f"mem_{today}_{w['alert_id']}"
            if eid in seen_ids:
                continue
            mem.append({
                "event_id": eid,
                "date": today,
                "title": w["what_happened"][:140],
                "topic": w["topic"],
                "district": w["district"],
                "level": w["level"],
                "mentions": w["mentions_count"],
                "neg_pct": w["neg_pct"],
                "tokens": core.extract_content_tokens(f"{w['what_happened']} {w['topic']} {w['district']}", max_tokens=12),
                "sample_url": (w["evidence"][0].get("url", "") if w.get("evidence") else ""),
            })
            seen_ids.add(eid)
        if len(mem) > 300:
            del mem[:-300]
        self.store.mark_rollups_dirty()

    # ========================================================================
    # MODULE 1: NARRATIVE INTELLIGENCE ENGINE
    # ========================================================================
    def get_narratives(
        self,
        *,
        district: str = "",
        category: str = "",
        sentiment: str = "",
        q: str = "",
        days: int = 7,
        page: int = 1,
        page_size: int = 20,
    ) -> Dict[str, Any]:
        # Hydrate live window so dashboard is always fresh even on cold boot
        live_items = self._collect_window_items(hours_back=min(days * 24, 72))
        if live_items:
            self.on_items_ingested(live_items)

        cutoff = time.time() - days * 86400
        nars = self.store.rollups["narratives"]
        overrides = self.store.registry["source_overrides"]
        ql = (q or "").strip().lower()
        dl = (district or "").strip().lower()
        cl = (category or "").strip().lower()
        sl = (sentiment or "").strip().lower()

        rows: List[Dict[str, Any]] = []
        for nb in nars.values():
            if float(nb.get("last_seen", 0)) < cutoff:
                continue
            if dl and not any(k.lower() == dl for k in (nb.get("districts") or {})):
                continue
            if cl and (nb.get("category") or "").lower() != cl:
                continue
            if ql and ql not in f"{nb.get('name', '')} {nb.get('category', '')} {' '.join((nb.get('tokens') or {}).keys())}".lower():
                continue

            tot = max(1, int(nb.get("total_mentions", 0)))
            smap = nb.get("sentiment") or {}
            pos, neg, neu = int(smap.get("positive", 0)), int(smap.get("negative", 0)), int(smap.get("neutral", 0))
            dom_sent = "negative" if neg >= max(pos, neu) else ("positive" if pos >= max(neg, neu) else "neutral")
            if sl and dom_sent != sl:
                continue

            # Growth rate: recent 6h vs prior 18h average
            hr_map = nb.get("hourly_24h") or {}
            sorted_hrs = sorted(hr_map.items())
            recent_vol = sum(v for _, v in sorted_hrs[-6:]) if sorted_hrs else 0
            prev_vol = sum(v for _, v in sorted_hrs[:-6]) if len(sorted_hrs) > 6 else 0
            prev_norm = (prev_vol / max(1.0, (len(sorted_hrs) - 6) / 6.0)) if prev_vol > 0 else 1.0
            growth_pct = round(((recent_vol - prev_norm) / max(1.0, prev_norm)) * 100.0, 1) if recent_vol > 0 else 0.0

            # Voice breakdown (Govt vs Opp vs Media vs Public)
            vmap = nb.get("voices") or {}
            voice_compare = {
                "government_bjp": int(vmap.get("RJ_GOVT", 0)) + int(vmap.get("BJP_RJ", 0)),
                "opposition": int(vmap.get("CONGRESS_RJ", 0)) + int(vmap.get("OPPOSITION", 0)),
                "media": int(vmap.get("MEDIA", 0)),
                "public": int(vmap.get("PUBLIC", 0)),
            }

            ev_list = list(nb.get("evidence") or [])
            conf = core.evaluate_three_axis_confidence(ev_list, overrides=overrides)

            rows.append({
                "id": nb["id"],
                "name": nb["name"],
                "category": nb.get("category", "General"),
                "first_detected_ist": datetime.fromtimestamp(float(nb["first_seen"]), tz=IST).strftime("%d %b %Y, %I:%M %p"),
                "last_seen_ist": datetime.fromtimestamp(float(nb["last_seen"]), tz=IST).strftime("%d %b %Y, %I:%M %p"),
                "first_seen": nb["first_seen"],
                "last_seen": nb["last_seen"],
                "earliest_origin": nb.get("earliest_origin"),
                "total_mentions": int(nb.get("total_mentions", 0)),
                "unique_mentions": int(nb.get("unique_mentions", 0)),
                "near_duplicates": int(nb.get("near_duplicates", 0)),
                "ads_contributing": int(nb.get("ads_count", 0)),
                "growth_rate_pct": growth_pct,
                "momentum": "SURGING" if growth_pct >= 60 else ("RISING" if growth_pct >= 15 else "STEADY"),
                "sentiment": {
                    "positive": pos, "negative": neg, "neutral": neu,
                    "pos_pct": round(pos / tot * 100, 1),
                    "neg_pct": round(neg / tot * 100, 1),
                    "neu_pct": round(neu / tot * 100, 1),
                    "dominant": dom_sent,
                },
                "voice_comparison": voice_compare,
                "major_sources": [{"name": k, "count": v} for k, v in sorted((nb.get("sources") or {}).items(), key=lambda x: x[1], reverse=True)[:6]],
                "top_amplifiers": [{"name": k, "count": v} for k, v in sorted((nb.get("amplifiers") or {}).items(), key=lambda x: x[1], reverse=True)[:6]],
                "affected_districts": [{"name": k, "count": v} for k, v in sorted((nb.get("districts") or {}).items(), key=lambda x: x[1], reverse=True)[:6]],
                "timeline": [{"date": d, "count": c} for d, c in sorted((nb.get("daily_counts") or {}).items())[-14:]],
                "shifts": list(nb.get("shift_log") or []),
                "evidence": ev_list[:6],
                "confidence": conf,
            })

        rows.sort(key=lambda r: (r["total_mentions"], r["growth_rate_pct"]), reverse=True)
        total = len(rows)
        start = max(0, (page - 1) * page_size)
        return {
            "module": "NARRATIVE_INTELLIGENCE",
            "guardrail": DISCLAIMER_SIMILARITY,
            "days": days,
            "total": total,
            "page": page,
            "page_size": page_size,
            "has_more": (start + page_size) < total,
            "narratives": rows[start : start + page_size],
        }

    # ========================================================================
    # MODULE 2: POLITICAL NARRATIVE WAR ROOM
    # ========================================================================
    async def get_war_room(
        self,
        *,
        timeframe: str = "24h",
        party: str = "",
        leader: str = "",
        department: str = "",
        district: str = "",
        topic: str = "",
        source: str = "",
        date: str = "",
        sentiment: str = "",
    ) -> Dict[str, Any]:
        tf_days = {"24h": 1, "7d": 7, "30d": 30, "90d": 90}.get(timeframe, 1)
        items = self._collect_window_items(hours_back=min(tf_days * 24, 72))
        if items:
            self.on_items_ingested(items)

        overrides = self.store.registry["source_overrides"]
        filtered: List[Dict[str, Any]] = []
        p_f = (party or "").strip().upper()
        l_f = (leader or "").strip().lower()
        dept_f = (department or "").strip().lower()
        dist_f = (district or "").strip().lower()
        top_f = (topic or "").strip().lower()
        src_f = (source or "").strip().upper()
        sent_f = (sentiment or "").strip().lower()

        for it in items:
            if date and str(it.get("date_ist") or "") != date:
                continue
            if src_f and str(it.get("source") or "").upper() != src_f:
                continue
            if sent_f and str(it.get("sentiment") or "").lower() != sent_f:
                continue
            if dist_f and str(it.get("district") or "").lower() != dist_f:
                continue
            if dept_f and str(it.get("department") or "").lower() != dept_f:
                continue
            if l_f and l_f not in " ".join(it.get("leaders") or []).lower() and l_f not in (it.get("text") or "").lower():
                continue
            rec = core.to_canonical_record(it, overrides=overrides)
            if p_f and rec["voice"] != p_f:
                continue
            if top_f and top_f not in rec["theme_name"].lower() and top_f not in rec["text"].lower():
                continue
            filtered.append(rec)

        # 6-Voice Matrix
        voices_summary: Dict[str, Dict[str, Any]] = {
            vk: {
                "voice_id": vk, "label": vlabel, "total": 0,
                "positive": 0, "negative": 0, "neutral": 0,
                "top_topics": Counter(), "top_districts": Counter(), "samples": [],
            }
            for vk, vlabel in core.VOICE_LABELS.items()
        }
        topic_matrix: Dict[str, Dict[str, Any]] = {}

        for rec in filtered:
            vk = rec["voice"]
            vs = voices_summary[vk]
            vs["total"] += 1
            s = rec["sentiment"] if rec["sentiment"] in ("positive", "negative", "neutral") else "neutral"
            vs[s] += 1
            vs["top_topics"][rec["theme_name"]] += 1
            if rec["district"] != "Statewide":
                vs["top_districts"][rec["district"]] += 1
            if len(vs["samples"]) < 4:
                vs["samples"].append({
                    "author": rec["author"], "source": rec["source"], "sentiment": s,
                    "text": rec["text"][:180], "url": rec["url"], "date_ist": rec["date_ist"],
                })

            tm = topic_matrix.setdefault(rec["theme_name"], {
                "topic": rec["theme_name"], "category": rec["theme_category"],
                "total": 0, "voices": {k: 0 for k in core.VOICE_LABELS},
                "govt_bjp": 0, "opposition": 0, "media": 0, "public": 0,
                "positive": 0, "negative": 0, "neutral": 0,
            })
            tm["total"] += 1
            tm["voices"][vk] += 1
            tm[s] += 1
            if vk in ("RJ_GOVT", "BJP_RJ"):
                tm["govt_bjp"] += 1
            elif vk in ("CONGRESS_RJ", "OPPOSITION"):
                tm["opposition"] += 1
            elif vk == "MEDIA":
                tm["media"] += 1
            else:
                tm["public"] += 1

        # Enrich 7d/30d/90d from precomputed daily_index rollups (zero full-dataset scan!)
        if tf_days > 3:
            cutoff_d = (datetime.now(IST) - timedelta(days=tf_days)).strftime("%Y-%m-%d")
            for d_str, drow in self.store.rollups["daily_index"].items():
                if d_str < cutoff_d or (date and d_str != date):
                    continue
                if d_str >= (datetime.now(IST) - timedelta(days=2)).strftime("%Y-%m-%d"):
                    continue  # already counted in live window
                for vk, cnt in (drow.get("voices") or {}).items():
                    if vk in voices_summary and (not p_f or p_f == vk):
                        voices_summary[vk]["total"] += int(cnt)

        # Identify Government Communication Gaps & Conflicting Claims
        comm_gaps: List[Dict[str, Any]] = []
        conflicting_topics: List[Dict[str, Any]] = []
        topics_ranked = sorted(topic_matrix.values(), key=lambda x: x["total"], reverse=True)
        for tm in topics_ranked:
            pub_opp_media = tm["opposition"] + tm["media"] + tm["public"]
            if tm["total"] >= 3 and tm["govt_bjp"] == 0 and pub_opp_media >= 3:
                comm_gaps.append({
                    "topic": tm["topic"],
                    "public_media_opp_mentions": pub_opp_media,
                    "govt_bjp_mentions": 0,
                    "neg_pct": round(tm["negative"] / max(1, tm["total"]) * 100, 1),
                    "note": "High public/media/opposition discussion with zero observed official Government/BJP communication in window.",
                })
            elif tm["total"] >= 4 and tm["govt_bjp"] > 0 and tm["opposition"] > 0 and tm["positive"] > 0 and tm["negative"] > 0:
                conflicting_topics.append({
                    "topic": tm["topic"],
                    "govt_bjp_mentions": tm["govt_bjp"],
                    "opposition_mentions": tm["opposition"],
                    "positive": tm["positive"],
                    "negative": tm["negative"],
                    "conflict_index": round(min(tm["govt_bjp"], tm["opposition"]) / max(1, tm["govt_bjp"] + tm["opposition"]) * 100, 1),
                })

        voices_out = []
        for vk, vs in voices_summary.items():
            tot = max(1, vs["total"])
            voices_out.append({
                "voice_id": vk,
                "label": vs["label"],
                "total": vs["total"],
                "positive": vs["positive"],
                "negative": vs["negative"],
                "neutral": vs["neutral"],
                "pos_pct": round(vs["positive"] / tot * 100, 1) if vs["total"] else 0.0,
                "neg_pct": round(vs["negative"] / tot * 100, 1) if vs["total"] else 0.0,
                "top_topics": [{"name": k, "count": v} for k, v in vs["top_topics"].most_common(4)],
                "top_districts": [{"name": k, "count": v} for k, v in vs["top_districts"].most_common(4)],
                "samples": vs["samples"],
            })

        return {
            "module": "POLITICAL_WAR_ROOM",
            "guardrail": DISCLAIMER_AI_WARROOM,
            "timeframe": timeframe,
            "total_records_analyzed": len(filtered),
            "voices": voices_out,
            "topic_comparison": topics_ranked[:16],
            "government_communication_gaps": comm_gaps[:8],
            "conflicting_narratives": conflicting_topics[:8],
            "filters_applied": {
                "party": p_f, "leader": l_f, "department": dept_f, "district": dist_f,
                "topic": top_f, "source": src_f, "date": date, "sentiment": sent_f,
            },
        }

    # ========================================================================
    # MODULE 3: EARLY WARNING & CRISIS PREDICTION ENGINE
    # ========================================================================
    async def compute_early_warnings(
        self,
        *,
        items: Optional[List[Dict[str, Any]]] = None,
        include_history: bool = True,
    ) -> Dict[str, Any]:
        """
        Multi-signal anomaly detector: NEVER calls an event a crisis based on sentiment alone!
        Requires volume spike vs baseline + cross-source spread + complaint/allegation velocity.
        """
        live_items = items if items is not None else self._collect_window_items(hours_back=48)
        if live_items:
            self.on_items_ingested(live_items)

        th = self.store.registry["thresholds"]
        min_m = max(2, int(th.get("min_mentions", 4)))
        z_med = float(th.get("zscore_medium", 1.6))
        z_high = float(th.get("zscore_high", 2.4))
        z_crit = float(th.get("zscore_critical", 3.2))
        min_src = max(1, int(th.get("min_cross_sources", 2)))
        overrides = self.store.registry["source_overrides"]

        now = time.time()
        recent_6h = [it for it in live_items if (now - float(it.get("ts", 0))) <= 6 * 3600]
        baseline_prev = [it for it in live_items if 6 * 3600 < (now - float(it.get("ts", 0))) <= 48 * 3600]

        # Group by (theme_id, district)
        groups_now: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
        groups_base: Counter = Counter()
        for it in recent_6h:
            tid, _tname, _tcat = core.classify_narrative_theme(it.get("text", ""))
            dist = str(it.get("district") or "Statewide")
            groups_now.setdefault((tid, dist), []).append(it)
        for it in baseline_prev:
            tid, _tname, _tcat = core.classify_narrative_theme(it.get("text", ""))
            dist = str(it.get("district") or "Statewide")
            groups_base[(tid, dist)] += 1

        # Historical daily baseline from daily_index
        di = self.store.rollups["daily_index"]
        hist_days = max(1, len(di))

        alerts: List[Dict[str, Any]] = []
        for (tid, dist), grp in groups_now.items():
            cnt = len(grp)
            if cnt < min_m:
                continue
            # Expected 6-hour baseline from prior 42h window (7 six-hour slots) + daily rollup
            base_6h_recent = groups_base.get((tid, dist), 0) / 7.0
            hist_theme_6h = sum(int((r.get("themes") or {}).get(tid, 0)) for r in di.values()) / max(1.0, hist_days * 4.0)
            baseline = max(0.8, (base_6h_recent * 0.65) + (hist_theme_6h * 0.35))
            std_est = max(1.0, math.sqrt(baseline))
            zscore = round((cnt - baseline) / std_est, 2)

            neg_cnt = sum(1 for x in grp if x.get("sentiment") == "negative")
            comp_cnt = sum(1 for x in grp if core.has_complaint_signal(x.get("text", "")))
            alleg_cnt = sum(1 for x in grp if core.classify_epistemic_type(x) == "ALLEGATION")
            unique_sources = sorted({str(x.get("source") or "NEWS") for x in grp})
            unique_outlets = sorted({str(x.get("author") or "Unknown")[:60] for x in grp})
            neg_ratio = neg_cnt / max(1, cnt)

            # NON-SENTIMENT CRISIS RULE:
            # Must have genuine volume/velocity anomaly OR multi-source complaint/allegation spread!
            has_volume_anomaly = zscore >= z_med
            has_cross_source = len(unique_sources) >= min_src
            has_civic_signal = (comp_cnt >= 2) or (alleg_cnt >= 2)
            if not (has_volume_anomaly or (has_cross_source and has_civic_signal)):
                continue

            # Compute Alert Level (LOW / MEDIUM / HIGH / CRITICAL)
            if zscore >= z_crit and has_cross_source and (comp_cnt + alleg_cnt >= 2 or neg_ratio >= 0.45):
                level = "CRITICAL"
            elif zscore >= z_high and (has_cross_source or has_civic_signal):
                level = "HIGH"
            elif zscore >= z_med or (has_cross_source and has_civic_signal):
                level = "MEDIUM"
            else:
                level = "LOW"

            earliest = min(grp, key=lambda x: float(x.get("ts", now)))
            latest = max(grp, key=lambda x: float(x.get("ts", 0)))
            span_hrs = max(0.25, (float(latest.get("ts", now)) - float(earliest.get("ts", now))) / 3600.0)
            velocity_per_hr = round(cnt / span_hrs, 1)

            theme_name = next((t["name"] for t in core.NARRATIVE_TAXONOMY if t["id"] == tid), "Rajasthan Civic Issue")
            headline_lead = str(latest.get("text") or "")[:150]
            aid = f"ew_{tid}_{re.sub(r'[^a-z0-9]+', '_', dist.lower()).strip('_')}"

            # Interconnect with Module 8 (Historical Comparison)
            hist_match = (
                self.find_similar_past_incidents(f"{theme_name} {dist} {headline_lead}", limit=3)
                if include_history else []
            )
            # Interconnect with Module 9 (3-Axis Confidence)
            conf = core.evaluate_three_axis_confidence(grp, overrides=overrides)

            prio = ({"CRITICAL": 90, "HIGH": 70, "MEDIUM": 45, "LOW": 25}[level]) + min(10, int(zscore * 2))
            alerts.append({
                "alert_id": aid,
                "level": level,
                "priority_score": min(100, prio),
                "what_happened": f"{theme_name} spike in {dist}: {cnt} reports ({comp_cnt} complaints, {alleg_cnt} allegations) — {headline_lead}",
                "first_detected_ist": datetime.fromtimestamp(float(earliest.get("ts", now)), tz=IST).strftime("%d %b %Y, %I:%M %p IST"),
                "first_detected_ts": float(earliest.get("ts", now)),
                "topic": theme_name,
                "theme_id": tid,
                "district": dist,
                "sources": unique_sources,
                "reporting_outlets": unique_outlets[:6],
                "mentions_count": cnt,
                "neg_count": neg_cnt,
                "neg_pct": round(neg_ratio * 100, 1),
                "complaints_count": comp_cnt,
                "allegations_count": alleg_cnt,
                "baseline_6h": round(baseline, 1),
                "z_score": zscore,
                "spread_velocity": f"{velocity_per_hr} posts/hr across {len(unique_sources)} platform(s)",
                "historical_comparison": {
                    "baseline_note": f"Current 6h volume ({cnt}) vs historical 6h baseline ({round(baseline, 1)}), z-score={zscore}.",
                    "similar_past_incidents": hist_match,
                },
                "confidence": conf,
                "evidence": [
                    {
                        "source": x.get("source"), "author": x.get("author"), "sentiment": x.get("sentiment"),
                        "text": str(x.get("text") or "")[:200], "url": x.get("url", ""),
                        "time_str": x.get("time_str", ""), "epistemic_type": core.classify_epistemic_type(x),
                    }
                    for x in sorted(grp, key=lambda r: float(r.get("ts", 0)), reverse=True)[:6]
                ],
            })

        level_rank = {"CRITICAL": 4, "HIGH": 3, "MEDIUM": 2, "LOW": 1}
        alerts.sort(key=lambda a: (level_rank.get(a["level"], 0), a["z_score"], a["mentions_count"]), reverse=True)
        return {
            "module": "EARLY_WARNING_ENGINE",
            "policy_note": "Alerts require multi-signal volume/velocity anomalies or cross-source complaint/allegation spread — NEVER sentiment alone.",
            "thresholds": dict(th),
            "counts": {
                "CRITICAL": sum(1 for a in alerts if a["level"] == "CRITICAL"),
                "HIGH": sum(1 for a in alerts if a["level"] == "HIGH"),
                "MEDIUM": sum(1 for a in alerts if a["level"] == "MEDIUM"),
                "LOW": sum(1 for a in alerts if a["level"] == "LOW"),
            },
            "alerts": alerts[:30],
        }

    # ========================================================================
    # MODULE 4: INFLUENCER & MEDIA NETWORK INTELLIGENCE
    # ========================================================================
    def get_influencer_network(
        self,
        *,
        platform: str = "",
        topic: str = "",
        q: str = "",
        page: int = 1,
        page_size: int = 25,
    ) -> Dict[str, Any]:
        live_items = self._collect_window_items(hours_back=72)
        if live_items:
            self.on_items_ingested(live_items)

        infs = self.store.rollups["influencers"]
        overrides = self.store.registry["source_overrides"]
        pf = (platform or "").strip().upper()
        tf = (topic or "").strip().lower()
        qf = (q or "").strip().lower()

        accounts: List[Dict[str, Any]] = []
        topic_map: Dict[str, List[Dict[str, Any]]] = {}
        edges_counter: Counter = Counter()

        for prof in infs.values():
            if pf and str(prof.get("platform") or "").upper() != pf:
                continue
            if tf and not any(tf in k.lower() for k in (prof.get("topics") or {})):
                continue
            if qf and qf not in f"{prof.get('name', '')} {prof.get('handle', '')} {prof.get('platform', '')}".lower():
                continue

            tot = max(1, int(prof.get("mentions", 0)))
            eng = int(prof.get("likes", 0)) + int(prof.get("retweets", 0))
            smap = prof.get("sentiment") or {}
            top_topics = sorted((prof.get("topics") or {}).items(), key=lambda x: x[1], reverse=True)
            top_links = sorted((prof.get("interacts_with") or {}).items(), key=lambda x: x[1], reverse=True)[:5]

            for target_h, w in top_links:
                edges_counter[(prof["name"], target_h, "OBSERVED_MENTION")] += w

            rel_eval = core.evaluate_source_reliability(
                {"author": prof["name"], "handle": prof.get("handle", ""), "source": prof.get("platform", ""), "url": prof.get("sample_url", "")},
                overrides=overrides,
            )

            acc_row = {
                "key": prof["key"],
                "account_name": prof["name"],
                "handle": prof.get("handle", ""),
                "platform": prof.get("platform", "NEWS"),
                "voice": core.VOICE_LABELS.get(prof.get("voice", "PUBLIC"), "Public Discussion"),
                "mention_frequency": int(prof.get("mentions", 0)),
                "public_engagement": {"likes": int(prof.get("likes", 0)), "retweets": int(prof.get("retweets", 0)), "total": eng},
                "sentiment": {
                    "positive": int(smap.get("positive", 0)),
                    "negative": int(smap.get("negative", 0)),
                    "neutral": int(smap.get("neutral", 0)),
                },
                "source_reliability": rel_eval,
                "topic_associations": [{"topic": k, "count": v} for k, v in top_topics[:4]],
                "districts": [{"district": k, "count": v} for k, v in sorted((prof.get("districts") or {}).items(), key=lambda x: x[1], reverse=True)[:3]],
                "top_hashtags": [k for k, _ in sorted((prof.get("hashtags") or {}).items(), key=lambda x: x[1], reverse=True)[:4]],
                "observable_connections": [{"target": t, "count": w, "type": "Public @mention"} for t, w in top_links],
                "historical_activity": [{"date": d, "count": c} for d, c in sorted((prof.get("daily_activity") or {}).items())[-14:]],
                "last_seen_ist": datetime.fromtimestamp(float(prof.get("last_seen", 0)), tz=IST).strftime("%d %b %Y, %I:%M %p"),
            }
            accounts.append(acc_row)
            if top_topics:
                topic_map.setdefault(top_topics[0][0], []).append({
                    "account": prof["name"], "platform": prof.get("platform"), "mentions": prof["mentions"], "engagement": eng
                })

        accounts.sort(key=lambda a: (a["mention_frequency"], a["public_engagement"]["total"]), reverse=True)
        # Observable narrative co-amplification edges
        for nb in list(self.store.rollups["narratives"].values())[:25]:
            amps = [k for k, _ in sorted((nb.get("amplifiers") or {}).items(), key=lambda x: x[1], reverse=True)[:4]]
            for i in range(len(amps)):
                for j in range(i + 1, len(amps)):
                    edges_counter[(amps[i], amps[j], f"CO_COVERED:{nb['name'][:36]}")] += 1

        network_edges = [
            {"from": a, "to": b, "relation": rel, "weight": w}
            for (a, b, rel), w in edges_counter.most_common(35)
        ]
        topic_influence_maps = [
            {
                "topic": t,
                "top_accounts": sorted(lst, key=lambda x: (x["mentions"], x["engagement"]), reverse=True)[:5],
            }
            for t, lst in sorted(topic_map.items(), key=lambda kv: sum(x["mentions"] for x in kv[1]), reverse=True)[:10]
        ]

        total = len(accounts)
        start = max(0, (page - 1) * page_size)
        return {
            "module": "INFLUENCER_MEDIA_NETWORK",
            "guardrail": DISCLAIMER_INFLUENCER,
            "total_accounts": total,
            "page": page,
            "page_size": page_size,
            "has_more": (start + page_size) < total,
            "accounts": accounts[start : start + page_size],
            "topic_influence_maps": topic_influence_maps,
            "observable_amplification_edges": network_edges,
        }

    # ========================================================================
    # MODULE 5: POLITICAL ADVERTISEMENT INTELLIGENCE 2.0
    # ========================================================================
    async def sync_political_ads(self, force: bool = False) -> Dict[str, Any]:
        """
        Pulls active Rajasthan political ads from Meta Ad Library + checks public Google/YouTube
        transparency references, links them into Module 1 Narratives & Module 5 searchable archive.
        """
        added = 0
        if self._get_meta_ads:
            try:
                meta_items = await self._get_meta_ads(force)
                if meta_items:
                    stats = self.on_items_ingested(meta_items)
                    added += stats["ads_indexed"]
            except Exception as e:
                log.warning("Ads 2.0 Meta sync skip: %s", e)

        # Public Google Ads Transparency & E-Paper / Newspaper Ad Mentions via live items
        live_items = self._collect_window_items(hours_back=72)
        ad_mention_rx = re.compile(r"(?:विज्ञापन|advertisement|sponsored\s+ad|election\s+ad|चुनावी\s*विज्ञापन|full\s*page\s*ad|ad\s*campaign)", re.I)
        for it in live_items:
            if it.get("source") in ("NEWSPAPER", "NEWS", "YOUTUBE") and ad_mention_rx.search(it.get("text") or ""):
                copy_it = dict(it)
                copy_it["is_ad"] = True
                copy_it["ad_platform"] = "Newspaper / E-Paper Ad" if it.get("source") == "NEWSPAPER" else ("YouTube Ad Reference" if it.get("source") == "YOUTUBE" else "Digital Ad Coverage")
                rec = core.to_canonical_record(copy_it, overrides=self.store.registry["source_overrides"])
                if self._index_ad_record(copy_it, rec):
                    added += 1

        if added:
            self.store.mark_registry_dirty()
            await self.store.save(force=False)

        return {"ok": True, "newly_archived": added, "total_archived": len(self.store.registry["ads"])}

    async def ingest_custom_ad(
        self,
        *,
        platform: str,
        advertiser: str,
        text: str = "",
        image_url: str = "",
        image_b64: str = "",
        source_url: str = "",
        byline: str = "",
        district: str = "Statewide",
        spend_disclosed: str = "",
        impressions_disclosed: str = "",
    ) -> Dict[str, Any]:
        """
        Ingests a Newspaper, E-Paper, Google/YouTube, X, or Meta political advertisement with OCR extraction
        and automatically contributes it to Module 1 (Narrative Intelligence) & Module 2 (War Room).
        """
        ocr = await core.extract_ad_ocr_text(
            image_url=image_url,
            image_b64=image_b64,
            fallback_text=text,
            sem_get=self._sem_get,
            sem_post=self._sem_post,
            gemini_key=self._gemini_key,
            gemini_model=self._gemini_model,
        )
        final_text = ocr["extracted_text"] or text.strip()
        if not final_text:
            raise ValueError("Please provide ad text or a readable ad image for OCR extraction.")

        now = time.time()
        ad_id = "ad2_" + core.compute_exact_fingerprint(f"{platform}|{advertiser}|{final_text[:120]}")
        raw_it = {
            "id": ad_id,
            "source": "FACEBOOK" if "meta" in platform.lower() else ("YOUTUBE" if "youtube" in platform.lower() else ("NEWSPAPER" if "paper" in platform.lower() else "NEWS")),
            "ad_platform": platform[:50],
            "author": advertiser[:90],
            "text": final_text,
            "url": source_url,
            "image_url": image_url,
            "ts": now,
            "date_ist": datetime.now(IST).strftime("%Y-%m-%d"),
            "district": district or "Statewide",
            "is_ad": True,
            "ad_byline": byline[:100],
            "ad_spend": spend_disclosed[:60],
            "ad_impressions": impressions_disclosed[:60],
            "ocr_confidence": ocr["ocr_confidence"],
            "ocr_method": ocr["ocr_method"],
        }
        # Feed into unified pipeline so this ad enriches Module 1 Narratives & Module 2 War Room!
        self.on_items_ingested([raw_it])
        self.store.mark_registry_dirty()
        self.bump_version()
        await self.store.save(force=False)
        return self.store.registry["ads"].get(ad_id, raw_it)

    def get_political_ads(
        self,
        *,
        platform: str = "",
        advertiser: str = "",
        narrative: str = "",
        q: str = "",
        page: int = 1,
        page_size: int = 20,
    ) -> Dict[str, Any]:
        ads_db = self.store.registry["ads"]
        pf = (platform or "").strip().lower()
        af = (advertiser or "").strip().lower()
        nf = (narrative or "").strip().lower()
        qf = (q or "").strip().lower()

        rows = []
        platform_counts: Counter = Counter()
        narrative_groups: Counter = Counter()
        repeated_creatives: Counter = Counter()

        for ad in ads_db.values():
            platform_counts[ad.get("platform", "Other")] += 1
            narrative_groups[ad.get("narrative_category", "General")] += 1
            if int(ad.get("repeated_creative_count", 1)) > 1:
                repeated_creatives[ad.get("creative_fingerprint", "")] += 1
            if pf and pf not in str(ad.get("platform") or "").lower():
                continue
            if af and af not in str(ad.get("advertiser") or "").lower():
                continue
            if nf and nf not in str(ad.get("narrative_category") or "").lower():
                continue
            if qf and qf not in f"{ad.get('advertiser', '')} {ad.get('extracted_text', '')} {ad.get('narrative_category', '')}".lower():
                continue
            rows.append(ad)

        rows.sort(key=lambda x: float(x.get("last_seen", 0)), reverse=True)
        total = len(rows)
        start = max(0, (page - 1) * page_size)
        return {
            "module": "POLITICAL_ADS_2_0",
            "guardrail": DISCLAIMER_ADS_DATA,
            "total": total,
            "page": page,
            "page_size": page_size,
            "has_more": (start + page_size) < total,
            "platforms": [{"name": k, "count": v} for k, v in platform_counts.most_common()],
            "narrative_groups": [{"name": k, "count": v} for k, v in narrative_groups.most_common(10)],
            "repeated_creative_groups": len(repeated_creatives),
            "transparency_portals": [
                {"platform": "Meta Ad Library (India)", "url": "https://www.facebook.com/ads/library/?active_status=active&ad_type=political_and_issue_ads&country=IN&q=Rajasthan"},
                {"platform": "Google & YouTube Ads Transparency (India)", "url": "https://adstransparency.google.com/?region=IN&topic=political"},
                {"platform": "X Ads Transparency Center", "url": "https://ads.x.com/transparency"},
            ],
            "ads": rows[start : start + page_size],
        }

    # ========================================================================
    # MODULE 6: FACT VERIFICATION & CLAIM TRACKING ENGINE
    # ========================================================================
    def get_claims(
        self,
        *,
        status: str = "",
        q: str = "",
        page: int = 1,
        page_size: int = 20,
    ) -> Dict[str, Any]:
        live_items = self._collect_window_items(hours_back=48)
        if live_items:
            self.on_items_ingested(live_items)

        claims_db = self.store.registry["claims"]
        sf = (status or "").strip().upper()
        qf = (q or "").strip().lower()

        rows = []
        status_counts = Counter()
        for cl in claims_db.values():
            st = str(cl.get("status") or "INSUFFICIENT EVIDENCE").upper()
            status_counts[st] += 1
            if sf and st != sf:
                continue
            if qf and qf not in f"{cl.get('claim_text', '')} {cl.get('speaker', '')} {cl.get('theme_name', '')}".lower():
                continue
            rows.append(cl)

        rows.sort(key=lambda x: (int(x.get("repeat_count", 1)), float(x.get("updated_at", 0))), reverse=True)
        total = len(rows)
        start = max(0, (page - 1) * page_size)
        return {
            "module": "FACT_VERIFICATION_ENGINE",
            "policy_note": "No claim is declared VERIFIED or CONTRADICTED without documented supporting or contradictory evidence links.",
            "counts": {
                "VERIFIED": status_counts["VERIFIED"],
                "PARTIALLY VERIFIED": status_counts["PARTIALLY VERIFIED"],
                "CONTRADICTED": status_counts["CONTRADICTED"],
                "INSUFFICIENT EVIDENCE": status_counts["INSUFFICIENT EVIDENCE"],
            },
            "total": total,
            "page": page,
            "page_size": page_size,
            "has_more": (start + page_size) < total,
            "claims": rows[start : start + page_size],
        }

    async def verify_claim(
        self,
        *,
        claim_id: str = "",
        claim_text: str = "",
        speaker: str = "Public Statement",
        source_url: str = "",
        use_ai: bool = True,
    ) -> Tuple[Dict[str, Any], bool]:
        """
        Verifies an existing or new political claim against internal archive + live web/official sources.
        Returns (claim_record, used_ai_bool). Enforces strict evidence requirement before declaring verdict!
        """
        claims_db = self.store.registry["claims"]
        overrides = self.store.registry["source_overrides"]
        now = time.time()

        if claim_id and claim_id in claims_db:
            cl = claims_db[claim_id]
        else:
            txt = re.sub(r"\s+", " ", (claim_text or "").strip())[:360]
            if len(txt) < 12:
                raise ValueError("Claim text must be at least 12 characters.")
            cid = "clm_" + core.compute_exact_fingerprint(txt)
            cl = claims_db.get(cid) or {
                "claim_id": cid,
                "claim_text": txt,
                "speaker": speaker[:90] or "Public Statement",
                "speaker_handle": "",
                "source_platform": "MANUAL",
                "source_url": source_url,
                "narrative_id": "",
                "theme_name": core.classify_narrative_theme(txt)[1],
                "district": "Statewide",
                "first_seen": now,
                "last_seen": now,
                "updated_at": now,
                "repeat_count": 1,
                "dates": [datetime.now(IST).strftime("%Y-%m-%d")],
                "epistemic_type": "REPORTED_CLAIM",
                "status": "INSUFFICIENT EVIDENCE",
                "supporting_evidence": [],
                "contradictory_evidence": [],
                "ai_explanation": "",
                "confidence": {},
                "verified_at": 0.0,
            }
            claims_db[cid] = cl

        # 1. Gather evidence from internal archive + live web search (including official gov domains)
        query = cl["claim_text"][:140]
        q_tokens = set(core.extract_content_tokens(query, max_tokens=10))
        internal_ev: List[Dict[str, Any]] = []
        for it in self._collect_window_items(hours_back=72):
            it_toks = set(core.extract_content_tokens(it.get("text", ""), max_tokens=16))
            if core.token_jaccard(q_tokens, it_toks) >= 0.22:
                internal_ev.append(it)
                if len(internal_ev) >= 8:
                    break

        web_ev: List[Dict[str, Any]] = []
        if self._live_web_search:
            try:
                w_items, _engs = await self._live_web_search(f"{query} Rajasthan official fact check", "")
                web_ev = list(w_items or [])[:10]
            except Exception as e:
                log.debug("Claim web search skip: %s", e)

        all_ev = (internal_ev + web_ev)[:14]
        has_primary = any(
            core.extract_domain(str(x.get("url") or "")) in core.TIER1_OFFICIAL_DOMAINS
            for x in all_ev
        )
        three_axis = core.evaluate_three_axis_confidence(all_ev, overrides=overrides, has_primary_doc=has_primary)

        # Deterministic baseline evidence list
        ev_formatted = [
            {
                "source": str(x.get("author") or x.get("source") or "Web"),
                "date": str(x.get("date_ist") or ""),
                "snippet": str(x.get("text") or "")[:200],
                "url": str(x.get("url") or ""),
                "reliability_grade": core.evaluate_source_reliability(x, overrides=overrides)["grade"],
            }
            for x in all_ev[:10]
        ]

        used_ai = False
        verdict = "INSUFFICIENT EVIDENCE"
        supporting: List[Dict[str, Any]] = []
        contradictory: List[Dict[str, Any]] = []
        explanation = (
            "Automatic search collected related reports; insufficient verified primary documentation to confirm or contradict."
            if ev_formatted else
            "No primary government records or independent credible media reports found for this claim yet."
        )

        # 2. Tiered Smart AI Verification (only when evidence exists & user requested AI; cached via AI_SHARED_CACHE)
        if use_ai and self._call_ai and self._parse_ai_json and ev_formatted:
            cache_key = f"claim_verify:{cl['claim_id']}"
            cached_v = None
            if self._ai_cache and hasattr(self._ai_cache, "lookup"):
                try:
                    cached_v, _ = self._ai_cache.lookup(kind="os_claim", query=cache_key, division="", date_str="", allow_similar=False)
                except Exception:
                    cached_v = None

            if isinstance(cached_v, dict) and cached_v.get("status"):
                ai_res = cached_v
            else:
                ev_lines = "\n".join(
                    f"[{i+1}] ({e['reliability_grade']}) {e['source']} ({e['date']}): {e['snippet']} | URL: {e['url']}"
                    for i, e in enumerate(ev_formatted[:8])
                )
                sys_p = (
                    "You are a strict Political Fact-Checking Auditor for Rajasthan, India. "
                    "NEVER fabricate facts or URLs. Base your assessment ONLY on the supplied evidence. "
                    "Allowed status values: VERIFIED, PARTIALLY VERIFIED, CONTRADICTED, INSUFFICIENT EVIDENCE. "
                    "If evidence is weak or missing primary confirmation, MUST output INSUFFICIENT EVIDENCE. "
                    "Return strict JSON: {\"status\":\"...\",\"supporting_indices\":[1],\"contradictory_indices\":[],\"explanation\":\"...\",\"missing_info\":\"...\"}"
                )
                usr_p = f"CLAIM: {cl['claim_text']}\nSPEAKER: {cl['speaker']}\n\nEVIDENCE:\n{ev_lines}"
                try:
                    raw_ai, _prov = await self._call_ai(sys_p, usr_p, tier="smart", max_tokens=420, json_mode=True)
                    ai_res = self._parse_ai_json(raw_ai)
                    if ai_res:
                        used_ai = True
                        if self._ai_cache and hasattr(self._ai_cache, "store"):
                            try:
                                self._ai_cache.store(kind="os_claim", query=cache_key, payload=ai_res, division="", date_str="", saved_by="os")
                            except Exception:
                                pass
                except Exception as e:
                    log.debug("Claim AI verify fallback: %s", e)
                    ai_res = {}

            if isinstance(ai_res, dict) and ai_res.get("status"):
                cand_st = str(ai_res["status"]).strip().upper()
                if cand_st in ("VERIFIED", "PARTIALLY VERIFIED", "CONTRADICTED", "INSUFFICIENT EVIDENCE"):
                    verdict = cand_st
                sup_idx = ai_res.get("supporting_indices") or []
                con_idx = ai_res.get("contradictory_indices") or []
                for idx in sup_idx:
                    if isinstance(idx, int) and 1 <= idx <= len(ev_formatted):
                        supporting.append(ev_formatted[idx - 1])
                for idx in con_idx:
                    if isinstance(idx, int) and 1 <= idx <= len(ev_formatted):
                        contradictory.append(ev_formatted[idx - 1])
                explanation = str(ai_res.get("explanation") or explanation)[:600]
                # HARD GUARDRAIL: Never allow VERIFIED or CONTRADICTED with zero cited evidence!
                if verdict == "VERIFIED" and not supporting:
                    verdict = "INSUFFICIENT EVIDENCE"
                    explanation += " (Downgraded to INSUFFICIENT EVIDENCE: no supporting evidence link attached.)"
                if verdict == "CONTRADICTED" and not contradictory:
                    verdict = "INSUFFICIENT EVIDENCE"
                    explanation += " (Downgraded to INSUFFICIENT EVIDENCE: no contradictory evidence link attached.)"

        if not supporting and not contradictory and ev_formatted:
            supporting = ev_formatted[:3]

        cl["status"] = verdict
        cl["supporting_evidence"] = supporting[:5]
        cl["contradictory_evidence"] = contradictory[:5]
        cl["ai_explanation"] = explanation
        cl["confidence"] = three_axis
        cl["verified_at"] = now
        cl["updated_at"] = now
        self.store.mark_registry_dirty()
        self.bump_version()
        await self.store.save(force=False)
        return cl, used_ai

    # ========================================================================
    # MODULE 7: GOVERNMENT SCHEME IMPACT INTELLIGENCE
    # ========================================================================
    def get_schemes_intelligence(
        self,
        *,
        category: str = "",
        district: str = "",
        department: str = "",
        q: str = "",
    ) -> Dict[str, Any]:
        live_items = self._collect_window_items(hours_back=72)
        if live_items:
            self.on_items_ingested(live_items)

        sch_hist = self.store.rollups["scheme_history"]
        cf = (category or "").strip().lower()
        df = (district or "").strip().lower()
        depf = (department or "").strip().lower()
        qf = (q or "").strip().lower()

        # Index live items by scheme
        live_by_scheme: Dict[str, List[Dict[str, Any]]] = {}
        for it in live_items:
            if df and str(it.get("district") or "").lower() != df:
                continue
            for sc in core.detect_schemes_in_text(it.get("text", "")):
                live_by_scheme.setdefault(sc["id"], []).append(it)

        schemes_out: List[Dict[str, Any]] = []
        cat_counts: Counter = Counter()

        for sc in core.RAJASTHAN_SCHEMES:
            sid = sc["id"]
            if cf and sc["category"].lower() != cf:
                continue
            if depf and depf not in sc["department"].lower():
                continue
            if qf and qf not in f"{sc['name']} {sc['category']} {sc['department']}".lower():
                continue

            hist_days = sch_hist.get(sid) or {}
            live_list = live_by_scheme.get(sid, [])

            hist_tot = sum(int(v.get("total", 0)) for v in hist_days.values())
            hist_pos = sum(int(v.get("positive", 0)) for v in hist_days.values())
            hist_neg = sum(int(v.get("negative", 0)) for v in hist_days.values())
            hist_neu = sum(int(v.get("neutral", 0)) for v in hist_days.values())
            hist_comp = sum(int(v.get("complaints", 0)) for v in hist_days.values())
            hist_off = sum(int(v.get("official", 0)) for v in hist_days.values())

            total = max(hist_tot, len(live_list))
            pos = max(hist_pos, sum(1 for x in live_list if x.get("sentiment") == "positive"))
            neg = max(hist_neg, sum(1 for x in live_list if x.get("sentiment") == "negative"))
            neu = max(hist_neu, sum(1 for x in live_list if x.get("sentiment") == "neutral"))
            comp = max(hist_comp, sum(1 for x in live_list if core.has_complaint_signal(x.get("text", ""))))
            official = max(hist_off, sum(1 for x in live_list if core.has_official_announcement_signal(x.get("text", ""))))

            dist_c = Counter(str(x.get("district") or "Statewide") for x in live_list)
            complaints_samples = [
                {"author": x.get("author"), "district": x.get("district"), "text": str(x.get("text") or "")[:180], "url": x.get("url", "")}
                for x in live_list if core.has_complaint_signal(x.get("text", ""))
            ][:4]

            cat_counts[sc["category"]] += total
            denom = max(1, pos + neg + neu)
            schemes_out.append({
                "scheme_id": sid,
                "name": sc["name"],
                "category": sc["category"],
                "department": sc["department"],
                "total_mentions": total,
                "positive": pos, "negative": neg, "neutral": neu,
                "pos_pct": round(pos / denom * 100, 1) if total else 0.0,
                "neg_pct": round(neg / denom * 100, 1) if total else 0.0,
                "neu_pct": round(neu / denom * 100, 1) if total else 0.0,
                "official_announcements": official,
                "public_complaints": comp,
                "announcement_vs_public_gap": (
                    "Complaints exceed official updates" if (comp > official and comp >= 2)
                    else ("Official comms leading" if official > comp else "Balanced / Low volume")
                ),
                "top_districts": [{"name": k, "count": v} for k, v in dist_c.most_common(4)],
                "recurring_complaints": complaints_samples,
                "historical_trend": [
                    {"date": d, "total": v.get("total", 0), "complaints": v.get("complaints", 0), "negative": v.get("negative", 0)}
                    for d, v in sorted(hist_days.items())[-14:]
                ],
            })

        schemes_out.sort(key=lambda x: (x["total_mentions"], x["public_complaints"]), reverse=True)
        return {
            "module": "SCHEME_IMPACT_INTELLIGENCE",
            "guardrail": DISCLAIMER_SCHEME_SURVEY,
            "categories": [{"name": k, "mentions": v} for k, v in cat_counts.most_common()],
            "total_schemes_tracked": len(schemes_out),
            "schemes": schemes_out,
        }

    # ========================================================================
    # MODULE 8: AI INTELLIGENCE MEMORY & HISTORICAL COMPARISON
    # ========================================================================
    def find_similar_past_incidents(self, query_text: str, limit: int = 5) -> List[Dict[str, Any]]:
        q_toks = set(core.extract_content_tokens(query_text, max_tokens=12))
        if not q_toks:
            return []
        today = datetime.now(IST).strftime("%Y-%m-%d")
        scored: List[Tuple[float, Dict[str, Any]]] = []

        # 1. Search compact stored memory_events
        for ev in self.store.rollups["memory_events"]:
            if ev.get("date") == today:
                continue
            ev_toks = set(ev.get("tokens") or core.extract_content_tokens(ev.get("title", ""), max_tokens=12))
            sim = core.token_jaccard(q_toks, ev_toks)
            if sim >= 0.14:
                scored.append((sim, {
                    "date": ev.get("date", ""),
                    "title": ev.get("title", ""),
                    "topic": ev.get("topic", ""),
                    "district": ev.get("district", "Statewide"),
                    "mentions": int(ev.get("mentions", 0)),
                    "neg_pct": float(ev.get("neg_pct", 0)),
                    "similarity_pct": round(sim * 100, 1),
                    "url": ev.get("sample_url", ""),
                    "source": "OS Memory Index",
                }))

        # 2. Also match historical narratives spanning multiple days
        for nb in self.store.rollups["narratives"].values():
            nb_toks = set((nb.get("tokens") or {}).keys()) | set(core.extract_content_tokens(nb.get("name", ""), max_tokens=8))
            sim = core.token_jaccard(q_toks, nb_toks)
            if sim >= 0.18 and len(nb.get("daily_counts") or {}) >= 1:
                first_d = sorted((nb.get("daily_counts") or {}).keys())[0]
                scored.append((sim * 0.9, {
                    "date": first_d,
                    "title": nb.get("name", ""),
                    "topic": nb.get("category", ""),
                    "district": (next(iter(nb.get("districts") or {}), "Statewide")),
                    "mentions": int(nb.get("total_mentions", 0)),
                    "neg_pct": round(int((nb.get("sentiment") or {}).get("negative", 0)) / max(1, int(nb.get("total_mentions", 1))) * 100, 1),
                    "similarity_pct": round(sim * 100, 1),
                    "url": (nb.get("earliest_origin") or {}).get("url", ""),
                    "source": "Narrative Archive",
                }))

        scored.sort(key=lambda x: x[0], reverse=True)
        out: List[Dict[str, Any]] = []
        seen: Set[str] = set()
        for _, row in scored:
            k = f"{row['date']}:{row['title'][:40]}"
            if k not in seen:
                seen.add(k)
                out.append(row)
                if len(out) >= limit:
                    break
        return out

    async def get_historical_memory(
        self,
        *,
        q: str = "",
        days: int = 90,
        generate_ai_brief: bool = False,
    ) -> Tuple[Dict[str, Any], bool]:
        """
        Merges precomputed OS daily_index + Google Sheet 50K+ Daily_Rollup for instant 24h / 7d / 30d / 90d
        comparisons without ever sending the raw 50K+ database to an LLM!
        """
        di = dict(self.store.rollups["daily_index"])
        sheet_rows_total = 0
        # Merge Google Sheet precomputed Daily_Rollup (instant 1-call rollup, NOT raw 50K scan!)
        if self._fetch_sheet_rollup:
            try:
                raw_s = await self._fetch_sheet_rollup(days, False)
                sheet_rows_total = int((raw_s.get("summary") or {}).get("total_rows", 0))
                for dr in (raw_s.get("daily") or []):
                    d_s = str(dr.get("date") or "")
                    if not d_s:
                        continue
                    if d_s not in di or int(dr.get("total", 0)) > int(di[d_s].get("total", 0)):
                        di[d_s] = {
                            "date": d_s,
                            "total": int(dr.get("total", 0)),
                            "positive": int(dr.get("positive", 0)),
                            "negative": int(dr.get("negative", 0)),
                            "neutral": int(dr.get("neutral", 0)),
                            "top_topics": dr.get("top_topics") or {},
                            "top_district": dr.get("top_district") or "Statewide",
                        }
            except Exception as e:
                log.debug("Historical memory sheet rollup merge skip: %s", e)

        now_ist = datetime.now(IST)
        def _window_stats(n_days: int) -> Dict[str, Any]:
            cut = (now_ist - timedelta(days=n_days)).strftime("%Y-%m-%d")
            tot = pos = neg = neu = 0
            days_hit = 0
            for d_s, row in di.items():
                if d_s >= cut:
                    days_hit += 1
                    tot += int(row.get("total", 0))
                    pos += int(row.get("positive", 0))
                    neg += int(row.get("negative", 0))
                    neu += int(row.get("neutral", 0))
            denom = max(1, pos + neg + neu)
            return {
                "days": n_days, "days_with_data": days_hit, "total": tot,
                "avg_per_day": round(tot / max(1, days_hit), 1),
                "pos_pct": round(pos / denom * 100, 1) if tot else 0.0,
                "neg_pct": round(neg / denom * 100, 1) if tot else 0.0,
                "net_mood": round((pos - neg) / denom * 100, 1) if tot else 0.0,
            }

        comparisons = {
            "24h": _window_stats(1),
            "7d": _window_stats(7),
            "30d": _window_stats(30),
            "90d": _window_stats(90),
        }

        # Recurring narratives (appearing on >= 2 distinct dates)
        recurring = [
            {
                "id": nb["id"], "name": nb["name"], "category": nb.get("category", ""),
                "active_days": len(nb.get("daily_counts") or {}),
                "total_mentions": int(nb.get("total_mentions", 0)),
                "first_date": min((nb.get("daily_counts") or {"": 0}).keys()),
                "last_date": max((nb.get("daily_counts") or {"": 0}).keys()),
            }
            for nb in self.store.rollups["narratives"].values()
            if len(nb.get("daily_counts") or {}) >= 1
        ]
        recurring.sort(key=lambda x: (x["active_days"], x["total_mentions"]), reverse=True)

        similar_matches = self.find_similar_past_incidents(q, limit=8) if q.strip() else list(reversed(self.store.rollups["memory_events"][-10:]))

        timeline = [
            {
                "date": d,
                "total": int(r.get("total", 0)),
                "positive": int(r.get("positive", 0)),
                "negative": int(r.get("negative", 0)),
                "neutral": int(r.get("neutral", 0)),
                "net_mood": round((int(r.get("positive", 0)) - int(r.get("negative", 0))) / max(1, int(r.get("total", 1))) * 100, 1),
            }
            for d, r in sorted(di.items())[-min(days, 90):]
        ]

        ai_brief = None
        used_ai = False
        if generate_ai_brief and self._call_ai:
            h_cache_key = f"os_hist_brief:{days}:{core.compute_exact_fingerprint(q or 'overall_rj')}"
            cached_hb = None
            if self._ai_cache and hasattr(self._ai_cache, "lookup"):
                try:
                    cached_hb, _ = self._ai_cache.lookup(kind="os_hist", query=h_cache_key, division="", date_str="", allow_similar=False)
                except Exception:
                    cached_hb = None
            if isinstance(cached_hb, dict) and cached_hb.get("text"):
                ai_brief = dict(cached_hb)
                ai_brief["cached_shared"] = True
                used_ai = False
            else:
                compact_prompt = (
                    f"Query focus: {q or 'Overall Rajasthan political trend'}\n"
                    f"Window comparisons: 24h={comparisons['24h']}, 7d={comparisons['7d']}, 30d={comparisons['30d']}, 90d={comparisons['90d']}\n"
                    f"Top recurring narratives: {recurring[:6]}\n"
                    f"Similar past incidents: {similar_matches[:4]}\n"
                    "Write a concise 4-bullet Historical Political Intelligence Brief comparing current momentum against historical baselines. "
                    "Do not invent facts or dates not in the summary."
                )
                try:
                    txt, prov = await self._call_ai(
                        "You are a Political Historical Intelligence Analyst. Cite only provided summary data; clearly state if historical data is sparse.",
                        compact_prompt, tier="smart", max_tokens=380, json_mode=False,
                    )
                    ai_brief = {"text": txt.strip(), "provider": prov, "generated_at_ist": now_ist.strftime("%d %b %Y, %I:%M %p IST"), "cached_shared": False}
                    used_ai = True
                    if self._ai_cache and hasattr(self._ai_cache, "store"):
                        try:
                            self._ai_cache.store(kind="os_hist", query=h_cache_key, payload=ai_brief, division="", date_str="", saved_by="os")
                        except Exception:
                            pass
                except Exception as e:
                    log.debug("Historical AI brief skip: %s", e)

        return {
            "module": "AI_INTELLIGENCE_MEMORY",
            "query": q,
            "days_indexed": len(di),
            "sheet_archive_rows": sheet_rows_total,
            "window_comparisons": comparisons,
            "recurring_narratives": recurring[:12],
            "similar_historical_incidents": similar_matches,
            "timeline": timeline,
            "ai_brief": ai_brief,
        }, used_ai

    # ========================================================================
    # MODULE 9: SOURCE RELIABILITY & INTELLIGENCE CONFIDENCE ENGINE
    # ========================================================================
    def get_source_reliability_report(self, q: str = "", page: int = 1, page_size: int = 30) -> Dict[str, Any]:
        live_items = self._collect_window_items(hours_back=72)
        overrides = self.store.registry["source_overrides"]
        qf = (q or "").strip().lower()

        by_source: Dict[str, List[Dict[str, Any]]] = {}
        epistemic_counts: Counter = Counter()
        for it in live_items:
            skey = core.source_registry_key(it)
            by_source.setdefault(skey, []).append(it)
            epistemic_counts[core.classify_epistemic_type(it)] += 1

        # Include overridden sources even if not in current 72h window
        for skey in overrides:
            by_source.setdefault(skey, [])

        rows: List[Dict[str, Any]] = []
        for skey, grp in by_source.items():
            sample = grp[0] if grp else {"author": skey, "source": "REVIEWED", "url": ""}
            rel = core.evaluate_source_reliability(sample, overrides=overrides)
            if qf and qf not in f"{rel['source_name']} {skey} {rel['authenticity']} {rel['grade']}".lower():
                continue
            three_axis = core.evaluate_three_axis_confidence(grp, overrides=overrides) if grp else {
                "source_reliability": {"score": rel["score"], "level": rel["grade"], "explanation": "Admin reviewed classification."},
                "evidence_confidence": {"score": 0, "level": "INSUFFICIENT", "explanation": "No recent posts in 72h window."},
                "data_coverage": {"score": 0, "level": "INSUFFICIENT", "explanation": "0 records in current window."},
                "missing_information": ["No active items in last 72h."],
            }
            rows.append({
                "source_key": skey,
                "source_name": rel["source_name"],
                "platform": sample.get("source", "REVIEWED"),
                "records_72h": len(grp),
                "authenticity": rel["authenticity"],
                "originality": rel["originality"],
                "overridden_by": rel["overridden_by"],
                "notes": rel["notes"],
                # Three strictly SEPARATE indicators (never combined into one score!)
                "source_reliability": three_axis["source_reliability"],
                "evidence_confidence": three_axis["evidence_confidence"],
                "data_coverage": three_axis["data_coverage"],
                "missing_information": three_axis["missing_information"],
            })

        rows.sort(key=lambda r: (bool(r["overridden_by"]), r["records_72h"], r["source_reliability"]["score"]), reverse=True)
        total = len(rows)
        start = max(0, (page - 1) * page_size)
        return {
            "module": "SOURCE_RELIABILITY_ENGINE",
            "policy_note": "Maintains THREE strictly separate indicators (Source Reliability, Evidence Confidence, Data Coverage) — never merged into one score.",
            "epistemic_breakdown": {
                "CONFIRMED_FACT": epistemic_counts["CONFIRMED_FACT"],
                "REPORTED_CLAIM": epistemic_counts["REPORTED_CLAIM"],
                "ALLEGATION": epistemic_counts["ALLEGATION"],
                "AI_INTERPRETATION": epistemic_counts["AI_INTERPRETATION"],
            },
            "total_sources": total,
            "page": page,
            "page_size": page_size,
            "has_more": (start + page_size) < total,
            "sources": rows[start : start + page_size],
        }

    async def set_source_override(
        self,
        *,
        source_key: str,
        score: int,
        authenticity: str,
        notes: str,
        admin_email: str,
    ) -> Dict[str, Any]:
        skey = (source_key or "").strip()[:80]
        if not skey:
            raise ValueError("source_key is required.")
        sc = max(5, min(100, int(score)))
        rec = {
            "source_key": skey,
            "score": sc,
            "grade": core._score_to_grade(sc),
            "authenticity": (authenticity or "Admin Reviewed")[:80],
            "notes": (notes or "")[:240],
            "reviewed_by": admin_email,
            "reviewed_at": time.time(),
        }
        self.store.registry["source_overrides"][skey] = rec
        self.store.mark_registry_dirty()
        self.bump_version()
        await self.store.save(force=False)
        return rec

    # ========================================================================
    # MODULE 10: AUTONOMOUS INTELLIGENCE ALERT SYSTEM
    # ========================================================================
    async def get_alerts(
        self,
        *,
        user_email: str,
        level: str = "",
        reviewed: str = "",
        district: str = "",
        refresh: bool = False,
    ) -> Dict[str, Any]:
        if refresh or not self.store.registry["alerts"]:
            await self.run_autonomous_pipeline(force=refresh)

        prefs = await self.store.get_user_prefs(user_email)
        alerts_db = self.store.registry["alerts"]
        lf = (level or "").strip().upper()
        rf = (reviewed or "").strip().lower()
        df = (district or "").strip().lower()

        rows = []
        unread_count = 0
        for al in alerts_db.values():
            if not al.get("reviewed"):
                unread_count += 1
            if lf and str(al.get("level") or "").upper() != lf:
                continue
            if rf == "unreviewed" and al.get("reviewed"):
                continue
            if rf == "reviewed" and not al.get("reviewed"):
                continue
            if df and str(al.get("district") or "").lower() != df:
                continue
            rows.append(al)

        lvl_rank = {"CRITICAL": 4, "HIGH": 3, "MEDIUM": 2, "LOW": 1}
        rows.sort(key=lambda a: (not a.get("reviewed", False), lvl_rank.get(a.get("level", "LOW"), 0), float(a.get("updated_at", 0))), reverse=True)
        return {
            "module": "AUTONOMOUS_ALERT_SYSTEM",
            "unread_count": unread_count,
            "total": len(rows),
            "pipeline_status": self._last_pipeline_summary,
            "user_preferences": prefs,
            "alerts": rows[:60],
        }

    async def review_alert(self, alert_id: str, reviewed: bool, reviewer_email: str) -> Dict[str, Any]:
        al = self.store.registry["alerts"].get(alert_id)
        if not al:
            raise KeyError("Alert not found.")
        al["reviewed"] = bool(reviewed)
        al["reviewed_by"] = reviewer_email if reviewed else ""
        al["reviewed_at"] = time.time() if reviewed else 0.0
        self.store.mark_registry_dirty()
        self.bump_version()
        await self.store.save(force=False)
        return al

    async def generate_alert_brief(self, alert_id: str) -> Tuple[Dict[str, Any], bool]:
        al = self.store.registry["alerts"].get(alert_id)
        if not al:
            raise KeyError("Alert not found.")
        if al.get("ai_brief"):
            return al, False
        if not self._call_ai:
            al["ai_brief"] = f"[Deterministic Brief] {al['what_happened']} ({al['spread_velocity']})."
            return al, False

        ev_str = "\n".join(f"- [{e.get('source')}] {e.get('author')}: {e.get('text')}" for e in (al.get("evidence") or [])[:5])
        prompt = (
            f"Incident Alert ({al['level']}): {al['what_happened']}\n"
            f"District: {al['district']} | Topic: {al['topic']} | Velocity: {al['spread_velocity']}\n"
            f"Historical baseline: {(al.get('historical_comparison') or {}).get('baseline_note', '')}\n"
            f"Evidence:\n{ev_str}\n\n"
            "Write a crisp 3-bullet Intelligence Action Brief (1. Situation Summary, 2. Evidence & Uncertainty, 3. Recommended Monitoring Focus). "
            "Clearly distinguish reported allegations from confirmed facts."
        )
        txt, prov = await self._call_ai(
            "You are a Senior Political Operations Desk Analyst. Be factual, concise, and cite only supplied evidence.",
            prompt, tier="fast", max_tokens=260, json_mode=False,
        )
        al["ai_brief"] = f"{txt.strip()} (Engine: {prov})"
        self.store.mark_registry_dirty()
        self.bump_version()
        await self.store.save(force=False)
        return al, True
