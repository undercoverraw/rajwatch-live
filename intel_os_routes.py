"""
CIU WATCH — Enterprise Political Intelligence OS REST API Router (/api/intel-os/*)
==================================================================================
Zero breaking changes to existing 92+ routes in main.py.
Features:
  - Strict Zero-Leak Per-User & Per-Module Access Guard (404 Not Found on hidden modules)
  - Shared Cross-User Response Cache (User A's load/search serves User B in <5ms!)
  - Pydantic validation, RBAC, atomic AI quotas, audit logging, formula-safe CSV export
"""

from __future__ import annotations

import csv
import io
import re
from typing import Any, Awaitable, Callable, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import Response
from pydantic import BaseModel, Field

from intel_os_engines import PoliticalIntelOS

OS_HUB_KEY = "POLITICAL_INTEL"
OS_MODULE_KEYS: Dict[str, str] = {
    "narratives": "OS_NARRATIVES",
    "war-room": "OS_WAR_ROOM",
    "early-warning": "OS_EARLY_WARNING",
    "influencers": "OS_INFLUENCERS",
    "ads": "OS_ADS",
    "claims": "OS_CLAIMS",
    "schemes": "OS_SCHEMES",
    "memory": "OS_MEMORY",
    "reliability": "OS_RELIABILITY",
    "alerts": "OS_ALERTS",
}


class ThresholdUpdateReq(BaseModel):
    min_mentions: int = Field(default=4, ge=2, le=50)
    zscore_medium: float = Field(default=1.6, ge=0.5, le=8.0)
    zscore_high: float = Field(default=2.4, ge=1.0, le=10.0)
    zscore_critical: float = Field(default=3.2, ge=1.5, le=12.0)
    min_cross_sources: int = Field(default=2, ge=1, le=6)
    neg_velocity_ratio: float = Field(default=0.55, ge=0.1, le=1.0)


class AdIngestReq(BaseModel):
    platform: str = Field(..., min_length=2, max_length=50)
    advertiser: str = Field(..., min_length=2, max_length=90)
    text: str = Field(default="", max_length=1500)
    image_url: str = Field(default="", max_length=600)
    image_b64: str = Field(default="", max_length=2_500_000)
    source_url: str = Field(default="", max_length=600)
    byline: str = Field(default="", max_length=100)
    district: str = Field(default="Statewide", max_length=50)
    spend_disclosed: str = Field(default="", max_length=60)
    impressions_disclosed: str = Field(default="", max_length=60)


class ClaimVerifyReq(BaseModel):
    claim_id: str = Field(default="", max_length=64)
    claim_text: str = Field(default="", max_length=400)
    speaker: str = Field(default="Public Statement", max_length=90)
    source_url: str = Field(default="", max_length=600)
    use_ai: bool = True


class SourceOverrideReq(BaseModel):
    source_key: str = Field(..., min_length=3, max_length=80)
    score: int = Field(..., ge=5, le=100)
    authenticity: str = Field(default="Admin Reviewed", max_length=80)
    notes: str = Field(default="", max_length=240)


class AlertReviewReq(BaseModel):
    alert_id: str = Field(..., min_length=3, max_length=80)
    reviewed: bool = True


class AlertBriefReq(BaseModel):
    alert_id: str = Field(..., min_length=3, max_length=80)


class AlertPrefsReq(BaseModel):
    min_level: str = Field(default="MEDIUM")
    districts: List[str] = Field(default_factory=list)
    categories: List[str] = Field(default_factory=list)
    desktop_push: bool = True
    sound: bool = True


def _safe_csv_val(v: Any) -> str:
    s = str(v if v is not None else "")
    if re.match(r"^[=+\-@\t\r]", s):
        s = "'" + s
    return s


def create_intel_os_router(
    *,
    engine: PoliticalIntelOS,
    require_user: Callable[..., Awaitable[Dict[str, Any]]],
    require_admin: Callable[..., Awaitable[Dict[str, Any]]],
    consume_ai_quota: Callable[[str], Awaitable[Dict[str, Any]]],
    refund_ai_quota: Callable[[str], Awaitable[Any]],
    record_audit: Callable[..., None],
    get_effective_hidden_tabs: Optional[Callable[[Dict[str, Any]], List[str]]] = None,
) -> APIRouter:
    router = APIRouter(prefix="/api/intel-os", tags=["Political Intelligence OS"])

    def _hidden_set(user: Dict[str, Any]) -> set:
        if user.get("is_admin"):
            return set()
        if not get_effective_hidden_tabs:
            return set()
        return {str(x).strip().upper() for x in (get_effective_hidden_tabs(user) or []) if str(x).strip()}

    def _guard(user: Dict[str, Any], mod_key: str = "") -> None:
        if user.get("is_admin"):
            return
        hset = _hidden_set(user)
        if OS_HUB_KEY in hset:
            raise HTTPException(status_code=404, detail="Not Found")
        if mod_key and mod_key.upper() in hset:
            raise HTTPException(status_code=404, detail="Not Found")

    @router.get("/overview")
    async def os_overview(user: Dict[str, Any] = Depends(require_user)):
        _guard(user)
        hset = _hidden_set(user)
        allow_alerts = "OS_ALERTS" not in hset
        allow_nar = "OS_NARRATIVES" not in hset
        allow_claims = "OS_CLAIMS" not in hset
        allow_ads = "OS_ADS" not in hset
        allow_schemes = "OS_SCHEMES" not in hset

        alerts_res = (await engine.get_alerts(user_email=user["email"], refresh=False)) if allow_alerts else {"unread_count": 0, "total": 0, "alerts": []}
        nar_res = engine.get_narratives(days=7, page=1, page_size=5) if allow_nar else {"total": 0, "narratives": []}
        claims_res = engine.get_claims(page=1, page_size=5) if allow_claims else {"counts": {}}
        ads_res = engine.get_political_ads(page=1, page_size=5) if allow_ads else {"total": 0}
        schemes_res = engine.get_schemes_intelligence() if allow_schemes else {"total_schemes_tracked": 0}

        return {
            "ok": True,
            "unread_alerts": alerts_res["unread_count"] if allow_alerts else 0,
            "active_alerts_total": alerts_res["total"] if allow_alerts else 0,
            "narratives_count": nar_res["total"] if allow_nar else 0,
            "claims_counts": claims_res["counts"] if allow_claims else {},
            "ads_archived": ads_res["total"] if allow_ads else 0,
            "schemes_tracked": schemes_res["total_schemes_tracked"] if allow_schemes else 0,
            "top_narratives": (nar_res["narratives"][:4] if allow_nar else []),
            "top_alerts": (alerts_res["alerts"][:4] if allow_alerts else []),
            "hidden_modules": sorted(k for k in hset if k == OS_HUB_KEY or k.startswith("OS_")),
            "store_stats": engine.store.stats() if user.get("is_admin") else {"status": "healthy"},
        }

    @router.get("/narratives")
    async def os_narratives(
        district: str = Query(default=""),
        category: str = Query(default=""),
        sentiment: str = Query(default=""),
        q: str = Query(default=""),
        days: int = Query(default=7, ge=1, le=90),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=20, ge=5, le=60),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_NARRATIVES")
        ck = f"m1:{district.lower()}:{category.lower()}:{sentiment.lower()}:{q.strip().lower()[:60]}:{days}:{page}:{page_size}"
        cached = engine.shared_cache_get(ck, ttl_s=45.0)
        if cached is not None:
            return cached
        res = engine.get_narratives(
            district=district, category=category, sentiment=sentiment,
            q=q, days=days, page=page, page_size=page_size,
        )
        engine.shared_cache_set(ck, res)
        return res

    @router.get("/war-room")
    async def os_war_room(
        timeframe: str = Query(default="24h"),
        party: str = Query(default=""),
        leader: str = Query(default=""),
        department: str = Query(default=""),
        district: str = Query(default=""),
        topic: str = Query(default=""),
        source: str = Query(default=""),
        date: str = Query(default=""),
        sentiment: str = Query(default=""),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_WAR_ROOM")
        if timeframe not in ("24h", "7d", "30d", "90d"):
            timeframe = "24h"
        ck = f"m2:{timeframe}:{party}:{leader.lower()}:{department.lower()}:{district.lower()}:{topic.lower()[:40]}:{source}:{date}:{sentiment}"
        cached = engine.shared_cache_get(ck, ttl_s=45.0)
        if cached is not None:
            return cached
        res = await engine.get_war_room(
            timeframe=timeframe, party=party, leader=leader, department=department,
            district=district, topic=topic, source=source, date=date, sentiment=sentiment,
        )
        engine.shared_cache_set(ck, res)
        return res

    @router.get("/early-warning")
    async def os_early_warning(
        include_history: bool = Query(default=True),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_EARLY_WARNING")
        ck = f"m3:{int(include_history)}"
        cached = engine.shared_cache_get(ck, ttl_s=35.0)
        if cached is not None:
            return cached
        res = await engine.compute_early_warnings(include_history=include_history)
        engine.shared_cache_set(ck, res)
        return res

    @router.post("/early-warning/thresholds")
    async def os_update_thresholds(
        req: ThresholdUpdateReq,
        admin: Dict[str, Any] = Depends(require_admin),
    ):
        engine.store.registry["thresholds"].update(req.model_dump())
        engine.store.mark_registry_dirty()
        engine.bump_version()
        await engine.store.save(force=False)
        record_audit(
            admin["email"], "OS_THRESHOLDS",
            f"Updated Early Warning thresholds: min={req.min_mentions}, z_crit={req.zscore_critical}",
            ip=admin["ip"], device=admin["device"], actor_name=admin["name"],
        )
        return {"ok": True, "thresholds": engine.store.registry["thresholds"]}

    @router.get("/influencers")
    async def os_influencers(
        platform: str = Query(default=""),
        topic: str = Query(default=""),
        q: str = Query(default=""),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=25, ge=5, le=80),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_INFLUENCERS")
        ck = f"m4:{platform.upper()}:{topic.lower()[:40]}:{q.strip().lower()[:60]}:{page}:{page_size}"
        cached = engine.shared_cache_get(ck, ttl_s=45.0)
        if cached is not None:
            return cached
        res = engine.get_influencer_network(
            platform=platform, topic=topic, q=q, page=page, page_size=page_size,
        )
        engine.shared_cache_set(ck, res)
        return res

    @router.get("/ads")
    async def os_ads(
        platform: str = Query(default=""),
        advertiser: str = Query(default=""),
        narrative: str = Query(default=""),
        q: str = Query(default=""),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=20, ge=5, le=60),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_ADS")
        ck = f"m5:{platform.lower()}:{advertiser.lower()[:40]}:{narrative.lower()[:40]}:{q.strip().lower()[:60]}:{page}:{page_size}"
        cached = engine.shared_cache_get(ck, ttl_s=45.0)
        if cached is not None:
            return cached
        res = engine.get_political_ads(
            platform=platform, advertiser=advertiser, narrative=narrative,
            q=q, page=page, page_size=page_size,
        )
        engine.shared_cache_set(ck, res)
        return res

    @router.post("/ads/sync")
    async def os_ads_sync(
        force: bool = Query(default=False),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_ADS")
        res = await engine.sync_political_ads(force=bool(force and user.get("is_admin")))
        engine.bump_version()
        return res

    @router.post("/ads/ingest")
    async def os_ads_ingest(
        req: AdIngestReq,
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_ADS")
        try:
            ad = await engine.ingest_custom_ad(
                platform=req.platform, advertiser=req.advertiser, text=req.text,
                image_url=req.image_url, image_b64=req.image_b64, source_url=req.source_url,
                byline=req.byline, district=req.district,
                spend_disclosed=req.spend_disclosed, impressions_disclosed=req.impressions_disclosed,
            )
            record_audit(
                user["email"], "OS_AD_INGEST",
                f"[{req.platform}] {req.advertiser} (OCR={ad.get('ocr_method')}, conf={ad.get('ocr_confidence')})",
                ip=user["ip"], device=user["device"], actor_name=user["name"],
            )
            return {"ok": True, "ad": ad}
        except ValueError as ve:
            raise HTTPException(400, str(ve))

    @router.get("/claims")
    async def os_claims(
        status: str = Query(default=""),
        q: str = Query(default=""),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=20, ge=5, le=60),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_CLAIMS")
        ck = f"m6:{status.upper()}:{q.strip().lower()[:60]}:{page}:{page_size}"
        cached = engine.shared_cache_get(ck, ttl_s=45.0)
        if cached is not None:
            return cached
        res = engine.get_claims(status=status, q=q, page=page, page_size=page_size)
        engine.shared_cache_set(ck, res)
        return res

    @router.post("/claims/verify")
    async def os_verify_claim(
        req: ClaimVerifyReq,
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_CLAIMS")
        quota_consumed = False
        if req.use_ai:
            await consume_ai_quota(user["email"])
            quota_consumed = True
        try:
            cl, used_ai = await engine.verify_claim(
                claim_id=req.claim_id, claim_text=req.claim_text,
                speaker=req.speaker, source_url=req.source_url, use_ai=req.use_ai,
            )
            if quota_consumed and not used_ai:
                await refund_ai_quota(user["email"])
            record_audit(
                user["email"], "OS_FACT_VERIFY",
                f"[{cl.get('status')}] {str(cl.get('claim_text', ''))[:100]}",
                ip=user["ip"], device=user["device"], actor_name=user["name"],
            )
            return {"ok": True, "claim": cl, "used_ai": used_ai}
        except ValueError as ve:
            if quota_consumed:
                await refund_ai_quota(user["email"])
            raise HTTPException(400, str(ve))
        except Exception:
            if quota_consumed:
                await refund_ai_quota(user["email"])
            raise

    @router.get("/schemes")
    async def os_schemes(
        category: str = Query(default=""),
        district: str = Query(default=""),
        department: str = Query(default=""),
        q: str = Query(default=""),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_SCHEMES")
        ck = f"m7:{category.lower()}:{district.lower()}:{department.lower()}:{q.strip().lower()[:60]}"
        cached = engine.shared_cache_get(ck, ttl_s=45.0)
        if cached is not None:
            return cached
        res = engine.get_schemes_intelligence(
            category=category, district=district, department=department, q=q,
        )
        engine.shared_cache_set(ck, res)
        return res

    @router.get("/memory")
    async def os_memory(
        q: str = Query(default=""),
        days: int = Query(default=90, ge=7, le=365),
        ai_brief: bool = Query(default=False),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_MEMORY")
        ck = f"m8:{q.strip().lower()[:60]}:{days}:{int(ai_brief)}"
        cached = engine.shared_cache_get(ck, ttl_s=60.0)
        if cached is not None:
            return cached
        quota_consumed = False
        if ai_brief:
            await consume_ai_quota(user["email"])
            quota_consumed = True
        try:
            res, used_ai = await engine.get_historical_memory(q=q, days=days, generate_ai_brief=ai_brief)
            if quota_consumed and not used_ai:
                await refund_ai_quota(user["email"])
            engine.shared_cache_set(ck, res)
            return res
        except Exception:
            if quota_consumed:
                await refund_ai_quota(user["email"])
            raise

    @router.get("/reliability")
    async def os_reliability(
        q: str = Query(default=""),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=30, ge=5, le=100),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_RELIABILITY")
        ck = f"m9:{q.strip().lower()[:60]}:{page}:{page_size}"
        cached = engine.shared_cache_get(ck, ttl_s=45.0)
        if cached is not None:
            return cached
        res = engine.get_source_reliability_report(q=q, page=page, page_size=page_size)
        engine.shared_cache_set(ck, res)
        return res

    @router.post("/reliability/override")
    async def os_reliability_override(
        req: SourceOverrideReq,
        admin: Dict[str, Any] = Depends(require_admin),
    ):
        try:
            ov = await engine.set_source_override(
                source_key=req.source_key, score=req.score,
                authenticity=req.authenticity, notes=req.notes, admin_email=admin["email"],
            )
            record_audit(
                admin["email"], "OS_SOURCE_REVIEW",
                f"Reviewed {req.source_key} -> {req.score} ({req.authenticity})",
                ip=admin["ip"], device=admin["device"], actor_name=admin["name"],
            )
            return {"ok": True, "override": ov}
        except ValueError as ve:
            raise HTTPException(400, str(ve))

    @router.get("/alerts")
    async def os_alerts(
        level: str = Query(default=""),
        reviewed: str = Query(default=""),
        district: str = Query(default=""),
        refresh: bool = Query(default=False),
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_ALERTS")
        return await engine.get_alerts(
            user_email=user["email"], level=level, reviewed=reviewed,
            district=district, refresh=refresh,
        )

    @router.post("/alerts/run")
    async def os_alerts_run(user: Dict[str, Any] = Depends(require_user)):
        _guard(user, "OS_ALERTS")
        res = await engine.run_autonomous_pipeline(force=bool(user.get("is_admin")))
        engine.bump_version()
        return res

    @router.post("/alerts/review")
    async def os_alerts_review(
        req: AlertReviewReq,
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_ALERTS")
        try:
            al = await engine.review_alert(req.alert_id, req.reviewed, user["email"])
            record_audit(
                user["email"], "OS_ALERT_REVIEW",
                f"Marked alert {req.alert_id} as {'reviewed' if req.reviewed else 'unreviewed'}",
                ip=user["ip"], device=user["device"], actor_name=user["name"],
            )
            return {"ok": True, "alert": al}
        except KeyError:
            raise HTTPException(404, "Alert not found.")

    @router.post("/alerts/brief")
    async def os_alerts_brief(
        req: AlertBriefReq,
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_ALERTS")
        await consume_ai_quota(user["email"])
        try:
            al, used_ai = await engine.generate_alert_brief(req.alert_id)
            if not used_ai:
                await refund_ai_quota(user["email"])
            return {"ok": True, "alert": al, "used_ai": used_ai}
        except KeyError:
            await refund_ai_quota(user["email"])
            raise HTTPException(404, "Alert not found.")
        except Exception:
            await refund_ai_quota(user["email"])
            raise

    @router.post("/alerts/preferences")
    async def os_alerts_prefs(
        req: AlertPrefsReq,
        user: Dict[str, Any] = Depends(require_user),
    ):
        _guard(user, "OS_ALERTS")
        prefs = engine.store.set_user_prefs(user["email"], req.model_dump())
        await engine.store.save(force=False)
        return {"ok": True, "preferences": prefs}

    @router.get("/export.csv")
    async def os_export_csv(
        module: str = Query(default="narratives"),
        user: Dict[str, Any] = Depends(require_user),
    ):
        mod = (module or "narratives").strip().lower()
        mod_key = OS_MODULE_KEYS.get(mod)
        if not mod_key:
            raise HTTPException(400, "Unsupported export module.")
        _guard(user, mod_key)

        buf = io.StringIO()
        w = csv.writer(buf)
        if mod == "narratives":
            data = engine.get_narratives(days=30, page=1, page_size=200)
            w.writerow(["Narrative", "Category", "First Detected", "Total Mentions", "Growth %", "Pos%", "Neg%", "Ads", "Top District", "Source Reliability", "Evidence Confidence", "Data Coverage"])
            for r in data["narratives"]:
                c = r.get("confidence") or {}
                w.writerow([_safe_csv_val(x) for x in [
                    r["name"], r["category"], r["first_detected_ist"], r["total_mentions"], r["growth_rate_pct"],
                    r["sentiment"]["pos_pct"], r["sentiment"]["neg_pct"], r["ads_contributing"],
                    (r["affected_districts"][0]["name"] if r["affected_districts"] else "Statewide"),
                    (c.get("source_reliability") or {}).get("level", ""),
                    (c.get("evidence_confidence") or {}).get("level", ""),
                    (c.get("data_coverage") or {}).get("level", ""),
                ]])
        elif mod == "ads":
            data = engine.get_political_ads(page=1, page_size=300)
            w.writerow(["Platform", "Advertiser", "Narrative", "First Seen", "Last Seen", "OCR Confidence", "Disclosed Spend", "Disclosed Impressions", "Extracted Text", "URL"])
            for r in data["ads"]:
                pd = r.get("platform_disclosed") or {}
                w.writerow([_safe_csv_val(x) for x in [
                    r["platform"], r["advertiser"], r["narrative_category"], r["first_seen_date"], r["last_seen_date"],
                    r["ocr_confidence"], pd.get("spend", ""), pd.get("impressions", ""), r["extracted_text"][:240], r["source_url"],
                ]])
        elif mod == "claims":
            data = engine.get_claims(page=1, page_size=250)
            w.writerow(["Claim", "Speaker", "Status", "Repeat Count", "First Date", "Explanation", "Source URL"])
            for r in data["claims"]:
                w.writerow([_safe_csv_val(x) for x in [
                    r["claim_text"], r["speaker"], r["status"], r["repeat_count"],
                    (r.get("dates") or [""])[0], r.get("ai_explanation", "")[:240], r.get("source_url", ""),
                ]])
        elif mod == "schemes":
            data = engine.get_schemes_intelligence()
            w.writerow(["Scheme", "Category", "Department", "Total Mentions", "Pos%", "Neg%", "Official Updates", "Complaints", "Gap Analysis"])
            for r in data["schemes"]:
                w.writerow([_safe_csv_val(x) for x in [
                    r["name"], r["category"], r["department"], r["total_mentions"], r["pos_pct"], r["neg_pct"],
                    r["official_announcements"], r["public_complaints"], r["announcement_vs_public_gap"],
                ]])
        elif mod == "alerts":
            data = await engine.get_alerts(user_email=user["email"], refresh=False)
            w.writerow(["Level", "Topic", "District", "First Detected", "Mentions", "Velocity", "Reviewed", "What Happened"])
            for r in data["alerts"]:
                w.writerow([_safe_csv_val(x) for x in [
                    r["level"], r["topic"], r["district"], r["first_detected_ist"], r["mentions_count"],
                    r["spread_velocity"], "YES" if r.get("reviewed") else "NO", r["what_happened"][:240],
                ]])
        elif mod == "influencers":
            data = engine.get_influencer_network(page=1, page_size=300)
            w.writerow(["Account", "Handle", "Platform", "Voice", "Mentions", "Engagement", "Reliability Grade", "Top Topic"])
            for r in data["accounts"]:
                w.writerow([_safe_csv_val(x) for x in [
                    r["account_name"], r["handle"], r["platform"], r["voice"], r["mention_frequency"],
                    r["public_engagement"]["total"], (r.get("source_reliability") or {}).get("grade", ""),
                    (r["topic_associations"][0]["topic"] if r["topic_associations"] else ""),
                ]])
        else:
            raise HTTPException(400, "Unsupported export module.")

        record_audit(user["email"], "EXPORT", f"Intel OS CSV export: {mod}", ip=user["ip"], device=user["device"], actor_name=user["name"])
        return Response(
            content="\ufeff" + buf.getvalue(),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="CIU_OS_{mod}.csv"'},
        )

    return router
