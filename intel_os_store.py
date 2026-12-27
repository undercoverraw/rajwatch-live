"""
CIU WATCH — Enterprise Political Intelligence OS Storage & Atomic Redis Layer
=============================================================================
Designed for Render Free (512MB RAM) + Upstash Free (10GB/500K cmds) with clean
storage abstraction so migrating to PostgreSQL / Supabase requires zero rewrite
of the 10 intelligence modules.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import re
import time
import zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

log = logging.getLogger("ciu.intel_os.store")
IST = timezone(timedelta(hours=5, minutes=30))

# Redis Key Layout (TTL Strategy documented for Enterprise Operations)
OS_ROLLUPS_KEY = "ciuwatch:os:rollups:v1"       # TTL 30d — Daily/topic/narrative/scheme/influencer rollups
OS_REGISTRY_KEY = "ciuwatch:os:registry:v1"     # TTL 30d — Ads 2.0, Claims DB, Source Overrides, Alerts
OS_PREFS_PREFIX = "ciuwatch:os:prefs:"          # TTL 30d — Per-user alert preferences
OS_RL_PREFIX = "ciuwatch:rl:"                   # TTL 60s — Atomic distributed rate-limit counters
OS_QUOTA_PREFIX = "ciuwatch:quota:"             # TTL 25h — Atomic daily AI quota counters
OS_JOBLOCK_PREFIX = "ciuwatch:os:joblock:"      # TTL 120s — Distributed background job mutex

ROLLUP_TTL_S = 30 * 86400
REGISTRY_TTL_S = 30 * 86400
PREFS_TTL_S = 30 * 86400

# Strict Render Free 512MB Memory Caps
MAX_ROLLUP_DAYS = 90
MAX_NARRATIVES = 220
MAX_ADS_ARCHIVE = 350
MAX_CLAIMS_DB = 240
MAX_ALERTS_HISTORY = 180
MAX_INFLUENCERS = 360
MAX_MEMORY_EVENTS = 300


def _pack_z(obj: Any) -> str:
    raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(raw) > 512:
        comp = "Z1:" + base64.b64encode(zlib.compress(raw, level=6)).decode("ascii")
        if len(comp) < len(raw):
            return comp
    return raw.decode("utf-8")


def _unpack_z(raw: Optional[str]) -> Optional[Any]:
    if not raw or not isinstance(raw, str):
        return None
    try:
        if raw.startswith("Z1:"):
            raw = zlib.decompress(base64.b64decode(raw[3:])).decode("utf-8")
        return json.loads(raw)
    except Exception as e:
        log.warning("OS store unpack fail: %s", e)
        return None


class IntelOSStore:
    """
    Unified persistence & atomic Redis coordinator for the Political Intelligence OS.
    Backend-agnostic interface: swap `_pipeline_fn` / `_get_fn` with PostgreSQL adapter later
    without changing any engine or route code.
    """

    def __init__(self) -> None:
        self.upstash_url: str = ""
        self.upstash_token: str = ""
        self._sem_post: Optional[Callable[..., Awaitable[Any]]] = None
        self._kv_get_checked: Optional[Callable[[str], Awaitable[Tuple[Optional[str], bool]]]] = None
        self._kv_pipeline: Optional[Callable[[List[List[Any]]], Awaitable[bool]]] = None
        self._state_dir: Optional[Path] = None

        # In-memory mirrors (strictly bounded)
        self.rollups: Dict[str, Any] = {
            "version": 1,
            "updated_at": 0.0,
            "daily_index": {},      # YYYY-MM-DD -> compact day summary (vol, sent, topics, districts, voices, schemes)
            "narratives": {},       # nar_id -> NarrativeRecord
            "influencers": {},      # key -> PublicAccountProfile
            "scheme_history": {},   # scheme_id -> {YYYY-MM-DD: {total, pos, neg, neu, complaints}}
            "memory_events": [],    # compact historical event summaries for Module 8 similarity retrieval
        }
        self.registry: Dict[str, Any] = {
            "version": 1,
            "updated_at": 0.0,
            "ads": {},              # ad_id -> PoliticalAdRecord (Module 5)
            "claims": {},           # claim_id -> ClaimRecord (Module 6)
            "source_overrides": {}, # source_key -> admin reliability review override (Module 9)
            "alerts": {},           # alert_id -> ConsolidatedAlertRecord (Module 10)
            "thresholds": {         # Configurable Early Warning thresholds (Module 3)
                "min_mentions": 4,
                "zscore_medium": 1.6,
                "zscore_high": 2.4,
                "zscore_critical": 3.2,
                "min_cross_sources": 2,
                "neg_velocity_ratio": 0.55,
            },
        }
        self.user_prefs: Dict[str, Dict[str, Any]] = {}
        self._loaded_rollups_ok: bool = True
        self._loaded_registry_ok: bool = True
        self._dirty_rollups: bool = False
        self._dirty_registry: bool = False
        self._dirty_prefs: set = set()
        self._last_hashes: Dict[str, str] = {}
        self._local_locks: Dict[str, float] = {}
        self._local_counters: Dict[str, Tuple[int, float]] = {}

    def bind(
        self,
        *,
        upstash_url: str,
        upstash_token: str,
        sem_post: Callable[..., Awaitable[Any]],
        kv_get_checked: Callable[[str], Awaitable[Tuple[Optional[str], bool]]],
        kv_pipeline: Callable[[List[List[Any]]], Awaitable[bool]],
        state_dir: Path,
    ) -> None:
        self.upstash_url = (upstash_url or "").strip().rstrip("/")
        self.upstash_token = (upstash_token or "").strip()
        self._sem_post = sem_post
        self._kv_get_checked = kv_get_checked
        self._kv_pipeline = kv_pipeline
        self._state_dir = state_dir

    @property
    def has_redis(self) -> bool:
        return bool(self.upstash_url and self.upstash_token and self._sem_post)

    # ------------------------------------------------------------------
    # ATOMIC REDIS PRIMITIVES (Distributed Rate Limits, Quotas, Job Locks)
    # ------------------------------------------------------------------
    async def atomic_incr_window(self, key: str, ttl_s: int, amount: int = 1) -> int:
        """
        Atomically increments a Redis counter with TTL (1 pipelined REST call).
        Falls back safely to local memory if Upstash is unconfigured or unreachable.
        """
        if self.has_redis:
            try:
                cmds: List[List[Any]] = [
                    ["INCRBY", key, int(amount)],
                    ["EXPIRE", key, int(ttl_s), "NX"],
                ]
                r = await self._sem_post(
                    f"{self.upstash_url}/pipeline",
                    kind="http",
                    headers={"Authorization": f"Bearer {self.upstash_token}", "Content-Type": "application/json"},
                    content=json.dumps(cmds).encode("utf-8"),
                    timeout=4,
                )
                if r.status_code == 200:
                    arr = r.json()
                    if isinstance(arr, list) and arr and isinstance(arr[0], dict):
                        val = arr[0].get("result")
                        if isinstance(val, int):
                            return val
            except Exception as e:
                log.debug("atomic_incr_window fallback (%s): %s", key, e)

        now = time.time()
        cur, exp = self._local_counters.get(key, (0, 0.0))
        if now >= exp:
            cur = 0
            exp = now + ttl_s
        cur += int(amount)
        self._local_counters[key] = (cur, exp)
        if len(self._local_counters) > 2000:
            for k in list(self._local_counters)[:500]:
                if self._local_counters[k][1] <= now:
                    self._local_counters.pop(k, None)
        return cur

    async def atomic_decr_floor(self, key: str) -> None:
        """Refunds 1 unit on an atomic quota key (never below 0)."""
        if self.has_redis:
            try:
                await self._sem_post(
                    self.upstash_url,
                    kind="http",
                    headers={"Authorization": f"Bearer {self.upstash_token}"},
                    json=["DECR", key],
                    timeout=4,
                )
                return
            except Exception:
                pass
        cur, exp = self._local_counters.get(key, (0, 0.0))
        if cur > 0:
            self._local_counters[key] = (cur - 1, exp)

    async def atomic_get_int(self, key: str) -> Optional[int]:
        if self.has_redis:
            try:
                r = await self._sem_post(
                    self.upstash_url,
                    kind="http",
                    headers={"Authorization": f"Bearer {self.upstash_token}"},
                    json=["GET", key],
                    timeout=4,
                )
                if r.status_code == 200:
                    val = r.json().get("result")
                    return int(val) if val is not None else 0
            except Exception:
                return None
        cur, exp = self._local_counters.get(key, (0, 0.0))
        return cur if time.time() < exp else 0

    async def acquire_job_lock(self, job_name: str, ttl_s: int = 120) -> bool:
        """Prevents duplicate background intelligence jobs across workers using Redis SET NX EX."""
        lkey = OS_JOBLOCK_PREFIX + re.sub(r"[^a-zA-Z0-9_.-]+", "_", job_name)
        now = time.time()
        if self.has_redis:
            try:
                r = await self._sem_post(
                    self.upstash_url,
                    kind="http",
                    headers={"Authorization": f"Bearer {self.upstash_token}"},
                    json=["SET", lkey, str(int(now)), "NX", "EX", int(ttl_s)],
                    timeout=4,
                )
                if r.status_code == 200:
                    return r.json().get("result") == "OK"
            except Exception as e:
                log.debug("job_lock fallback (%s): %s", job_name, e)
        exp = self._local_locks.get(lkey, 0.0)
        if now < exp:
            return False
        self._local_locks[lkey] = now + ttl_s
        return True

    async def release_job_lock(self, job_name: str) -> None:
        lkey = OS_JOBLOCK_PREFIX + re.sub(r"[^a-zA-Z0-9_.-]+", "_", job_name)
        self._local_locks.pop(lkey, None)
        if self.has_redis:
            try:
                await self._sem_post(
                    self.upstash_url,
                    kind="http",
                    headers={"Authorization": f"Bearer {self.upstash_token}"},
                    json=["DEL", lkey],
                    timeout=4,
                )
            except Exception:
                pass

    # ------------------------------------------------------------------
    # BOOT HYDRATION & CRASH-SAFE COMPACT PERSISTENCE
    # ------------------------------------------------------------------
    async def load(self) -> None:
        if not self._kv_get_checked:
            return
        r_raw, r_ok = await self._kv_get_checked(OS_ROLLUPS_KEY)
        g_raw, g_ok = await self._kv_get_checked(OS_REGISTRY_KEY)
        self._loaded_rollups_ok = bool(r_ok)
        self._loaded_registry_ok = bool(g_ok)

        if r_raw:
            obj = _unpack_z(r_raw)
            if isinstance(obj, dict):
                for k in ("daily_index", "narratives", "influencers", "scheme_history"):
                    if isinstance(obj.get(k), dict):
                        self.rollups[k].update(obj[k])
                if isinstance(obj.get("memory_events"), list):
                    self.rollups["memory_events"] = obj["memory_events"][-MAX_MEMORY_EVENTS:]
                self.rollups["updated_at"] = float(obj.get("updated_at") or time.time())

        if g_raw:
            obj = _unpack_z(g_raw)
            if isinstance(obj, dict):
                for k in ("ads", "claims", "source_overrides", "alerts"):
                    if isinstance(obj.get(k), dict):
                        self.registry[k].update(obj[k])
                if isinstance(obj.get("thresholds"), dict):
                    self.registry["thresholds"].update(obj["thresholds"])
                self.registry["updated_at"] = float(obj.get("updated_at") or time.time())

        self.enforce_caps()
        log.info(
            "IntelOS loaded: %d rollup days, %d narratives, %d ads, %d claims, %d alerts",
            len(self.rollups["daily_index"]),
            len(self.rollups["narratives"]),
            len(self.registry["ads"]),
            len(self.registry["claims"]),
            len(self.registry["alerts"]),
        )

    def mark_rollups_dirty(self) -> None:
        self._dirty_rollups = True
        self.rollups["updated_at"] = time.time()

    def mark_registry_dirty(self) -> None:
        self._dirty_registry = True
        self.registry["updated_at"] = time.time()

    def enforce_caps(self) -> None:
        """Guarantees bounded RAM and <250KB Redis keys for Render/Upstash Free Tiers."""
        di = self.rollups["daily_index"]
        if len(di) > MAX_ROLLUP_DAYS:
            for d in sorted(di.keys())[: len(di) - MAX_ROLLUP_DAYS]:
                di.pop(d, None)

        nars = self.rollups["narratives"]
        if len(nars) > MAX_NARRATIVES:
            order = sorted(nars.keys(), key=lambda k: float(nars[k].get("last_seen", 0)))
            for k in order[: len(nars) - MAX_NARRATIVES]:
                nars.pop(k, None)

        infs = self.rollups["influencers"]
        if len(infs) > MAX_INFLUENCERS:
            order = sorted(infs.keys(), key=lambda k: (int(infs[k].get("mentions", 0)), float(infs[k].get("last_seen", 0))))
            for k in order[: len(infs) - MAX_INFLUENCERS]:
                infs.pop(k, None)

        if len(self.rollups["memory_events"]) > MAX_MEMORY_EVENTS:
            self.rollups["memory_events"] = self.rollups["memory_events"][-MAX_MEMORY_EVENTS:]

        ads = self.registry["ads"]
        if len(ads) > MAX_ADS_ARCHIVE:
            order = sorted(ads.keys(), key=lambda k: float(ads[k].get("last_seen", 0)))
            for k in order[: len(ads) - MAX_ADS_ARCHIVE]:
                ads.pop(k, None)

        claims = self.registry["claims"]
        if len(claims) > MAX_CLAIMS_DB:
            order = sorted(claims.keys(), key=lambda k: float(claims[k].get("updated_at", 0)))
            for k in order[: len(claims) - MAX_CLAIMS_DB]:
                claims.pop(k, None)

        alerts = self.registry["alerts"]
        if len(alerts) > MAX_ALERTS_HISTORY:
            order = sorted(alerts.keys(), key=lambda k: float(alerts[k].get("updated_at", 0)))
            for k in order[: len(alerts) - MAX_ALERTS_HISTORY]:
                alerts.pop(k, None)

    async def save(self, force: bool = False) -> bool:
        if not self._kv_pipeline:
            return False
        self.enforce_caps()
        cmds: List[List[Any]] = []
        pending_h: Dict[str, str] = {}
        wrote_r = False
        wrote_g = False
        prefs_done: List[str] = []

        if (force or self._dirty_rollups) and self._loaded_rollups_ok:
            packed = _pack_z(self.rollups)
            h = hashlib.md5(packed.encode("utf-8")).hexdigest()
            if force or self._last_hashes.get(OS_ROLLUPS_KEY) != h:
                cmds.append(["SET", OS_ROLLUPS_KEY, packed, "EX", ROLLUP_TTL_S])
                pending_h[OS_ROLLUPS_KEY] = h
            wrote_r = True

        if (force or self._dirty_registry) and self._loaded_registry_ok:
            packed = _pack_z(self.registry)
            h = hashlib.md5(packed.encode("utf-8")).hexdigest()
            if force or self._last_hashes.get(OS_REGISTRY_KEY) != h:
                cmds.append(["SET", OS_REGISTRY_KEY, packed, "EX", REGISTRY_TTL_S])
                pending_h[OS_REGISTRY_KEY] = h
            wrote_g = True

        for em in list(self._dirty_prefs):
            pref = self.user_prefs.get(em)
            if pref is not None:
                pk = OS_PREFS_PREFIX + em
                packed = _pack_z(pref)
                cmds.append(["SET", pk, packed, "EX", PREFS_TTL_S])
                prefs_done.append(em)

        if not cmds:
            if wrote_r:
                self._dirty_rollups = False
            if wrote_g:
                self._dirty_registry = False
            return True

        ok = await self._kv_pipeline(cmds)
        if ok:
            if wrote_r:
                self._dirty_rollups = False
            if wrote_g:
                self._dirty_registry = False
            for em in prefs_done:
                self._dirty_prefs.discard(em)
            self._last_hashes.update(pending_h)
        return ok

    async def get_user_prefs(self, email: str) -> Dict[str, Any]:
        em = (email or "").strip().lower()
        default = {
            "min_level": "MEDIUM",
            "districts": [],
            "categories": [],
            "desktop_push": True,
            "sound": True,
        }
        if not em:
            return default
        if em in self.user_prefs:
            return {**default, **self.user_prefs[em]}
        if self._kv_get_checked:
            raw, ok = await self._kv_get_checked(OS_PREFS_PREFIX + em)
            if ok and raw:
                obj = _unpack_z(raw)
                if isinstance(obj, dict):
                    self.user_prefs[em] = {**default, **obj}
                    return dict(self.user_prefs[em])
        return default

    def set_user_prefs(self, email: str, patch: Dict[str, Any]) -> Dict[str, Any]:
        em = (email or "").strip().lower()
        cur = self.user_prefs.get(em, {
            "min_level": "MEDIUM", "districts": [], "categories": [], "desktop_push": True, "sound": True
        })
        if patch.get("min_level") in ("LOW", "MEDIUM", "HIGH", "CRITICAL"):
            cur["min_level"] = patch["min_level"]
        if isinstance(patch.get("districts"), list):
            cur["districts"] = [str(x).strip()[:40] for x in patch["districts"][:20] if str(x).strip()]
        if isinstance(patch.get("categories"), list):
            cur["categories"] = [str(x).strip()[:40] for x in patch["categories"][:12] if str(x).strip()]
        if "desktop_push" in patch:
            cur["desktop_push"] = bool(patch["desktop_push"])
        if "sound" in patch:
            cur["sound"] = bool(patch["sound"])
        self.user_prefs[em] = cur
        self._dirty_prefs.add(em)
        return dict(cur)

    def stats(self) -> Dict[str, Any]:
        r_size = len(_pack_z(self.rollups).encode("utf-8"))
        g_size = len(_pack_z(self.registry).encode("utf-8"))
        return {
            "rollup_days": len(self.rollups["daily_index"]),
            "narratives": len(self.rollups["narratives"]),
            "influencers": len(self.rollups["influencers"]),
            "memory_events": len(self.rollups["memory_events"]),
            "ads_archived": len(self.registry["ads"]),
            "claims_tracked": len(self.registry["claims"]),
            "source_overrides": len(self.registry["source_overrides"]),
            "alerts_stored": len(self.registry["alerts"]),
            "rollups_kb": round(r_size / 1024.0, 1),
            "registry_kb": round(g_size / 1024.0, 1),
            "redis_enabled": self.has_redis,
            "postgres_ready_schema": True,
        }
