"""Multi-tenant LLM SSE token rate shaper with TTFT/TPOT SLO pacing and deficit round-robin."""
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional, Tuple


class ShaperError(ValueError):
    """Raised on invalid tier definitions, duplicate streams, or negative clocks."""


@dataclass(frozen=True)
class SloTier:
    """Service-level objective and token-bucket rate parameters for a tenant tier."""
    tier_name: str
    target_tpot_ms: float
    ttft_slo_ms: float
    bucket_capacity_tokens: float
    refill_tokens_per_sec: float
    drr_quantum: float = 1.0
    priority_rank: int = 1  # lower number = higher priority

    def __post_init__(self) -> None:
        if not self.tier_name:
            raise ShaperError("tier_name must be non-empty")
        if self.target_tpot_ms <= 0.0 or self.ttft_slo_ms <= 0.0:
            raise ShaperError("target_tpot_ms and ttft_slo_ms must be positive")
        if self.bucket_capacity_tokens <= 0.0 or self.refill_tokens_per_sec <= 0.0:
            raise ShaperError("bucket_capacity_tokens and refill_tokens_per_sec must be positive")
        if self.drr_quantum <= 0.0:
            raise ShaperError("drr_quantum must be positive")


@dataclass
class _TenantBucket:
    tenant_id: str
    tier_name: str
    tokens: float
    last_refill_ms: float


@dataclass
class _StreamState:
    stream_id: str
    tenant_id: str
    tier_name: str
    created_ms: float
    pending_tokens: int = 0
    emitted_tokens: int = 0
    first_token_ms: Optional[float] = None
    last_emit_ms: Optional[float] = None
    deficit: float = 0.0
    closed: bool = False
    inter_token_latencies_ms: List[float] = field(default_factory=list)
    tpot_slo_misses: int = 0


@dataclass(frozen=True)
class StreamSnapshot:
    """Current SLO and queue state for an individual SSE stream."""
    stream_id: str
    tenant_id: str
    tier_name: str
    pending_tokens: int
    emitted_tokens: int
    ttft_ms: Optional[float]
    ttft_slo_met: Optional[bool]
    mean_tpot_ms: float
    tpot_slo_misses: int


@dataclass(frozen=True)
class ShapingTick:
    """Emission decision for one shaper scheduling tick."""
    now_ms: float
    global_token_budget: int
    total_emitted: int
    emitted_by_stream: Dict[str, int]
    slo_urgent_emits: int
    drr_fair_emits: int
    remaining_pending_tokens: int


@dataclass(frozen=True)
class ShaperMetrics:
    """Aggregate TTFT, TPOT jitter, and fairness metrics across all streams."""
    total_streams: int
    active_streams: int
    total_tokens_emitted: int
    ttft_compliance_rate: float
    tpot_compliance_rate: float
    p95_tpot_ms: float
    emitted_by_tenant: Dict[str, int]


def _default_tiers() -> List[SloTier]:
    return [
        SloTier("realtime", target_tpot_ms=25.0, ttft_slo_ms=150.0, bucket_capacity_tokens=60.0, refill_tokens_per_sec=45.0, drr_quantum=2.0, priority_rank=0),
        SloTier("interactive", target_tpot_ms=45.0, ttft_slo_ms=350.0, bucket_capacity_tokens=40.0, refill_tokens_per_sec=25.0, drr_quantum=1.5, priority_rank=1),
        SloTier("batch", target_tpot_ms=120.0, ttft_slo_ms=2000.0, bucket_capacity_tokens=20.0, refill_tokens_per_sec=10.0, drr_quantum=1.0, priority_rank=2),
    ]


class TpotSloShaper:
    """Multi-tenant SSE token shaper combining token buckets, TPOT pacing, and DRR."""

    def __init__(self, register_default_tiers: bool = True) -> None:
        self._tiers: Dict[str, SloTier] = {}
        if register_default_tiers:
            for t in _default_tiers():
                self._tiers[t.tier_name] = t
        self._buckets: Dict[Tuple[str, str], _TenantBucket] = {}
        self._streams: Dict[str, _StreamState] = {}
        self._rr_queue: Deque[str] = deque()
        self._last_clock_ms = 0.0
        self._total_emitted = 0

    def register_tier(self, tier: SloTier) -> None:
        self._tiers[tier.tier_name] = tier

    def _get_or_init_bucket(self, tenant_id: str, tier_name: str, now_ms: float) -> _TenantBucket:
        if tier_name not in self._tiers:
            raise ShaperError(f"Unknown SLO tier: {tier_name}")
        key = (tenant_id, tier_name)
        bucket = self._buckets.get(key)
        if bucket is None:
            tier = self._tiers[tier_name]
            bucket = _TenantBucket(
                tenant_id=tenant_id,
                tier_name=tier_name,
                tokens=tier.bucket_capacity_tokens,
                last_refill_ms=now_ms,
            )
            self._buckets[key] = bucket
        return bucket

    def _refill_all_buckets(self, now_ms: float) -> None:
        for (_, tier_name), bucket in self._buckets.items():
            elapsed_ms = max(0.0, now_ms - bucket.last_refill_ms)
            if elapsed_ms > 0.0:
                tier = self._tiers[tier_name]
                added = (elapsed_ms / 1000.0) * tier.refill_tokens_per_sec
                bucket.tokens = min(tier.bucket_capacity_tokens, bucket.tokens + added)
                bucket.last_refill_ms = now_ms

    def open_stream(
        self,
        stream_id: str,
        tenant_id: str,
        tier_name: str,
        now_ms: float,
        initial_tokens: int = 0,
    ) -> None:
        if not stream_id or not tenant_id:
            raise ShaperError("stream_id and tenant_id must be non-empty")
        if stream_id in self._streams:
            raise ShaperError(f"Duplicate stream_id: {stream_id}")
        if now_ms < 0.0 or initial_tokens < 0:
            raise ShaperError("now_ms and initial_tokens must be non-negative")
        self._get_or_init_bucket(tenant_id, tier_name, now_ms)
        self._streams[stream_id] = _StreamState(
            stream_id=stream_id,
            tenant_id=tenant_id,
            tier_name=tier_name,
            created_ms=now_ms,
            pending_tokens=initial_tokens,
        )
        self._rr_queue.append(stream_id)

    def enqueue_tokens(self, stream_id: str, count: int) -> None:
        if count < 0:
            raise ShaperError("count must be non-negative")
        stream = self._streams.get(stream_id)
        if stream is None:
            raise ShaperError(f"Unknown stream_id: {stream_id}")
        if stream.closed:
            raise ShaperError(f"Stream '{stream_id}' is already closed")
        stream.pending_tokens += count

    def close_stream(self, stream_id: str) -> None:
        stream = self._streams.get(stream_id)
        if stream is None:
            raise ShaperError(f"Unknown stream_id: {stream_id}")
        stream.closed = True

    def _emit_one(self, stream: _StreamState, now_ms: float, emitted: Dict[str, int]) -> None:
        tier = self._tiers[stream.tier_name]
        if stream.first_token_ms is None:
            stream.first_token_ms = now_ms
        elif stream.last_emit_ms is not None:
            itl = max(0.0, now_ms - stream.last_emit_ms)
            stream.inter_token_latencies_ms.append(itl)
            if itl > tier.target_tpot_ms * 1.15:
                stream.tpot_slo_misses += 1
        stream.last_emit_ms = now_ms
        stream.pending_tokens -= 1
        stream.emitted_tokens += 1
        self._total_emitted += 1
        emitted[stream.stream_id] = emitted.get(stream.stream_id, 0) + 1

    def _is_due_for_tpot(self, stream: _StreamState, now_ms: float) -> bool:
        tier = self._tiers[stream.tier_name]
        if stream.last_emit_ms is None:
            return True
        return (now_ms - stream.last_emit_ms) >= (tier.target_tpot_ms * 0.8)

    def step(self, now_ms: float, global_token_budget: int) -> ShapingTick:
        """Executes one rate-shaping tick across concurrent SSE streams."""
        if now_ms < self._last_clock_ms:
            raise ShaperError("Clock now_ms cannot move backward")
        if global_token_budget < 0:
            raise ShaperError("global_token_budget must be non-negative")

        self._last_clock_ms = now_ms
        self._refill_all_buckets(now_ms)

        emitted: Dict[str, int] = {}
        remaining = global_token_budget
        urgent_emits = 0
        drr_emits = 0

        # Phase 1: Prioritized TTFT and overdue TPOT protection
        active = [s for s in self._streams.values() if not s.closed and s.pending_tokens > 0]
        urgent_candidates: List[Tuple[int, float, _StreamState]] = []
        for s in active:
            tier = self._tiers[s.tier_name]
            if s.first_token_ms is None:
                slack = tier.ttft_slo_ms - (now_ms - s.created_ms)
                urgent_candidates.append((tier.priority_rank, slack, s))
            elif s.last_emit_ms is not None:
                elapsed = now_ms - s.last_emit_ms
                if elapsed >= tier.target_tpot_ms:
                    slack = tier.target_tpot_ms - elapsed
                    urgent_candidates.append((tier.priority_rank + 10, slack, s))

        urgent_candidates.sort(key=lambda item: (item[0], item[1], item[2].stream_id))
        for _, _, stream in urgent_candidates:
            if remaining <= 0:
                break
            bucket = self._buckets[(stream.tenant_id, stream.tier_name)]
            if bucket.tokens < 0.5:
                continue
            bucket.tokens = max(0.0, bucket.tokens - 1.0)
            self._emit_one(stream, now_ms, emitted)
            remaining -= 1
            urgent_emits += 1

        # Phase 2: Weighted Deficit Round-Robin across streams respecting token buckets & TPOT pacing
        q_len = len(self._rr_queue)
        for _ in range(q_len):
            if remaining <= 0:
                break
            sid = self._rr_queue.popleft()
            stream = self._streams[sid]
            if stream.closed and stream.pending_tokens == 0:
                continue
            self._rr_queue.append(sid)

            if stream.pending_tokens <= 0:
                stream.deficit = 0.0
                continue

            tier = self._tiers[stream.tier_name]
            bucket = self._buckets[(stream.tenant_id, stream.tier_name)]
            if bucket.tokens < 1.0:
                continue
            if not self._is_due_for_tpot(stream, now_ms):
                continue

            stream.deficit = min(tier.drr_quantum * 4.0, stream.deficit + tier.drr_quantum)
            while stream.deficit >= 1.0 and stream.pending_tokens > 0 and bucket.tokens >= 1.0 and remaining > 0:
                bucket.tokens -= 1.0
                stream.deficit -= 1.0
                self._emit_one(stream, now_ms, emitted)
                remaining -= 1
                drr_emits += 1
                # Pace interactive/realtime to 1 token per TPOT tick when backlog exists
                if len(active) > 1:
                    break

        rem_pending = sum(s.pending_tokens for s in self._streams.values() if not s.closed)
        return ShapingTick(
            now_ms=round(now_ms, 3),
            global_token_budget=global_token_budget,
            total_emitted=urgent_emits + drr_emits,
            emitted_by_stream=emitted,
            slo_urgent_emits=urgent_emits,
            drr_fair_emits=drr_emits,
            remaining_pending_tokens=rem_pending,
        )

    def get_stream_snapshot(self, stream_id: str) -> StreamSnapshot:
        s = self._streams.get(stream_id)
        if s is None:
            raise ShaperError(f"Unknown stream_id: {stream_id}")
        tier = self._tiers[s.tier_name]
        ttft = (s.first_token_ms - s.created_ms) if s.first_token_ms is not None else None
        ttft_ok = (ttft <= tier.ttft_slo_ms) if ttft is not None else None
        mean_tpot = (
            sum(s.inter_token_latencies_ms) / len(s.inter_token_latencies_ms)
            if s.inter_token_latencies_ms
            else 0.0
        )
        return StreamSnapshot(
            stream_id=s.stream_id,
            tenant_id=s.tenant_id,
            tier_name=s.tier_name,
            pending_tokens=s.pending_tokens,
            emitted_tokens=s.emitted_tokens,
            ttft_ms=round(ttft, 3) if ttft is not None else None,
            ttft_slo_met=ttft_ok,
            mean_tpot_ms=round(mean_tpot, 3),
            tpot_slo_misses=s.tpot_slo_misses,
        )

    def get_metrics(self) -> ShaperMetrics:
        streams = list(self._streams.values())
        ttfts = [self.get_stream_snapshot(s.stream_id).ttft_slo_met for s in streams]
        ttft_evals = [x for x in ttfts if x is not None]
        ttft_rate = (sum(1 for x in ttft_evals if x) / len(ttft_evals)) if ttft_evals else 1.0

        all_itls = [lat for s in streams for lat in s.inter_token_latencies_ms]
        all_misses = sum(s.tpot_slo_misses for s in streams)
        tpot_rate = (1.0 - (all_misses / len(all_itls))) if all_itls else 1.0

        p95 = 0.0
        if all_itls:
            sorted_itls = sorted(all_itls)
            idx = min(len(sorted_itls) - 1, int(0.95 * (len(sorted_itls) - 1)))
            p95 = sorted_itls[idx]

        by_tenant: Dict[str, int] = {}
        for s in streams:
            by_tenant[s.tenant_id] = by_tenant.get(s.tenant_id, 0) + s.emitted_tokens

        active_count = sum(1 for s in streams if not s.closed and s.pending_tokens > 0)
        return ShaperMetrics(
            total_streams=len(streams),
            active_streams=active_count,
            total_tokens_emitted=self._total_emitted,
            ttft_compliance_rate=round(ttft_rate, 4),
            tpot_compliance_rate=round(tpot_rate, 4),
            p95_tpot_ms=round(p95, 3),
            emitted_by_tenant=by_tenant,
        )
