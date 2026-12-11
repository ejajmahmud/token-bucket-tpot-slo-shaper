"""CLI for Token Bucket TPOT SLO Shaper."""
import argparse
import json
from typing import List, Optional
from .core import TpotSloShaper


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Simulate multi-tenant LLM TPOT/TTFT token shaping")
    parser.add_argument("--input", help="JSON file with streams and ticks")
    parser.add_argument("--budget-per-tick", type=int, default=4, help="Global tokens per tick")
    args = parser.parse_args(argv)

    shaper = TpotSloShaper()
    if args.input:
        with open(args.input, "r", encoding="utf-8") as fh:
            payload = json.load(fh)
        for s in payload["streams"]:
            shaper.open_stream(
                stream_id=s["stream_id"],
                tenant_id=s["tenant_id"],
                tier_name=s["tier_name"],
                now_ms=float(s.get("created_ms", 0.0)),
                initial_tokens=int(s.get("initial_tokens", 0)),
            )
        ticks = payload["ticks"]
        for t in ticks:
            shaper.step(float(t["now_ms"]), int(t.get("budget", args.budget_per_tick)))
    else:
        shaper.open_stream("rt-user", "tenant-vip", "realtime", now_ms=0.0, initial_tokens=10)
        shaper.open_stream("int-user", "tenant-std", "interactive", now_ms=0.0, initial_tokens=10)
        shaper.open_stream("batch-job", "tenant-bulk", "batch", now_ms=0.0, initial_tokens=20)
        for step_idx in range(10):
            shaper.step(now_ms=step_idx * 30.0, global_token_budget=args.budget_per_tick)

    metrics = shaper.get_metrics()
    print(json.dumps({
        "totalStreams": metrics.total_streams,
        "activeStreams": metrics.active_streams,
        "totalTokensEmitted": metrics.total_tokens_emitted,
        "ttftComplianceRate": metrics.ttft_compliance_rate,
        "tpotComplianceRate": metrics.tpot_compliance_rate,
        "p95TpotMs": metrics.p95_tpot_ms,
        "emittedByTenant": metrics.emitted_by_tenant,
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
