import contextlib
import io
import json
import os
import tempfile
import unittest
from token_bucket_tpot_slo_shaper import ShaperError, SloTier, TpotSloShaper
from token_bucket_tpot_slo_shaper.cli import main


class TestTokenBucketTpotSloShaper(unittest.TestCase):
    def test_realtime_ttft_prioritized_over_batch_backlog(self):
        shaper = TpotSloShaper()
        shaper.open_stream("batch-1", "t-bulk", "batch", now_ms=0.0, initial_tokens=50)
        shaper.open_stream("rt-1", "t-vip", "realtime", now_ms=50.0, initial_tokens=5)
        tick = shaper.step(now_ms=60.0, global_token_budget=1)
        self.assertEqual(tick.emitted_by_stream, {"rt-1": 1})
        self.assertTrue(shaper.get_stream_snapshot("rt-1").ttft_slo_met)

    def test_token_bucket_refills_and_throttles_bursty_tenant(self):
        shaper = TpotSloShaper(register_default_tiers=False)
        shaper.register_tier(SloTier("capped", target_tpot_ms=20.0, ttft_slo_ms=200.0, bucket_capacity_tokens=2.0, refill_tokens_per_sec=10.0))
        shaper.open_stream("s1", "t1", "capped", now_ms=0.0, initial_tokens=10)
        t0 = shaper.step(now_ms=0.0, global_token_budget=10)
        self.assertEqual(t0.total_emitted, 1)  # 1 token emitted at t=0, bucket=1.0
        t1 = shaper.step(now_ms=20.0, global_token_budget=10)
        self.assertEqual(t1.total_emitted, 1)  # 1 token emitted at t=20, bucket=0.2
        t2 = shaper.step(now_ms=40.0, global_token_budget=10)
        self.assertEqual(t2.total_emitted, 0)  # bucket=0.4 < 0.5, throttled!
        t3 = shaper.step(now_ms=110.0, global_token_budget=10)
        self.assertEqual(t3.total_emitted, 1)  # refilled to 1.1 -> emits 1 token

    def test_drr_fairness_gives_non_starving_share_across_concurrent_streams(self):
        shaper = TpotSloShaper()
        shaper.open_stream("a", "ta", "interactive", now_ms=0.0, initial_tokens=20)
        shaper.open_stream("b", "tb", "interactive", now_ms=0.0, initial_tokens=20)
        for i in range(10):
            shaper.step(now_ms=i * 50.0, global_token_budget=2)
        snap_a = shaper.get_stream_snapshot("a")
        snap_b = shaper.get_stream_snapshot("b")
        self.assertEqual(snap_a.emitted_tokens, snap_b.emitted_tokens)
        self.assertEqual(snap_a.emitted_tokens, 10)

    def test_enqueue_and_close_stream_lifecycle(self):
        shaper = TpotSloShaper()
        shaper.open_stream("s1", "t1", "realtime", now_ms=0.0, initial_tokens=2)
        shaper.enqueue_tokens("s1", 3)
        tick = shaper.step(now_ms=10.0, global_token_budget=5)
        self.assertEqual(tick.total_emitted, 1)
        tick2 = shaper.step(now_ms=40.0, global_token_budget=5)
        self.assertEqual(tick2.total_emitted, 1)
        shaper.close_stream("s1")
        with self.assertRaises(ShaperError):
            shaper.enqueue_tokens("s1", 1)

    def test_validation_and_clock_monotonicity(self):
        shaper = TpotSloShaper()
        with self.assertRaises(ShaperError):
            SloTier("", 20.0, 100.0, 10.0, 10.0)
        with self.assertRaises(ShaperError):
            shaper.open_stream("s1", "t1", "missing-tier", now_ms=0.0)
        shaper.open_stream("s1", "t1", "realtime", now_ms=10.0, initial_tokens=2)
        shaper.step(now_ms=20.0, global_token_budget=1)
        with self.assertRaises(ShaperError):
            shaper.step(now_ms=15.0, global_token_budget=1)

    def test_cli_demo_and_file_mode(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            self.assertEqual(main([]), 0)
        out = json.loads(buf.getvalue())
        self.assertGreater(out["totalTokensEmitted"], 0)
        self.assertEqual(out["totalStreams"], 3)

        payload = {
            "streams": [{"stream_id": "x1", "tenant_id": "tx", "tier_name": "realtime", "created_ms": 0, "initial_tokens": 3}],
            "ticks": [{"now_ms": 10, "budget": 4}, {"now_ms": 40, "budget": 4}, {"now_ms": 70, "budget": 4}],
        }
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as fh:
            json.dump(payload, fh)
            path = fh.name
        try:
            buf2 = io.StringIO()
            with contextlib.redirect_stdout(buf2):
                self.assertEqual(main(["--input", path]), 0)
            self.assertEqual(json.loads(buf2.getvalue())["totalTokensEmitted"], 3)
        finally:
            os.remove(path)
