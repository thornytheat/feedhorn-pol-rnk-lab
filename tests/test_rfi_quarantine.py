"""Unit tests for rfi_quarantine burst isolation, physical bounds, and mmWave protection."""

from __future__ import annotations

import unittest

from feedhorn_pol_rnk.band_encoder.contracts import EncodedFeedVector
from feedhorn_pol_rnk.rfi_quarantine import (
    RfiQuarantineService,
    apply_coverage_fallback,
    compute_robust_mad_scale,
    load_quarantine_policy,
)


def _vec(
    cid: str,
    band: str = "C",
    tsys: float | None = 36.0,
    xpol: float | None = 30.0,
    vswr: float | None = 1.2,
    shard: str = "subarray-01",
    is_rare: bool = False,
    weight: float = 1.0,
) -> EncodedFeedVector:
    return EncodedFeedVector(
        candidate_id=cid,
        task_id="OBS-Q-01",
        station_code="ANT-01",
        horn_id=f"FH-{cid}",
        shard_id=shard,
        band_code=band,
        is_mmwave_rare=is_rare,
        encoder_version="band-enc-2026.11",
        raw_features=(0.0,) * 6,
        scaled_features=(0.0,) * 6,
        valid_mask=(True,) * 6,
        sentinel_hits=0,
        extreme_clamped_hits=0,
        base_weight=weight,
        relevance_grade=1.0,
        sys_temp_k_raw=tsys,
        xpol_db_raw=xpol,
        vswr_raw=vswr,
    )


class TestRfiQuarantine(unittest.TestCase):
    def test_load_policy_reads_physical_bounds_config(self) -> None:
        pol = load_quarantine_policy()
        self.assertGreater(pol.quarantine_sys_temp_k, pol.max_sys_temp_k_mmwave)
        self.assertIn("W", pol.rare_mmwave_bands)
        self.assertIn("Q", pol.rare_mmwave_bands)

    def test_hard_rfi_burst_and_vswr_fault_are_quarantined(self) -> None:
        svc = RfiQuarantineService()
        vecs = [
            _vec("C-OK-1", tsys=35.0, xpol=31.0, vswr=1.15, shard="subarray-01"),
            _vec("C-OK-2", tsys=38.0, xpol=30.0, vswr=1.22, shard="subarray-01"),
            _vec("C-BURST", tsys=5200.0, xpol=28.0, vswr=1.25, shard="subarray-02"),
            _vec("C-VSWR", tsys=40.0, xpol=29.0, vswr=8.5, shard="subarray-03"),
            _vec("C-XPOL", tsys=40.0, xpol=3.5, vswr=1.2, shard="subarray-04"),
        ]
        report = svc.evaluate_batch(vecs)
        self.assertEqual(report.effective_weight_for("C-BURST"), 0.0)
        self.assertEqual(report.effective_weight_for("C-VSWR"), 0.0)
        self.assertEqual(report.effective_weight_for("C-XPOL"), 0.0)
        self.assertEqual(report.effective_weight_for("C-OK-1"), 1.0)
        self.assertEqual(report.quarantined_count, 3)

    def test_corrupted_station_shard_isolates_sibling_candidates(self) -> None:
        svc = RfiQuarantineService()
        vecs = [
            _vec("C-GOOD-1", shard="subarray-clean", tsys=34.0),
            _vec("C-GOOD-2", shard="subarray-clean", tsys=36.0),
            _vec("C-BAD-1", shard="subarray-bad", tsys=4800.0),
            _vec("C-BAD-2", shard="subarray-bad", vswr=9.0),
            _vec("C-BAD-SIBLING", shard="subarray-bad", tsys=35.0),
        ]
        report = svc.evaluate_batch(vecs)
        bad_summary = next(s for s in report.shard_summaries if s.shard_id == "subarray-bad")
        self.assertTrue(bad_summary.shard_quarantined)
        self.assertEqual(report.effective_weight_for("C-BAD-SIBLING"), 0.0)
        self.assertEqual(report.effective_weight_for("C-GOOD-1"), 1.0)

    def test_rare_mmwave_high_tsys_task_is_preserved_not_pruned(self) -> None:
        svc = RfiQuarantineService()
        vecs = [
            _vec("C-STD-1", band="L", tsys=28.0),
            _vec("C-STD-2", band="L", tsys=30.0),
            _vec("C-STD-3", band="L", tsys=29.0),
            _vec("C-STD-4", band="L", tsys=31.0),
            _vec("C-W-RARE", band="W", tsys=560.0, xpol=22.0, vswr=1.5, is_rare=True, shard="subarray-mmw"),
        ]
        report = svc.evaluate_batch(vecs)
        dec = next(d for d in report.decisions if d.candidate_id == "C-W-RARE")
        self.assertEqual(dec.status, "RARE_PRESERVED")
        self.assertGreaterEqual(dec.effective_weight, svc.policy.rare_mmwave_min_weight)
        self.assertEqual(report.rare_preserved_count, 1)

    def test_moderate_non_rare_elevation_is_downweighted_not_dropped(self) -> None:
        svc = RfiQuarantineService()
        vecs = [
            _vec("C-NORM-1", band="X", tsys=42.0),
            _vec("C-NORM-2", band="X", tsys=44.0),
            _vec("C-WARN", band="X", tsys=520.0, xpol=29.0, vswr=1.3),
        ]
        report = svc.evaluate_batch(vecs)
        dec = next(d for d in report.decisions if d.candidate_id == "C-WARN")
        self.assertEqual(dec.status, "DOWNWEIGHTED")
        self.assertAlmostEqual(dec.effective_weight, svc.policy.downweight_factor)

    def test_robust_mad_scale_resists_single_extreme_spike(self) -> None:
        med, scale = compute_robust_mad_scale([30.0, 31.0, 29.0, 30.5, 31.5, 90000.0])
        self.assertAlmostEqual(med, 30.75, places=2)
        self.assertLess(scale, 5.0)

    def test_corrupt_shard_also_isolates_rare_mmwave_feed(self) -> None:
        svc = RfiQuarantineService()
        vecs = [
            _vec("C-BAD-1", band="W", is_rare=True, tsys=5000.0, shard="subarray-bad"),
            _vec("C-BAD-2", band="W", is_rare=True, vswr=9.0, shard="subarray-bad"),
            _vec("C-RARE-BAD", band="W", is_rare=True, shard="subarray-bad"),
            _vec("C-RARE-OK", band="W", is_rare=True, shard="subarray-clean"),
        ]
        report = svc.evaluate_batch(vecs)
        bad = {d.candidate_id: d for d in report.decisions if d.shard_id == "subarray-bad"}
        for decision in bad.values():
            self.assertEqual(decision.status, "QUARANTINED")
            self.assertEqual(decision.effective_weight, 0.0)
        self.assertTrue(bad["C-RARE-BAD"].shard_isolated)
        # Hard-fault feeds are not marked as shard-only isolation and can never fall back.
        self.assertFalse(bad["C-BAD-1"].shard_isolated)
        self.assertEqual(report.effective_weight_for("C-RARE-OK"), 1.0)

    def test_coverage_fallback_readmits_only_when_task_uncovered(self) -> None:
        svc = RfiQuarantineService()
        task_vecs = [
            _vec("C-BAD-1", band="W", is_rare=True, tsys=5000.0, shard="subarray-bad"),
            _vec("C-RARE-BAD", band="W", is_rare=True, shard="subarray-bad"),
            _vec("C-HEALTHY", band="W", is_rare=True, shard="subarray-clean"),
        ]
        report = svc.evaluate_batch(task_vecs)
        # A healthy alternative exists: no fallback re-admission happens.
        weights, fallback = apply_coverage_fallback(task_vecs, report, svc.policy)
        self.assertEqual(fallback, frozenset())
        self.assertEqual(weights["C-RARE-BAD"], 0.0)

        # Only the corrupt shard remains: the rare feed is re-admitted at minimum weight.
        only_bad = [v for v in task_vecs if v.shard_id == "subarray-bad"]
        report_bad = svc.evaluate_batch(only_bad)
        weights_bad, fallback_bad = apply_coverage_fallback(only_bad, report_bad, svc.policy)
        self.assertEqual(fallback_bad, frozenset({"C-RARE-BAD"}))
        self.assertEqual(weights_bad["C-RARE-BAD"], svc.policy.rare_mmwave_min_weight)
        # The hard-fault feed stays at zero regardless of the fallback.
        self.assertEqual(weights_bad["C-BAD-1"], 0.0)
        # The original report verdict is never mutated by the fallback.
        self.assertEqual(report_bad.effective_weight_for("C-RARE-BAD"), 0.0)

    def test_coverage_fallback_is_deterministic_across_orderings(self) -> None:
        svc = RfiQuarantineService()
        # Three hard faults (3/5 = 0.6) push the shard over the 0.5 corrupt-shard threshold;
        # the two otherwise-healthy rare feeds are then shard-isolated and eligible for fallback.
        vecs = [
            _vec("C-FAULT-1", band="W", is_rare=True, tsys=5000.0, shard="subarray-bad"),
            _vec("C-FAULT-2", band="W", is_rare=True, vswr=9.0, shard="subarray-bad"),
            _vec("C-FAULT-3", band="W", is_rare=True, xpol=3.0, shard="subarray-bad"),
            _vec("C-Z", band="W", is_rare=True, shard="subarray-bad"),
            _vec("C-A", band="W", is_rare=True, shard="subarray-bad"),
        ]
        report = svc.evaluate_batch(vecs)
        _, picked = apply_coverage_fallback(list(reversed(vecs)), report, svc.policy)
        self.assertEqual(picked, frozenset({"C-A"}))


if __name__ == "__main__":
    unittest.main()
