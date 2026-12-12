"""End-to-end pipeline tests for quarantine exclusion, fallback, dedup, and replay."""

from __future__ import annotations

import unittest

from feedhorn_pol_rnk.dish_catalog import FeedCandidate, ObservationTask
from feedhorn_pol_rnk.pipeline import ArrayRankingPipeline


def _rare_task(task_id: str = "OBS-W-1") -> ObservationTask:
    return ObservationTask(task_id, "W", 92.0, "LP_HV", 60600.0, 60602.0, is_mmwave_rare=True)


def _cand(cid: str, task: ObservationTask, shard: str, **kw: object) -> FeedCandidate:
    params = dict(
        center_freq_ghz=92.0, bandwidth_ghz=8.5, xpol_db=30.0, sys_temp_k=35.0,
        vswr=1.2, aperture_eff=0.7, gain_dbi=45.0, pol_mode="LP_HV",
        obs_mjd=60600.5, weight=1.0, is_padding=False, relevance_grade=1.0,
    )
    params.update(kw)
    return FeedCandidate(cid, task.task_id, str(params.pop("station", "ANT-01")),
                         str(params.pop("horn", f"FH-{cid}")), shard_id=shard, **params)


class TestPipelineQuarantineAndFallback(unittest.TestCase):
    def _corrupt_shard_batch(self, task: ObservationTask, include_healthy: bool):
        cands = [
            _cand("C-BAD-1", task, "subarray-bad", station="ANT-01", horn="FH-W-01", sys_temp_k=5000.0),
            _cand("C-BAD-2", task, "subarray-bad", station="ANT-02", horn="FH-W-02", vswr=9.0),
            _cand("C-RARE-BAD", task, "subarray-bad", station="ANT-03", horn="FH-W-77"),
        ]
        if include_healthy:
            cands.append(
                _cand("C-HEALTHY", task, "subarray-clean", station="ANT-09",
                      horn="FH-W-90", relevance_grade=0.9)
            )
        return cands

    def test_isolated_feeds_leave_board_and_ledger_when_healthy_alternative_exists(self) -> None:
        task = _rare_task()
        cands = self._corrupt_shard_batch(task, include_healthy=True)
        pipe = ArrayRankingPipeline(":memory:")
        try:
            res = pipe.align_and_commit([task], cands, "b1", "ck-1", batch_size=8)
            board = [r["candidate_id"] for r in res.rankings_by_task[task.task_id]]
            self.assertEqual(board, ["C-HEALTHY"])
            self.assertEqual(res.eligible_candidates, 1)
            self.assertEqual(res.fallback_preserved_candidates, 0)
            stored = pipe.ledger_overview()["recent_commits"][0]["candidate_count"]
            self.assertEqual(stored, 1)
        finally:
            pipe.close()

    def test_fallback_catches_observation_then_board_matches_no_fallback_when_healthy_arrives(self) -> None:
        task = _rare_task()
        pipe = ArrayRankingPipeline(":memory:")
        try:
            only_bad = self._corrupt_shard_batch(task, include_healthy=False)
            first = pipe.align_and_commit([task], only_bad, "b-window-1", "ck-w1", batch_size=8)
            board_first = [r["candidate_id"] for r in first.rankings_by_task[task.task_id]]
            self.assertEqual(board_first, ["C-RARE-BAD"])
            self.assertEqual(first.fallback_preserved_candidates, 1)
            self.assertEqual(first.eligible_candidates, 1)
            fallback_row = first.rankings_by_task[task.task_id][0]
            self.assertEqual(fallback_row["effective_weight"], 0.65)
            # Hard-fault feeds never re-enter through the fallback.
            self.assertNotIn("C-BAD-1", board_first)

            with_healthy = self._corrupt_shard_batch(task, include_healthy=True)
            second = pipe.align_and_commit([task], with_healthy, "b-window-2", "ck-w2", batch_size=8)
            board_second = [r["candidate_id"] for r in second.rankings_by_task[task.task_id]]
            self.assertEqual(board_second, ["C-HEALTHY"])
            self.assertEqual(second.fallback_preserved_candidates, 0)

            # Reference run with no bad-shard feeds at all: identical official board.
            ref = pipe.align_and_commit(
                [task],
                [_cand("C-HEALTHY", task, "subarray-clean", station="ANT-09",
                       horn="FH-W-90", relevance_grade=0.9)],
                "b-ref", "ck-ref", batch_size=8,
            )
            ref_board = [r["candidate_id"] for r in ref.rankings_by_task[task.task_id]]
            self.assertEqual(ref_board, board_second)
        finally:
            pipe.close()

    def test_cross_window_duplicate_observation_counted_once(self) -> None:
        task = _rare_task()
        cands = [
            _cand("C-OBS-1", task, "subarray-01", station="ANT-05",
                  horn="FH-W-50", obs_mjd=60600.50),
            _cand("C-OBS-1-COPY", task, "subarray-01", station="ANT-05",
                  horn="FH-W-50", obs_mjd=60600.50),
            _cand("C-OBS-2", task, "subarray-01", station="ANT-06",
                  horn="FH-W-51", obs_mjd=60600.60),
        ]
        pipe = ArrayRankingPipeline(":memory:")
        try:
            res = pipe.align_and_commit([task], cands, "b-dup", "ck-dup", batch_size=8)
            # Two unique physical observations; the duplicate is masked before encoding.
            self.assertEqual(res.active_candidates, 2)
            ranked_ids = [
                r["candidate_id"] for rows in res.rankings_by_task.values() for r in rows
            ]
            self.assertEqual(sorted(ranked_ids), ["C-OBS-1", "C-OBS-2"])
        finally:
            pipe.close()

    def test_reordered_retry_does_not_double_post_and_keeps_board_consistent(self) -> None:
        task = _rare_task()
        cands = self._corrupt_shard_batch(task, include_healthy=True)
        pipe = ArrayRankingPipeline(":memory:")
        try:
            first = pipe.align_and_commit([task], cands, "b-edge", "ck-edge", batch_size=8)
            # Out-of-order retry of the identical payload.
            retry = pipe.align_and_commit([task], list(reversed(cands)), "b-edge", "ck-edge", batch_size=8)
            self.assertTrue(retry.idempotent_replay)
            self.assertEqual(retry.ledger_version, first.ledger_version)
            self.assertEqual(pipe.ledger_overview()["total_commits"], 1)
            self.assertEqual(retry.rankings_by_task, first.rankings_by_task)
        finally:
            pipe.close()

    def test_post_switch_boundary_retry_is_idempotent_and_reproduces_original_board(self) -> None:
        task = _rare_task()
        cands = self._corrupt_shard_batch(task, include_healthy=True)
        pipe = ArrayRankingPipeline(":memory:")
        try:
            first = pipe.align_and_commit([task], cands, "b-switch", "ck-switch", batch_size=8)
            pipe.switch_rule_generation("RG-2026-v2")
            retry = pipe.align_and_commit([task], cands, "b-switch", "ck-switch", batch_size=8)
            self.assertTrue(retry.idempotent_replay)
            self.assertEqual(pipe.ledger_overview()["total_commits"], 1)
            # Board restored from the original commit's checkpoint, so it stays consistent.
            self.assertEqual(retry.rankings_by_task, first.rankings_by_task)
            self.assertEqual(retry.rule_generation, first.rule_generation)
        finally:
            pipe.close()


if __name__ == "__main__":
    unittest.main()
