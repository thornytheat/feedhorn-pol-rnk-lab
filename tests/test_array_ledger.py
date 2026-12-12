"""Unit tests for array_ledger SQLite WAL persistence, idempotency, locking, and rollback."""

from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from feedhorn_pol_rnk.array_ledger import (
    ArrayLedgerService,
    LedgerConflictError,
    OptimisticLockError,
)
from feedhorn_pol_rnk.pol_ranker.contracts import DEFAULT_RANKER_WEIGHTS, RankerStateSnapshot


def _snap(rule_gen: str = "RG-2026-v1", bias: str = "0.0") -> RankerStateSnapshot:
    return RankerStateSnapshot(
        rule_generation=rule_gen,
        encoder_version="band-enc-2026.11",
        weights=DEFAULT_RANKER_WEIGHTS,
        bias=Decimal(bias),
        step_count=0,
        purge_count=0,
    )


class TestArrayLedger(unittest.TestCase):
    def test_wal_file_initialization_and_active_rule_registration(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = Path(tmpdir) / "ledger.sqlite3"
            ledger = ArrayLedgerService(db_file)
            try:
                rec = ledger.register_rule_generation(_snap("RG-2026-v1"), activate=True)
                self.assertEqual(rec.rule_gen, "RG-2026-v1")
                self.assertEqual(rec.version_num, 1)
                self.assertTrue(rec.active)
                active = ledger.get_active_rule()
                self.assertIsNotNone(active)
                assert active is not None
                self.assertEqual(active.rule_gen, "RG-2026-v1")
            finally:
                ledger.close()

    def test_idempotent_commit_replays_without_double_increment(self) -> None:
        ledger = ArrayLedgerService(":memory:")
        try:
            ledger.register_rule_generation(_snap("RG-2026-v1"), activate=True)
            new_w = tuple(w + Decimal("0.01") for w in DEFAULT_RANKER_WEIGHTS)
            first = ledger.commit_batch_update(
                commit_key="ck-001",
                batch_id="batch-001",
                rule_gen="RG-2026-v1",
                expected_version=1,
                new_weights=new_w,
                new_bias=Decimal("0.02"),
                shard_ids=["subarray-01"],
                candidate_count=12,
            )
            replay = ledger.commit_batch_update(
                commit_key="ck-001",
                batch_id="batch-001",
                rule_gen="RG-2026-v1",
                expected_version=1,
                new_weights=new_w,
                new_bias=Decimal("0.02"),
                shard_ids=["subarray-01"],
                candidate_count=12,
            )
            self.assertFalse(first.idempotent_replay)
            self.assertTrue(replay.idempotent_replay)
            self.assertEqual(first.version_num, 2)
            self.assertEqual(replay.version_num, 2)
            self.assertEqual(first.checkpoint_id, replay.checkpoint_id)
        finally:
            ledger.close()

    def test_commit_key_with_conflicting_payload_raises_conflict_error(self) -> None:
        ledger = ArrayLedgerService(":memory:")
        try:
            ledger.register_rule_generation(_snap("RG-2026-v1"), activate=True)
            new_w = tuple(w + Decimal("0.01") for w in DEFAULT_RANKER_WEIGHTS)
            ledger.commit_batch_update(
                commit_key="ck-conflict",
                batch_id="batch-1",
                rule_gen="RG-2026-v1",
                expected_version=1,
                new_weights=new_w,
                new_bias=Decimal("0.01"),
                shard_ids=["subarray-01"],
                candidate_count=10,
            )
            with self.assertRaises(LedgerConflictError):
                ledger.commit_batch_update(
                    commit_key="ck-conflict",
                    batch_id="batch-1",
                    rule_gen="RG-2026-v1",
                    expected_version=1,
                    new_weights=new_w,
                    new_bias=Decimal("0.99"),
                    shard_ids=["subarray-01"],
                    candidate_count=10,
                )
        finally:
            ledger.close()

    def test_stale_expected_version_triggers_optimistic_lock_error(self) -> None:
        ledger = ArrayLedgerService(":memory:")
        try:
            ledger.register_rule_generation(_snap("RG-2026-v1"), activate=True)
            w_step1 = tuple(w + Decimal("0.01") for w in DEFAULT_RANKER_WEIGHTS)
            ledger.commit_batch_update(
                commit_key="ck-v2",
                batch_id="b-v2",
                rule_gen="RG-2026-v1",
                expected_version=1,
                new_weights=w_step1,
                new_bias=Decimal("0.01"),
                shard_ids=["subarray-01"],
                candidate_count=8,
            )
            with self.assertRaises(OptimisticLockError):
                ledger.commit_batch_update(
                    commit_key="ck-stale",
                    batch_id="b-stale",
                    rule_gen="RG-2026-v1",
                    expected_version=1,
                    new_weights=w_step1,
                    new_bias=Decimal("0.02"),
                    shard_ids=["subarray-02"],
                    candidate_count=8,
                )
        finally:
            ledger.close()

    def test_retract_faulty_shard_rolls_back_weights_to_prior_clean_checkpoint(self) -> None:
        ledger = ArrayLedgerService(":memory:")
        try:
            ledger.register_rule_generation(_snap("RG-2026-v1"), activate=True)
            w_clean = tuple(w + Decimal("0.02") for w in DEFAULT_RANKER_WEIGHTS)
            w_bad = tuple(w + Decimal("0.50") for w in DEFAULT_RANKER_WEIGHTS)
            ledger.commit_batch_update(
                commit_key="ck-clean",
                batch_id="b-clean",
                rule_gen="RG-2026-v1",
                expected_version=1,
                new_weights=w_clean,
                new_bias=Decimal("0.05"),
                shard_ids=["subarray-clean"],
                candidate_count=10,
            )
            ledger.commit_batch_update(
                commit_key="ck-bad",
                batch_id="b-bad",
                rule_gen="RG-2026-v1",
                expected_version=2,
                new_weights=w_bad,
                new_bias=Decimal("0.88"),
                shard_ids=["subarray-faulty"],
                candidate_count=6,
            )
            retract = ledger.retract_shard("subarray-faulty", reason="corrupt_calibration")
            self.assertEqual(retract.retracted_commits, ("ck-bad",))
            self.assertEqual(retract.restored_version_num, 2)

            restored_rule = ledger.get_rule("RG-2026-v1")
            assert restored_rule is not None
            self.assertEqual(restored_rule.weights, w_clean)
            self.assertEqual(restored_rule.bias, Decimal("0.05"))
            self.assertEqual(restored_rule.version_num, 2)
        finally:
            ledger.close()

    def test_overview_and_checkpoint_history_reflect_commits_and_retractions(self) -> None:
        ledger = ArrayLedgerService(":memory:")
        try:
            ledger.register_rule_generation(_snap("RG-2026-v1"), activate=True)
            ledger.register_rule_generation(_snap("RG-2026-v2", bias="0.1"), activate=True)
            w2 = tuple(w + Decimal("0.03") for w in DEFAULT_RANKER_WEIGHTS)
            ledger.commit_batch_update(
                commit_key="ck-r2",
                batch_id="b-r2",
                rule_gen="RG-2026-v2",
                expected_version=1,
                new_weights=w2,
                new_bias=Decimal("0.12"),
                shard_ids=["subarray-03"],
                candidate_count=14,
            )
            ov = ledger.overview()
            self.assertEqual(ov.total_commits, 1)
            self.assertEqual(ov.active_commits, 1)
            self.assertEqual(ov.retracted_commits, 0)
            self.assertIsNotNone(ov.active_rule)
            assert ov.active_rule is not None
            self.assertEqual(ov.active_rule.rule_gen, "RG-2026-v2")
            self.assertEqual(len(ledger.list_checkpoints("RG-2026-v2")), 2)
        finally:
            ledger.close()

    def test_cross_generation_retry_same_payload_is_idempotent_not_conflict(self) -> None:
        ledger = ArrayLedgerService(":memory:")
        try:
            ledger.register_rule_generation(_snap("RG-2026-v1"), activate=True)
            new_w = tuple(w + Decimal("0.01") for w in DEFAULT_RANKER_WEIGHTS)
            first = ledger.commit_batch_update(
                commit_key="ck-cross", batch_id="b-cross", rule_gen="RG-2026-v1",
                expected_version=1, new_weights=new_w, new_bias=Decimal("0.02"),
                shard_ids=["subarray-01"], candidate_count=5,
                payload_fingerprint="digest-abc:micro_batch:5",
            )
            # Simulate a rule switch: the active generation changes and weights differ.
            ledger.register_rule_generation(
                _snap("RG-2026-v2", bias="0.3"), activate=True
            )
            replay = ledger.commit_batch_update(
                commit_key="ck-cross", batch_id="b-cross", rule_gen="RG-2026-v2",
                expected_version=1, new_weights=tuple(w + Decimal("0.09") for w in DEFAULT_RANKER_WEIGHTS),
                new_bias=Decimal("0.55"), shard_ids=["subarray-01"], candidate_count=5,
                payload_fingerprint="digest-abc:micro_batch:5",
            )
            self.assertTrue(replay.idempotent_replay)
            self.assertEqual(replay.version_num, first.version_num)
            self.assertEqual(ledger.overview().total_commits, 1)
        finally:
            ledger.close()

    def test_same_generation_payload_mismatch_still_conflicts(self) -> None:
        ledger = ArrayLedgerService(":memory:")
        try:
            ledger.register_rule_generation(_snap("RG-2026-v1"), activate=True)
            new_w = tuple(w + Decimal("0.01") for w in DEFAULT_RANKER_WEIGHTS)
            ledger.commit_batch_update(
                commit_key="ck-mismatch", batch_id="b", rule_gen="RG-2026-v1",
                expected_version=1, new_weights=new_w, new_bias=Decimal("0.02"),
                shard_ids=["subarray-01"], candidate_count=5,
                payload_fingerprint="fp-a",
            )
            with self.assertRaises(LedgerConflictError):
                ledger.commit_batch_update(
                    commit_key="ck-mismatch", batch_id="b", rule_gen="RG-2026-v1",
                    expected_version=2, new_weights=new_w, new_bias=Decimal("0.02"),
                    shard_ids=["subarray-01"], candidate_count=6,
                    payload_fingerprint="fp-different",
                )
        finally:
            ledger.close()

    def test_find_committed_replay_matches_fingerprint(self) -> None:
        ledger = ArrayLedgerService(":memory:")
        try:
            ledger.register_rule_generation(_snap("RG-2026-v1"), activate=True)
            new_w = tuple(w + Decimal("0.01") for w in DEFAULT_RANKER_WEIGHTS)
            ledger.commit_batch_update(
                commit_key="ck-fp", batch_id="b-fp", rule_gen="RG-2026-v1",
                expected_version=1, new_weights=new_w, new_bias=Decimal("0.02"),
                shard_ids=["subarray-01"], candidate_count=5,
                payload_fingerprint="fp-match",
            )
            hit = ledger.find_committed_replay("ck-fp", "fp-match")
            self.assertIsNotNone(hit)
            assert hit is not None
            self.assertTrue(hit.idempotent_replay)
            self.assertIsNone(ledger.find_committed_replay("ck-fp", "fp-other"))
            self.assertIsNone(ledger.find_committed_replay("ck-missing", "fp-match"))
        finally:
            ledger.close()


if __name__ == "__main__":
    unittest.main()
