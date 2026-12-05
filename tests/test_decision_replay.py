"""决策单双时间轴重放治理测试：新评估吸收补录、旧单原样重放、无依据旧单不可重放。"""

from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from ad_feature_bridge.cli import BridgeRuntime
from ad_feature_bridge.core.feature_store import FeatureStore
from ad_feature_bridge.server import dispatch_request


def _bid_request(request_id: str, request_ts: int = 1760003600) -> dict:
    return {
        "request_id": request_id,
        "ad_id": "ad_101",
        "user_id": "u_replay",
        "category": "ecommerce",
        "source_version": "v1",
        "request_ts": request_ts,
        "raw_features": {
            "bid_floor_fen": 135,
            "dwell_ms": 4200,
            "ad_quality": 0.70,
            "creative_ctr_prior": 0.032,
            "slot_pos": 2,
            "hist_tags": ["running", "shoes"],
        },
    }


class TestDecisionReceiptReplay(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "replay_bridge.sqlite3"
        self.runtime = BridgeRuntime(db_path=self.db_path)
        self.runtime.bootstrap_baseline()
        self.req_ts = 1760003600

    def tearDown(self) -> None:
        self.runtime.close()
        self.tmpdir.cleanup()

    def _ingest_late_event(self, event_id: str) -> None:
        # 事件时间在请求前，入库墙钟在当前时刻之后，模拟真实晚到补录
        time.sleep(0.02)
        self.runtime.store.execute_write(
            """
            INSERT OR REPLACE INTO ad_events (
                event_id, ad_id, user_id, category, event_type, event_ts, bid_yuan, ingest_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (event_id, "ad_101", "u_late", "ecommerce", "click",
             self.req_ts - 600, 2.10, time.time()),
        )

    def test_new_evaluation_absorbs_allowed_late_arrival_and_changes_bid(self) -> None:
        first = self.runtime.evaluate_request(_bid_request("req_live_1"))
        first_receipt = first["decision_receipt"]
        self.assertEqual(first_receipt["replay_status"], "REPLAYABLE")
        self.assertIsNotNone(first_receipt["raw_request_snapshot"])
        self.assertEqual(first["evaluation_mode"], "LIVE_ALLOWED_LATE_ARRIVAL")

        self._ingest_late_event("late_click_a")
        second = self.runtime.evaluate_request(_bid_request("req_live_2"))
        second_receipt = second["decision_receipt"]
        self.assertIn("late_click_a", second_receipt["visible_event_ids"])
        self.assertNotIn("late_click_a", first_receipt["visible_event_ids"])
        # 同一请求特征被补录更新后确实算出另一套出价
        self.assertNotEqual(first_receipt["bid_ecpm"], second_receipt["bid_ecpm"])

    def test_replay_restores_issuance_visibility_and_matches_original(self) -> None:
        issued = self.runtime.evaluate_request(_bid_request("req_replay_1"))
        original_receipt = issued["decision_receipt"]
        original_bid = original_receipt["bid_ecpm"]
        cutoff = original_receipt["visibility_cutoff_ts"]

        self._ingest_late_event("late_click_b")
        # 晚到补录改变了当前数据口径
        current = self.runtime.evaluate_request(_bid_request("req_replay_current"))
        self.assertNotEqual(current["decision_receipt"]["bid_ecpm"], original_bid)

        outcome = self.runtime.replay_receipt(original_receipt["receipt_id"])
        result = outcome["replay_result"]
        self.assertTrue(result["replayable"])
        self.assertEqual(result["replay_status"], "REPLAYED_MATCHED")
        self.assertTrue(result["matched"])
        self.assertEqual(result["mismatched_fields"], [])
        self.assertEqual(result["replayed_bid_ecpm"], original_bid)
        self.assertEqual(result["replayed_pit_signature"], result["original_pit_signature"])
        # 补录事件在重放口径下被显式排除并计数
        self.assertEqual(result["late_ingest_excluded_count"], 1)
        self.assertNotIn("late_click_b", result["visible_event_ids"])
        self.assertEqual(result["visibility_cutoff_ts"], cutoff)

    def test_replay_does_not_create_or_overwrite_any_receipt(self) -> None:
        issued = self.runtime.evaluate_request(_bid_request("req_iso_1"))
        receipt_id = issued["decision_receipt"]["receipt_id"]
        before_count = len(self.runtime.digest.list_receipts(limit=200))

        self._ingest_late_event("late_click_c")
        self.runtime.replay_receipt(receipt_id)
        self.runtime.replay_receipt(receipt_id)

        after_count = len(self.runtime.digest.list_receipts(limit=200))
        self.assertEqual(before_count, after_count)
        stored = self.runtime.digest.get_receipt(receipt_id)
        # 原单出价与依据不被重放/补录改写，仅重放状态更新为核验结论
        self.assertEqual(stored["bid_ecpm"], issued["decision_receipt"]["bid_ecpm"])
        self.assertEqual(stored["replay_status"], "REPLAYED_MATCHED")
        self.assertEqual(
            stored["lineage"]["pit_lineage_signature"],
            issued["decision_receipt"]["lineage"]["pit_lineage_signature"],
        )

    def test_legacy_receipt_without_visible_evidence_is_not_replayable(self) -> None:
        # 模拟旧库迁移：没有原始请求快照、没有可见性墙钟的历史旧单
        self.runtime.store.execute_write(
            """
            INSERT INTO decision_receipts (
                receipt_id, request_id, namespace, source_version, target_version,
                schema_digest, config_digest, active_tier, fallback_lock_version,
                ood_rejected, raw_logit, calibrated_prob, bid_ecpm, digest_hash,
                payload_json, visible_event_ids_json, raw_request_json,
                replay_status, replay_block_reason, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "rcpt_legacy_x", "req_legacy_x", "feed_rtb_core", "v1", "v2",
                "sd_old", "cfg_old", "FULL_FEATURES", 1, 0, 0.5, 0.4, 123.4,
                "digest_old", "{}", "[]", None,
                "NOT_REPLAYABLE",
                "missing_visible_evidence_snapshot_cannot_replay_from_current_data",
                time.time(),
            ),
        )
        # 即使当前库里存在可算数据，也绝不拿当前数据补算冒充原单
        self._ingest_late_event("late_click_d")
        outcome = self.runtime.replay_receipt("rcpt_legacy_x")
        result = outcome["replay_result"]
        self.assertFalse(result["replayable"])
        self.assertEqual(result["replay_status"], "NOT_REPLAYABLE")
        self.assertIn("missing_visible_evidence", result["block_reason"])
        self.assertIsNone(result["replayed_bid_ecpm"])
        self.assertIsNone(result["replayed_receipt"])

    def test_legacy_schema_migration_marks_old_receipts_not_replayable(self) -> None:
        """旧库（缺重放列）打开时幂等补列，历史旧单显式 NOT_REPLAYABLE 且可重复打开。"""
        self.runtime.close()
        import sqlite3

        legacy_path = Path(self.tmpdir.name) / "legacy.sqlite3"
        conn = sqlite3.connect(legacy_path)
        conn.executescript(
            """
            CREATE TABLE decision_receipts (
                receipt_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, namespace TEXT NOT NULL,
                source_version TEXT NOT NULL, target_version TEXT NOT NULL, schema_digest TEXT NOT NULL,
                config_digest TEXT NOT NULL, active_tier TEXT NOT NULL, fallback_lock_version INTEGER NOT NULL,
                ood_rejected INTEGER NOT NULL, raw_logit REAL NOT NULL, calibrated_prob REAL NOT NULL,
                bid_ecpm REAL NOT NULL, digest_hash TEXT NOT NULL, payload_json TEXT NOT NULL,
                created_at REAL NOT NULL
            );
            """
        )
        conn.execute(
            """
            INSERT INTO decision_receipts VALUES (
                'rcpt_legacy_db', 'req_legacy_db', 'feed_rtb_core', 'v1', 'v2', 'sd', 'cfg',
                'FULL_FEATURES', 1, 0, 0.1, 0.2, 5.0, 'dig', '{}', 1.0
            )
            """
        )
        conn.commit()
        conn.close()

        migrated = BridgeRuntime(db_path=legacy_path)
        try:
            context = migrated.digest.get_receipt_replay_context("rcpt_legacy_db")
            self.assertEqual(context["replay_status"], "NOT_REPLAYABLE")
            self.assertIsNone(context["raw_request"])
            self.assertIsNone(context["visibility_cutoff_ts"])
            outcome = migrated.replay_receipt("rcpt_legacy_db")
            self.assertFalse(outcome["replay_result"]["replayable"])
        finally:
            migrated.close()

        # 补列幂等：再次打开不应报错
        reopened = BridgeRuntime(db_path=legacy_path)
        try:
            self.assertEqual(
                reopened.digest.get_receipt_replay_context("rcpt_legacy_db")["replay_status"],
                "NOT_REPLAYABLE",
            )
        finally:
            reopened.close()

    def test_http_replay_endpoint_and_receipt_lookup(self) -> None:
        issued = self.runtime.evaluate_request(_bid_request("req_http_replay"))
        receipt_id = issued["decision_receipt"]["receipt_id"]

        code, fetched = dispatch_request(
            self.runtime, "GET", f"/api/receipts/{receipt_id}"
        )
        self.assertEqual(code, 200)
        self.assertEqual(fetched["receipt"]["receipt_id"], receipt_id)
        self.assertEqual(fetched["receipt"]["replay_status"], "REPLAYABLE")

        code, replay = dispatch_request(
            self.runtime,
            "POST",
            "/api/receipts/replay",
            {"receipt_id": receipt_id},
        )
        self.assertEqual(code, 200)
        self.assertTrue(replay["replay_result"]["matched"])

        code, missing = dispatch_request(
            self.runtime,
            "POST",
            "/api/receipts/replay",
            {"receipt_id": "rcpt_does_not_exist"},
        )
        self.assertEqual(code, 404)
        self.assertEqual(missing["error"], "receipt_not_found")

    def test_persisted_replay_state_survives_store_reopen(self) -> None:
        """重放状态与可见依据随 SQLite WAL 持久化，重开实例后仍可原样重放。"""
        issued = self.runtime.evaluate_request(_bid_request("req_persist_1"))
        receipt_id = issued["decision_receipt"]["receipt_id"]
        original_bid = issued["decision_receipt"]["bid_ecpm"]
        self._ingest_late_event("late_click_e")
        self.runtime.replay_receipt(receipt_id)
        self.runtime.close()

        reopened = BridgeRuntime(db_path=self.db_path)
        try:
            outcome = reopened.replay_receipt(receipt_id)
            result = outcome["replay_result"]
            self.assertTrue(result["matched"])
            self.assertEqual(result["replayed_bid_ecpm"], original_bid)
            self.assertEqual(result["late_ingest_excluded_count"], 1)
        finally:
            reopened.close()

    def test_tampered_visible_evidence_is_flagged_diverged_not_silently_accepted(self) -> None:
        """可见事件 ID 集合不变但内容被破坏时，重放显式判 DIVERGED 而非冒充一致。"""
        issued = self.runtime.evaluate_request(_bid_request("req_tamper_1"))
        receipt_id = issued["decision_receipt"]["receipt_id"]
        # 将一条已固化可见曝光改为点击：ID 集合不变，但 CTR 统计与出价必然变化
        self.runtime.store.execute_write(
            "UPDATE ad_events SET event_type = 'click' WHERE event_id = ?",
            ("ev_001",),
        )
        result = self.runtime.replay_receipt(receipt_id)["replay_result"]
        self.assertTrue(result["replayable"])
        self.assertEqual(result["replay_status"], "REPLAYED_DIVERGED")
        self.assertFalse(result["matched"])
        self.assertIn("bid_ecpm", result["mismatched_fields"])
        self.assertNotEqual(result["replayed_bid_ecpm"], result["original_bid_ecpm"])
        # 原单出价本身不被改写
        stored = self.runtime.digest.get_receipt(receipt_id)
        self.assertEqual(
            stored["bid_ecpm"], issued["decision_receipt"]["bid_ecpm"]
        )


if __name__ == "__main__":
    unittest.main()
