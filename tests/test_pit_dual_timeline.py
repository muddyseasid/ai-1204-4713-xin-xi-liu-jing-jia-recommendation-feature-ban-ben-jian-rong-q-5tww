"""双时间轴 Point-in-Time 拼装测试：事件时间截断 + 入库可见性截断与晚到补录隔离。"""

from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from ad_feature_bridge.core.feature_store import FeatureStore, load_policy
from ad_feature_bridge.pit_assembler.contracts import AdEventRecord
from ad_feature_bridge.pit_assembler.service import PitAssemblerService


class TestPitDualTimelineVisibility(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.store = FeatureStore(Path(self.tmpdir.name) / "pit_dual.sqlite3")
        self.policy = load_policy()
        self.service = PitAssemblerService(self.store, self.policy)
        self.base_ts = 1760003600
        # 正常事件：在“签发墙钟”之前入库
        self.service.ingest_events(
            [
                AdEventRecord("e1", "ad_101", "u1", "ecommerce", "impression", self.base_ts - 3000, 1.40),
                AdEventRecord("e2", "ad_101", "u2", "ecommerce", "click", self.base_ts - 1800, 1.60),
            ]
        )
        # 签发墙钟必须晚于正常事件入库时间，才能在重放口径下包含它们
        time.sleep(0.01)
        self.issue_wall = time.time()

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def _ingest_late(self, event_id: str, event_ts: int) -> float:
        """写入一条事件时间合法、但入库墙钟晚于签发时刻的补录事件。"""
        late_ingest = time.time() + 1.0
        self.store.execute_write(
            """
            INSERT OR REPLACE INTO ad_events (
                event_id, ad_id, user_id, category, event_type, event_ts, bid_yuan, ingest_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (event_id, "ad_101", "u_late", "ecommerce", "click", event_ts, 2.10, late_ingest),
        )
        return late_ingest

    def test_live_assembly_absorbs_late_arrival_within_allowed_window(self) -> None:
        """新评估口径（无可见性截断）：补录事件 event_ts 在请求前即被吸收。"""
        before = self.service.assemble_for_request(
            "req_live", "ad_101", "u", "ecommerce", self.base_ts
        )
        self.assertEqual(set(before.visible_event_ids), {"e1", "e2"})
        self.assertEqual(before.visibility_cutoff_ts, None)
        self.assertEqual(before.late_ingest_excluded_count, 0)

        self._ingest_late("late_1", self.base_ts - 600)
        after = self.service.assemble_for_request(
            "req_live", "ad_101", "u", "ecommerce", self.base_ts
        )
        self.assertIn("late_1", after.visible_event_ids)
        # 吸收补录后点击率特征发生变化
        self.assertNotEqual(before.pit_ctr_1h, after.pit_ctr_1h)

    def test_replay_cutoff_excludes_late_ingestion_and_preserves_original_features(self) -> None:
        """旧单重放口径：ingest_ts >= 签发墙钟的补录必须被排除，特征与原单一致。"""
        original = self.service.assemble_for_request(
            "req_old", "ad_101", "u", "ecommerce", self.base_ts,
            visibility_cutoff_ts=self.issue_wall,
        )
        self.assertEqual(set(original.visible_event_ids), {"e1", "e2"})

        self._ingest_late("late_2", self.base_ts - 300)
        replayed = self.service.assemble_for_request(
            "req_old", "ad_101", "u", "ecommerce", self.base_ts,
            visibility_cutoff_ts=self.issue_wall,
        )
        # 补录被可见性边界拦截，不进入任何特征计算
        self.assertEqual(set(replayed.visible_event_ids), {"e1", "e2"})
        self.assertEqual(replayed.late_ingest_excluded_count, 1)
        self.assertEqual(replayed.pit_ctr_1h, original.pit_ctr_1h)
        self.assertEqual(replayed.pit_ctr_24h, original.pit_ctr_24h)
        self.assertEqual(replayed.pit_cvr_24h, original.pit_cvr_24h)
        self.assertEqual(replayed.lineage_signature, original.lineage_signature)
        self.assertEqual(replayed.visibility_cutoff_ts, float(self.issue_wall))

    def test_future_event_still_blocked_under_both_timelines(self) -> None:
        """双时间轴不放松 TRAP-42：event_ts >= request_ts 的未来事件在任何口径都不可见。"""
        self.store.execute_write(
            """
            INSERT OR REPLACE INTO ad_events (
                event_id, ad_id, user_id, category, event_type, event_ts, bid_yuan, ingest_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("future_1", "ad_101", "u_f", "ecommerce", "click", self.base_ts + 10, 2.10, time.time()),
        )
        bundle = self.service.assemble_for_request(
            "req_future", "ad_101", "u", "ecommerce", self.base_ts,
            visibility_cutoff_ts=time.time() + 100,
        )
        self.assertNotIn("future_1", bundle.visible_event_ids)
        self.assertEqual(bundle.blocked_future_count, 1)
        self.assertEqual(bundle.late_ingest_excluded_count, 0)

    def test_lineage_signature_distinguishes_visibility_cutoffs(self) -> None:
        """同一请求在不同可见性墙钟下必然得到不同血缘签名。"""
        live = self.service.assemble_for_request(
            "req_sig", "ad_101", "u", "ecommerce", self.base_ts
        )
        cutoff = self.service.assemble_for_request(
            "req_sig", "ad_101", "u", "ecommerce", self.base_ts,
            visibility_cutoff_ts=self.issue_wall,
        )
        self.assertNotEqual(live.lineage_signature, cutoff.lineage_signature)


if __name__ == "__main__":
    unittest.main()
