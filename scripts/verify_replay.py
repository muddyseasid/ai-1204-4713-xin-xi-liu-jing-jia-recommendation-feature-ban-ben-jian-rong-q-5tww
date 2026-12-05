"""手工验证：晚到补录事件下新评估吸收、旧单原样重放与不可重放标记。"""
from __future__ import annotations

import tempfile
import time
from pathlib import Path

from ad_feature_bridge.cli import BridgeRuntime
from ad_feature_bridge.pit_assembler.contracts import AdEventRecord

tmp = tempfile.TemporaryDirectory()
db = Path(tmp.name) / "replay.sqlite3"
rt = BridgeRuntime(db_path=db)
rt.bootstrap_baseline()

req_ts = 1760003600
req = {
    "request_id": "req_replay_1",
    "ad_id": "ad_101",
    "user_id": "u_replay",
    "category": "ecommerce",
    "source_version": "v1",
    "request_ts": req_ts,
    "raw_features": {
        "bid_floor_fen": 135,
        "dwell_ms": 4200,
        "ad_quality": 0.70,
        "creative_ctr_prior": 0.032,
        "slot_pos": 2,
        "hist_tags": ["running", "shoes"],
    },
}

# 1) 首次签发
out1 = rt.evaluate_request(req)
rcpt1 = out1["decision_receipt"]
issue_cutoff = rcpt1["visibility_cutoff_ts"]
print("issue replay_status:", rcpt1["replay_status"])
print("issue visible count:", len(rcpt1["visible_event_ids"]))
print("issue cutoff(墙钟):", issue_cutoff)
print("issue bid:", rcpt1["bid_ecpm"], "mode:", out1["evaluation_mode"])
assert rcpt1["replay_status"] == "REPLAYABLE"

# 2) 晚到补录：事件发生在请求前，但在签发之后才入库（ingest_ts 为真实晚到墙钟）
time.sleep(0.05)
late_ingest = time.time()
assert late_ingest > issue_cutoff
rt.store.execute_write(
    "INSERT OR REPLACE INTO ad_events (event_id, ad_id, user_id, category, event_type,"
    " event_ts, bid_yuan, ingest_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    ("late_click_1", "ad_101", "u_late", "ecommerce", "click",
     req_ts - 600, 2.0, late_ingest),
)

# 3) 新评估：允许时限内补录被吸收，出价改变，但不触碰旧单
out2 = rt.evaluate_request({**req, "request_id": "req_replay_2"})
print("\nnew eval visible count:", len(out2["decision_receipt"]["visible_event_ids"]))
print("new eval bid:", out2["decision_receipt"]["bid_ecpm"], "mode:", out2["evaluation_mode"])
assert "late_click_1" in out2["decision_receipt"]["visible_event_ids"]
assert out2["decision_receipt"]["bid_ecpm"] != rcpt1["bid_ecpm"]

# 4) 旧单原样重放：补录被排除，结果与原单一致
replay = rt.replay_receipt(rcpt1["receipt_id"])
rr = replay["replay_result"]
print("\nreplay status:", rr["replay_status"], "matched:", rr["matched"])
print("replay late excluded:", rr["late_ingest_excluded_count"])
print("orig bid:", rr["original_bid_ecpm"], "replay bid:", rr["replayed_bid_ecpm"])
assert rr["replayable"] and rr["matched"]
assert rr["late_ingest_excluded_count"] == 1
assert rr["replayed_bid_ecpm"] == rr["original_bid_ecpm"]
assert rr["replayed_pit_signature"] == rr["original_pit_signature"]

# 5) 旧单本身未被改写：重放没有产生新决策单
receipts = rt.digest.list_receipts(limit=50)
print("\ntotal receipts after replay (expect 2):", len(receipts))
assert len(receipts) == 2
fetched = rt.digest.get_receipt(rcpt1["receipt_id"])
print("stored old receipt bid unchanged:", fetched["bid_ecpm"] == rcpt1["bid_ecpm"])
print("stored old receipt replay_status:", fetched["replay_status"])
assert fetched["bid_ecpm"] == rcpt1["bid_ecpm"]
assert fetched["replay_status"] == "REPLAYED_MATCHED"

# 6) 手工构造一条没有可见依据的旧单（模拟旧库迁移），应标记不可重放
rt.store.execute_write(
    "INSERT INTO decision_receipts (receipt_id, request_id, namespace, source_version, target_version,"
    " schema_digest, config_digest, active_tier, fallback_lock_version, ood_rejected, raw_logit,"
    " calibrated_prob, bid_ecpm, digest_hash, payload_json, visible_event_ids_json, raw_request_json,"
    " replay_status, replay_block_reason, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
    ("rcpt_legacy", "req_legacy", "feed_rtb_core", "v1", "v2", "sd", "cfg", "FULL_FEATURES",
     1, 0, 0.1, 0.2, 10.0, "dig", "{}", "[]", None, "NOT_REPLAYABLE",
     "missing_visible_evidence_snapshot_cannot_replay_from_current_data", time.time()),
)
legacy = rt.replay_receipt("rcpt_legacy")["replay_result"]
print("\nlegacy replay:", legacy["replay_status"], "replayable:", legacy["replayable"])
print("legacy reason:", legacy["block_reason"])
assert not legacy["replayable"]
assert legacy["replay_status"] == "NOT_REPLAYABLE"

print("\nALL CHECKS PASSED")
rt.close()
tmp.cleanup()
