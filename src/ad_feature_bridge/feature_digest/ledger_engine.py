"""特征版本血缘摘要、降级决策单签发与训练-在线一致性核验台账引擎。"""

from __future__ import annotations

import json
import math
import time
import uuid
from typing import Any

from ad_feature_bridge.bid_evaluator.contracts import BidEvaluationResult
from ad_feature_bridge.compat_adapter.contracts import AdaptedFeatureVector
from ad_feature_bridge.core.feature_store import FeatureStore, compute_canonical_digest
from ad_feature_bridge.fallback_blender.contracts import BlendedFeaturePlan
from ad_feature_bridge.feature_digest.contracts import (
    ConsistencyAuditReport,
    FallbackDecisionReceipt,
    FeatureDiffItem,
    FeatureLineageSummary,
    REPLAY_STATUS_DIVERGED,
    REPLAY_STATUS_MATCHED,
    REPLAY_STATUS_NOT_REPLAYABLE,
    REPLAY_STATUS_REPLAYABLE,
    ReplayResult,
)
from ad_feature_bridge.pit_assembler.contracts import PitFeatureBundle


def compute_receipt_digest(
    request_id: str,
    lineage: FeatureLineageSummary,
    plan: BlendedFeaturePlan,
    evaluation: BidEvaluationResult,
) -> str:
    """为单条降级兜底决策单生成防篡改规范摘要。"""
    body = {
        "request_id": request_id,
        "namespace": lineage.namespace,
        "source_version": lineage.source_version,
        "target_version": lineage.target_version,
        "schema_digest": lineage.schema_digest,
        "config_digest": lineage.config_digest,
        "pit_lineage_signature": lineage.pit_lineage_signature,
        "fallback_lock_version": lineage.fallback_lock_version,
        "selected_tier": plan.selected_tier,
        "ood_rejected": evaluation.ood_rejected,
        "decision_action": evaluation.decision_action,
        "calibrated_prob": round(evaluation.calibrated_prob, 8),
        "effective_prob": round(evaluation.effective_prob, 8),
        "bid_ecpm": round(evaluation.bid_ecpm, 4),
    }
    return compute_canonical_digest(body)


class FeatureDigestEngine:
    """签发持久化决策单、汇总降级台账并核验训练-在线特征一致性。"""

    def __init__(self, store: FeatureStore) -> None:
        self.store = store

    def issue_receipt(
        self,
        adapted: AdaptedFeatureVector,
        pit_bundle: PitFeatureBundle,
        plan: BlendedFeaturePlan,
        evaluation: BidEvaluationResult,
        raw_request: dict[str, Any] | None = None,
        persist: bool = True,
    ) -> FallbackDecisionReceipt:
        """生成（并默认落库）单次竞价请求的降级兜底决策单。

        同时固化签发墙钟时刻、当时可见事件 ID 清单与原始请求快照，
        使该决策单具备按可见性截断原样重放的依据；缺省（无原始请求快照，
        如直接拼装构件的单元测试）时显式标记 NOT_REPLAYABLE，禁止补算冒充。
        ``persist=False`` 仅供重放路径构造只读回执视图，不写库、不改写旧单。
        """
        now = time.time()
        # 签发墙钟与 PIT 可见性截断墙钟保持一致：重放时严格按该时刻之前入库的事件还原。
        visibility_cutoff = (
            pit_bundle.visibility_cutoff_ts
            if pit_bundle.visibility_cutoff_ts is not None
            else now
        )
        visible_ids = list(pit_bundle.visible_event_ids)
        replayable = raw_request is not None
        replay_status = REPLAY_STATUS_REPLAYABLE if replayable else REPLAY_STATUS_NOT_REPLAYABLE
        block_reason = "" if replayable else "missing_raw_request_snapshot_and_visible_evidence"

        lineage = FeatureLineageSummary(
            namespace=adapted.namespace,
            source_version=adapted.source_version,
            target_version=adapted.target_version,
            schema_digest=adapted.schema_digest,
            config_digest=adapted.config_digest,
            pit_lineage_signature=pit_bundle.lineage_signature,
            blocked_future_events=pit_bundle.blocked_future_count,
            cache_status=adapted.cache_status,
            invalidated_stale_entries=adapted.invalidated_stale_entries,
            fallback_lock_version=plan.fallback_lock_version,
            visibility_cutoff_ts=float(visibility_cutoff),
            visible_event_ids=visible_ids,
            late_ingest_excluded_count=pit_bundle.late_ingest_excluded_count,
        )
        digest_hash = compute_receipt_digest(adapted.request_id, lineage, plan, evaluation)
        receipt_id = f"rcpt_{uuid.uuid4().hex[:12]}"

        receipt = FallbackDecisionReceipt(
            receipt_id=receipt_id,
            request_id=adapted.request_id,
            ad_id=adapted.ad_id,
            category=adapted.category,
            lineage=lineage,
            selected_tier=plan.selected_tier,
            degraded=plan.degraded or evaluation.ood_rejected,
            trigger_reasons=list(plan.trigger_reasons),
            missing_fields=list(adapted.missing_fields),
            missing_ratio=adapted.missing_ratio,
            ood_rejected=evaluation.ood_rejected,
            ood_reasons=list(evaluation.ood_reasons),
            decision_action=evaluation.decision_action,
            raw_logit=evaluation.raw_logit,
            calibrated_prob=evaluation.calibrated_prob,
            effective_prob=evaluation.effective_prob,
            bid_ecpm=evaluation.bid_ecpm,
            digest_hash=digest_hash,
            created_at=now,
            issued_at=now,
            visibility_cutoff_ts=float(visibility_cutoff),
            visible_event_ids=visible_ids,
            raw_request_snapshot=dict(raw_request) if raw_request is not None else None,
            replay_status=replay_status,
            replay_block_reason=block_reason,
        )

        if not persist:
            # 重放只读路径：构造回执视图但绝不写库，避免产生新单或改写历史台账。
            return receipt

        self.store.execute_write(
            """
            INSERT INTO decision_receipts (
                receipt_id, request_id, namespace, source_version, target_version,
                schema_digest, config_digest, active_tier, fallback_lock_version,
                ood_rejected, raw_logit, calibrated_prob, bid_ecpm, digest_hash,
                payload_json, issued_at, visibility_cutoff_ts, visible_event_ids_json,
                raw_request_json, replay_status, replay_block_reason, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                receipt.receipt_id,
                receipt.request_id,
                lineage.namespace,
                lineage.source_version,
                lineage.target_version,
                lineage.schema_digest,
                lineage.config_digest,
                receipt.selected_tier,
                lineage.fallback_lock_version,
                1 if receipt.ood_rejected else 0,
                receipt.raw_logit,
                receipt.calibrated_prob,
                receipt.bid_ecpm,
                receipt.digest_hash,
                json.dumps(receipt.to_dict(), ensure_ascii=False),
                now,
                float(visibility_cutoff),
                json.dumps(visible_ids, ensure_ascii=False),
                json.dumps(raw_request, ensure_ascii=False) if raw_request is not None else None,
                replay_status,
                block_reason,
                now,
            ),
        )
        return receipt

    def get_receipt(self, receipt_id: str) -> dict[str, Any] | None:
        row = self.store.query_one(
            "SELECT payload_json FROM decision_receipts WHERE receipt_id = ?",
            (receipt_id,),
        )
        if row is None:
            return None
        return json.loads(row["payload_json"])

    def get_receipt_replay_context(self, receipt_id: str) -> dict[str, Any] | None:
        """读取决策单的重放上下文（原始请求快照、可见性截断墙钟与可见事件清单）。"""
        row = self.store.query_one(
            """
            SELECT receipt_id, request_id, payload_json, issued_at, visibility_cutoff_ts,
                   visible_event_ids_json, raw_request_json, replay_status, replay_block_reason
            FROM decision_receipts
            WHERE receipt_id = ?
            """,
            (receipt_id,),
        )
        if row is None:
            return None
        payload = json.loads(row["payload_json"])
        raw_request = (
            json.loads(row["raw_request_json"]) if row.get("raw_request_json") else None
        )
        visible_ids = json.loads(row.get("visible_event_ids_json") or "[]")
        return {
            "receipt_id": str(row["receipt_id"]),
            "request_id": str(row["request_id"]),
            "payload": payload,
            "issued_at": row["issued_at"],
            "visibility_cutoff_ts": row["visibility_cutoff_ts"],
            "visible_event_ids": [str(eid) for eid in visible_ids],
            "raw_request": raw_request,
            "replay_status": str(row["replay_status"]),
            "replay_block_reason": str(row.get("replay_block_reason") or ""),
        }

    def mark_replay_outcome(
        self,
        receipt_id: str,
        matched: bool,
        mismatched_fields: list[str],
    ) -> str:
        """将原样重放结论回写决策单状态（REPLAYED_MATCHED / REPLAYED_DIVERGED）。"""
        new_status = (
            REPLAY_STATUS_MATCHED if matched else REPLAY_STATUS_DIVERGED
        )
        reason = "" if matched else "replay_diverged:" + ",".join(mismatched_fields)
        with self.store.transaction() as conn:
            conn.execute(
                """
                UPDATE decision_receipts
                SET replay_status = ?, replay_block_reason = ?
                WHERE receipt_id = ?
                """,
                (new_status, reason, receipt_id),
            )
            row = conn.execute(
                "SELECT payload_json FROM decision_receipts WHERE receipt_id = ?",
                (receipt_id,),
            ).fetchone()
        if row is not None:
            payload = json.loads(row["payload_json"])
            payload["replay_status"] = new_status
            payload["replay_block_reason"] = reason
            with self.store.transaction() as conn:
                conn.execute(
                    "UPDATE decision_receipts SET payload_json = ? WHERE receipt_id = ?",
                    (json.dumps(payload, ensure_ascii=False), receipt_id),
                )
        return new_status

    def build_not_replayable_result(
        self,
        receipt_id: str,
        request_id: str,
        reason: str,
        original: dict[str, Any] | None,
    ) -> ReplayResult:
        """对没有留下当时可见依据的旧单显式给出不可原样重放结论，绝不补算冒充。"""
        return ReplayResult(
            receipt_id=receipt_id,
            request_id=request_id,
            replay_status=REPLAY_STATUS_NOT_REPLAYABLE,
            replayable=False,
            block_reason=reason,
            visibility_cutoff_ts=None,
            original_bid_ecpm=(original or {}).get("bid_ecpm"),
            original_decision_action=(original or {}).get("decision_action"),
            original_pit_signature=((original or {}).get("lineage") or {}).get(
                "pit_lineage_signature"
            ),
            matched=False,
        )

    def compare_replay_outcome(
        self,
        context: dict[str, Any],
        replayed: dict[str, Any],
        late_ingest_excluded_count: int,
    ) -> ReplayResult:
        """逐字段比对原单与原样重放结果，任何偏差都显式登记而不静默覆盖。"""
        original = context["payload"]
        original_eval = original
        replayed_eval = replayed["bid_evaluation"]
        original_receipt = original
        replayed_receipt = replayed["decision_receipt"]

        checks: list[tuple[str, Any, Any]] = [
            (
                "bid_ecpm",
                float(original_eval["bid_ecpm"]),
                float(replayed_eval["bid_ecpm"]),
            ),
            (
                "decision_action",
                str(original_eval["decision_action"]),
                str(replayed_eval["decision_action"]),
            ),
            (
                "raw_logit",
                float(original_eval["raw_logit"]),
                float(replayed_eval["raw_logit"]),
            ),
            (
                "calibrated_prob",
                float(original_eval["calibrated_prob"]),
                float(replayed_eval["calibrated_prob"]),
            ),
            (
                "effective_prob",
                float(original_eval["effective_prob"]),
                float(replayed_eval["effective_prob"]),
            ),
            (
                "selected_tier",
                str(original_receipt["selected_tier"]),
                str(replayed_receipt["selected_tier"]),
            ),
            (
                "pit_lineage_signature",
                str(original_receipt["lineage"]["pit_lineage_signature"]),
                str(replayed["pit_bundle"]["lineage_signature"]),
            ),
        ]
        mismatched = [name for name, left, right in checks if left != right]
        matched = len(mismatched) == 0
        new_status = self.mark_replay_outcome(
            context["receipt_id"], matched=matched, mismatched_fields=mismatched
        )
        return ReplayResult(
            receipt_id=context["receipt_id"],
            request_id=context["request_id"],
            replay_status=new_status,
            replayable=True,
            block_reason="",
            visibility_cutoff_ts=context["visibility_cutoff_ts"],
            visible_event_ids=list(context["visible_event_ids"]),
            late_ingest_excluded_count=late_ingest_excluded_count,
            original_bid_ecpm=float(original_eval["bid_ecpm"]),
            replayed_bid_ecpm=float(replayed_eval["bid_ecpm"]),
            original_decision_action=str(original_eval["decision_action"]),
            replayed_decision_action=str(replayed_eval["decision_action"]),
            original_pit_signature=str(
                original_receipt["lineage"]["pit_lineage_signature"]
            ),
            replayed_pit_signature=str(replayed["pit_bundle"]["lineage_signature"]),
            matched=matched,
            mismatched_fields=mismatched,
            replayed_receipt=replayed_receipt,
        )

    def list_receipts(self, namespace: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        if namespace is None:
            rows = self.store.query_all(
                "SELECT payload_json FROM decision_receipts ORDER BY created_at DESC LIMIT ?",
                (int(limit),),
            )
        else:
            rows = self.store.query_all(
                """
                SELECT payload_json FROM decision_receipts
                WHERE namespace = ?
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (namespace, int(limit)),
            )
        return [json.loads(r["payload_json"]) for r in rows]

    def summarize_ledger(self, namespace: str) -> dict[str, Any]:
        """按命名空间统计决策单分布：总条数、各降级梯队占比、OOD 拒识数与最新 Schema 摘要。"""
        rows = self.store.query_all(
            """
            SELECT active_tier, ood_rejected, target_version, schema_digest,
                   fallback_lock_version, bid_ecpm
            FROM decision_receipts
            WHERE namespace = ?
            ORDER BY created_at DESC
            """,
            (namespace,),
        )
        tier_counts: dict[str, int] = {
            "FULL_FEATURES": 0,
            "LIGHT_FEATURES": 0,
            "STATIC_CATEGORY_PRIOR": 0,
        }
        ood_count = 0
        ecpm_sum = 0.0
        for row in rows:
            tier = str(row["active_tier"])
            tier_counts[tier] = tier_counts.get(tier, 0) + 1
            ood_count += int(row["ood_rejected"])
            ecpm_sum += float(row["bid_ecpm"])

        total = len(rows)
        latest = rows[0] if rows else None
        return {
            "namespace": namespace,
            "total_receipts": total,
            "tier_counts": tier_counts,
            "ood_rejected_count": ood_count,
            "avg_bid_ecpm": round(ecpm_sum / total, 4) if total > 0 else 0.0,
            "latest_target_version": str(latest["target_version"]) if latest else None,
            "latest_schema_digest": str(latest["schema_digest"]) if latest else None,
            "latest_fallback_lock_version": int(latest["fallback_lock_version"]) if latest else None,
        }

    def audit_train_serving_consistency(
        self,
        request_id: str,
        namespace: str,
        training_features: dict[str, float],
        online_features: dict[str, float],
        training_schema_digest: str,
        online_schema_digest: str,
        abs_tolerance: float = 1e-4,
    ) -> ConsistencyAuditReport:
        """核验离线训练快照与线上特征向量的字段值与 Schema 摘要一致性。"""
        keys = sorted(set(training_features) | set(online_features))
        diff_items: list[FeatureDiffItem] = []
        mismatched: list[str] = []
        max_diff = 0.0

        for key in keys:
            t_val = training_features.get(key)
            o_val = online_features.get(key)
            if t_val is None or o_val is None:
                diff = math.inf
                within = False
                mismatched.append(key)
            else:
                diff = abs(float(t_val) - float(o_val))
                within = math.isfinite(diff) and diff <= abs_tolerance
                if not within:
                    mismatched.append(key)
                if math.isfinite(diff) and diff > max_diff:
                    max_diff = diff
            diff_items.append(
                FeatureDiffItem(
                    feature_name=key,
                    training_value=float(t_val) if t_val is not None else None,
                    online_value=float(o_val) if o_val is not None else None,
                    abs_diff=round(diff, 8) if math.isfinite(diff) else -1.0,
                    within_tolerance=within,
                )
            )

        digest_matched = training_schema_digest == online_schema_digest
        passed = digest_matched and len(mismatched) == 0
        return ConsistencyAuditReport(
            request_id=request_id,
            namespace=namespace,
            schema_digest_matched=digest_matched,
            training_schema_digest=training_schema_digest,
            online_schema_digest=online_schema_digest,
            passed=passed,
            max_abs_diff=round(max_diff, 8),
            mismatched_fields=mismatched,
            diff_items=diff_items,
        )
