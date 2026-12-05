"""信息流竞价推荐特征版本兼容与缺失降级兜底引擎命令行入口与运行时编排。"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

from ad_feature_bridge.bid_evaluator.service import BidEvaluatorService
from ad_feature_bridge.compat_adapter.service import CompatAdapterService
from ad_feature_bridge.core.feature_store import (
    DEFAULT_POLICY_PATH,
    FeatureStore,
    OptimisticLockConflict,
    load_policy,
)
from ad_feature_bridge.drift_sentinel.service import DriftSentinelService
from ad_feature_bridge.fallback_blender.service import FallbackBlenderService
from ad_feature_bridge.feature_digest.service import FeatureDigestService
from ad_feature_bridge.pit_assembler.service import PitAssemblerService
from ad_feature_bridge.schema_registry.service import SchemaRegistryService

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SAMPLE_DATA_DIR = PROJECT_ROOT / "sample_data"


class BridgeRuntime:
    """串联七个独立业务模块的端到端编排器，共享同一 SQLite WAL 状态库。"""

    def __init__(
        self,
        db_path: str | Path | None = None,
        policy_path: str | Path | None = None,
    ) -> None:
        self.policy = load_policy(policy_path or DEFAULT_POLICY_PATH)
        self.namespace = str(self.policy.get("schema_namespace", "feed_rtb_core"))
        self.store = FeatureStore(db_path=db_path)
        self.registry = SchemaRegistryService(self.store)
        self.pit = PitAssemblerService(self.store, self.policy)
        self.compat = CompatAdapterService(self.store, self.policy, self.registry)
        self.drift = DriftSentinelService(self.store, self.policy)
        self.fallback = FallbackBlenderService(self.store, self.policy)
        self.evaluator = BidEvaluatorService(self.store, self.policy)
        self.digest = FeatureDigestService(self.store)

    def close(self) -> None:
        self.store.close()

    def bootstrap_baseline(self, sample_dir: Path | None = None) -> dict[str, Any]:
        """加载基础 v1/v2 Schema、历史曝光点击事件、Welford 基线统计与校准参数。"""
        base_dir = sample_dir or SAMPLE_DATA_DIR
        baseline_file = base_dir / "baseline_schemas_and_events.json"
        cal_file = base_dir / "calibration_benchmark_batch.json"

        with baseline_file.open("r", encoding="utf-8") as handle:
            baseline_data = json.load(handle)
        with cal_file.open("r", encoding="utf-8") as handle:
            cal_data = json.load(handle)

        schemas = self.registry.ensure_schemas(baseline_data["schemas"])
        ingested = self.pit.ingest_events(baseline_data["historical_events"])
        stats = self.drift.fit_baseline(baseline_data["baseline_feature_samples"], namespace=self.namespace)
        pairs = cal_data["calibration_pairs"]
        cal_fit = self.evaluator.fit_calibration(
            raw_logits=[float(p["raw_logit"]) for p in pairs],
            labels=[int(p["label"]) for p in pairs],
            namespace=self.namespace,
        )
        switch_state = self.fallback.get_switch_state(self.namespace)
        return {
            "schemas_loaded": [s.version for s in schemas],
            "events_ingested": ingested,
            "welford_features": sorted(stats.keys()),
            "calibration": cal_fit.to_dict(),
            "fallback_switch": switch_state.to_dict(),
        }

    def _late_arrival_cutoff(self, request_ts: int) -> float | None:
        """新评估口径的入库可见性上界（与 ingest_ts 同量纲的墙钟秒）。

        语义：评估发起的当前墙钟时刻，只吸收“此刻之前”已入库的事件。
        晚到补录事件只要在本次评估前入库，且其事件时间 ``event_ts < request_ts``
        （由 PIT 引擎严格保证），即属于允许时限内可见并被新评估吸收；
        评估之后才入库的补录不可能进入本次评估。旧单原样重放则改用签发时
        固化的墙钟上界，两套口径互不改写。返回 None 表示不施加入库截断。
        """
        late_cfg = self.policy.get("late_arrival", {})
        if late_cfg.get("allowed_ingest_delay_sec") is None:
            return None
        return time.time()

    def evaluate_request(
        self,
        raw_request: dict[str, Any],
        target_version: str | None = None,
        policy_override: dict[str, Any] | None = None,
        visibility_cutoff_ts: float | None = None,
        persist_receipt: bool = True,
    ) -> dict[str, Any]:
        """执行完整七阶段实时竞价请求评估，输出跨版本特征与降级决策单。

        ``visibility_cutoff_ts`` 为 None 时走新评估口径：吸收允许时限内的补录事件；
        显式传入时走旧单原样重放口径：严格按签发墙钟截断入库可见性。
        ``persist_receipt=False`` 用于重放，避免重放动作产生新决策单或改写台账。
        """
        ns = str(raw_request.get("namespace", self.namespace))
        effective_cutoff = visibility_cutoff_ts
        if effective_cutoff is None:
            effective_cutoff = self._late_arrival_cutoff(int(raw_request["request_ts"]))
        pit_bundle = self.pit.assemble_for_request(
            request_id=str(raw_request["request_id"]),
            ad_id=str(raw_request["ad_id"]),
            user_id=str(raw_request["user_id"]),
            category=str(raw_request.get("category", "default")),
            request_ts=int(raw_request["request_ts"]),
            visibility_cutoff_ts=effective_cutoff,
        )
        adapted = self.compat.adapt_request(
            request=raw_request,
            pit_bundle=pit_bundle,
            target_version=target_version,
            policy_override=policy_override,
        )
        standardized = self.drift.standardize_adapted(adapted)
        plan = self.fallback.blend_request(adapted, standardized=standardized)
        eval_input = self.evaluator.build_input(
            adapted=adapted,
            plan=plan,
            l2_z_norm=standardized.l2_z_norm,
            max_abs_z=standardized.max_abs_z,
        )
        eval_result = self.evaluator.evaluate_single(eval_input)
        if persist_receipt:
            receipt = self.digest.record_decision(
                adapted=adapted,
                pit_bundle=pit_bundle,
                plan=plan,
                evaluation=eval_result,
                raw_request=dict(raw_request),
            )
        else:
            # 重放路径不签发新单：仅以重放构件组装只读回执视图，绝不写库、不改写旧单。
            receipt = self.digest._engine.issue_receipt(
                adapted=adapted,
                pit_bundle=pit_bundle,
                plan=plan,
                evaluation=eval_result,
                raw_request=None,
                persist=False,
            )
        return {
            "namespace": ns,
            "pit_bundle": pit_bundle.to_dict(),
            "adapted_vector": adapted.to_dict(),
            "standardized": standardized.to_dict(),
            "fallback_plan": plan.to_dict(),
            "bid_evaluation": eval_result.to_dict(),
            "decision_receipt": receipt.to_dict(),
            "evaluation_mode": (
                "REPLAY_VISIBILITY_CUTOFF" if visibility_cutoff_ts is not None
                else "LIVE_ALLOWED_LATE_ARRIVAL"
            ),
        }

    def replay_receipt(self, receipt_id: str) -> dict[str, Any]:
        """按决策单签发时可见的历史原样重放，并与原单逐字段比对。

        - 有可见依据（原始请求快照 + 可见性截断墙钟）的单子：以签发墙钟为入库上界
          重新拼装 PIT，晚到补录事件被显式排除并计数，重放结论回写重放状态。
        - 没有留下当时可见依据的旧单：直接标记 NOT_REPLAYABLE，禁止用当前数据补算。
        重放全程 ``persist_receipt=False``，不会产生新决策单，也不会互相改写。
        """
        context = self.digest.get_receipt_replay_context(receipt_id)
        if context is None:
            raise KeyError(f"decision receipt not found: {receipt_id}")

        # 旧库迁移而来、或未固化可见依据的旧单：明确不可原样重放。
        # 冷启动单的可见事件集合允许为空，但原始请求快照与可见性截断墙钟必须齐备。
        if context["raw_request"] is None or context["visibility_cutoff_ts"] is None:
            reason = context["replay_block_reason"] or (
                "missing_visible_evidence_snapshot_cannot_replay_from_current_data"
            )
            result = self.digest.build_not_replayable_result(
                receipt_id=receipt_id,
                request_id=context["request_id"],
                reason=reason,
                original=context["payload"],
            )
            return {"replay_result": result.to_dict()}

        cutoff = float(context["visibility_cutoff_ts"])
        replayed = self.evaluate_request(
            dict(context["raw_request"]),
            visibility_cutoff_ts=cutoff,
            persist_receipt=False,
        )
        # 重放 PIT 实际可见事件必须与原单固化的可见集合完全一致
        replay_visible = list(replayed["pit_bundle"]["visible_event_ids"])
        late_excluded = int(replayed["pit_bundle"]["late_ingest_excluded_count"])
        if sorted(replay_visible) != sorted(context["visible_event_ids"]):
            result = self.digest.build_not_replayable_result(
                receipt_id=receipt_id,
                request_id=context["request_id"],
                reason="visible_event_set_drift: stored_evidence_no_longer_matches_store",
                original=context["payload"],
            )
            return {"replay_result": result.to_dict()}

        result = self.digest.compare_replay_outcome(
            context=context,
            replayed=replayed,
            late_ingest_excluded_count=late_excluded,
        )
        return {
            "replay_result": result.to_dict(),
            "replayed_output": {
                "pit_bundle": replayed["pit_bundle"],
                "bid_evaluation": replayed["bid_evaluation"],
                "decision_receipt": replayed["decision_receipt"],
                "evaluation_mode": replayed["evaluation_mode"],
            },
        }

    def run_demo_scenario(self) -> dict[str, Any]:
        """执行标准演示场景：多版本适配、校准评分与 Schema v3 推进作废陈旧缓存。"""
        boot = self.bootstrap_baseline()
        baseline_file = SAMPLE_DATA_DIR / "baseline_schemas_and_events.json"
        upgrade_file = SAMPLE_DATA_DIR / "schema_upgrade_v3_and_drift.json"
        with baseline_file.open("r", encoding="utf-8") as handle:
            baseline_data = json.load(handle)
        with upgrade_file.open("r", encoding="utf-8") as handle:
            upgrade_data = json.load(handle)

        receipts: list[dict[str, Any]] = []
        for req in baseline_data["live_bid_requests"]:
            out = self.evaluate_request(req)
            receipts.append(out["decision_receipt"])

        # 演示 Schema v3 注册与平滑推进（收口 v2 开放窗并作废陈旧特征缓存）
        v3_raw = dict(upgrade_data["schema_v3"])
        existing_v3 = self.registry.get_schema(self.namespace, "v3")
        if existing_v3 is None:
            v3_raw["status"] = "DRAFT"
            existing_v3, _ = self.registry.register_schema(v3_raw, mark_conflict_on_overlap=True)
        promotion = self.registry.promote_version(
            namespace=self.namespace,
            target_version="v3",
            expected_lock_version=existing_v3.lock_version,
            cutoff_ts=int(v3_raw["effective_from"]),
        )
        post_upgrade_req = dict(baseline_data["live_bid_requests"][0])
        post_upgrade_req["request_id"] = "req_demo_after_v3_promotion"
        post_upgrade_req["request_ts"] = int(v3_raw["effective_from"]) + 120
        post_out = self.evaluate_request(post_upgrade_req)

        ledger = self.digest.summarize_ledger(self.namespace)
        return {
            "scenario": "demo",
            "bootstrap": boot,
            "initial_receipts": receipts,
            "schema_promotion": promotion.to_dict(),
            "post_promotion_cache_status": post_out["adapted_vector"]["cache_status"],
            "post_promotion_receipt": post_out["decision_receipt"],
            "ledger_summary": ledger,
        }

    def run_degraded_scenario(self) -> dict[str, Any]:
        """执行脏数据与漂移降级场景：阻断未来穿越、触发缺失/OOD降级及 PSI 熔断。"""
        boot = self.bootstrap_baseline()
        baseline_file = SAMPLE_DATA_DIR / "baseline_schemas_and_events.json"
        upgrade_file = SAMPLE_DATA_DIR / "schema_upgrade_v3_and_drift.json"
        dirty_file = SAMPLE_DATA_DIR / "degraded_dirty_bid_requests.json"

        with baseline_file.open("r", encoding="utf-8") as handle:
            baseline_data = json.load(handle)
        with upgrade_file.open("r", encoding="utf-8") as handle:
            upgrade_data = json.load(handle)
        with dirty_file.open("r", encoding="utf-8") as handle:
            dirty_data = json.load(handle)

        # 注入未来点击/转化事件以验证严格 Point-in-Time 阻断穿越
        before_pit = self.pit.assemble_for_request(
            request_id="pit_probe_before",
            ad_id="ad_101",
            user_id="u_probe",
            category="ecommerce",
            request_ts=1760003600,
        )
        self.pit.ingest_events(dirty_data["future_leak_events"])
        after_pit = self.pit.assemble_for_request(
            request_id="pit_probe_after",
            ad_id="ad_101",
            user_id="u_probe",
            category="ecommerce",
            request_ts=1760003600,
        )

        # 在未触发全局熔断前评估各条脏请求（覆盖轻特征降级、静态先验兜底与 OOD 拒识）
        dirty_results: list[dict[str, Any]] = []
        for req in dirty_data["dirty_requests"]:
            out = self.evaluate_request(req)
            dirty_results.append(out["decision_receipt"])

        # 注入线上分布漂移样本触发 PSI/CSI 告警并联动熔断开关
        drift_report = self.drift.evaluate_drift(
            baseline_samples=baseline_data["baseline_feature_samples"],
            current_samples=upgrade_data["drifted_feature_samples"],
            schema_version="v2",
            namespace=self.namespace,
        )
        tripped_switch = self.fallback.apply_drift_report(drift_report, actor="degraded_cli")

        # 验证全局熔断状态传播到后续正常请求
        post_trip_req = dict(baseline_data["live_bid_requests"][0])
        post_trip_req["request_id"] = "req_after_drift_trip"
        post_trip_out = self.evaluate_request(post_trip_req)

        return {
            "scenario": "degraded",
            "bootstrap": boot,
            "pit_future_leak_blocked": {
                "ctr_1h_identical": before_pit.pit_ctr_1h == after_pit.pit_ctr_1h,
                "cvr_24h_identical": before_pit.pit_cvr_24h == after_pit.pit_cvr_24h,
                "blocked_future_count": after_pit.blocked_future_count,
            },
            "dirty_receipts": dirty_results,
            "drift_report": drift_report.to_dict(),
            "tripped_switch": tripped_switch.to_dict(),
            "post_trip_receipt": post_trip_out["decision_receipt"],
            "ledger_summary": self.digest.summarize_ledger(self.namespace),
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ad-feature-bridge",
        description="信息流竞价推荐特征版本兼容与缺失降级兜底引擎 CLI",
    )
    parser.add_argument("--db-path", default=":memory:", help="SQLite WAL 状态库路径（默认内存库）")
    parser.add_argument("--policy-path", default=str(DEFAULT_POLICY_PATH), help="策略配置 JSON 路径")

    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("demo", help="运行正常跨版本适配、校准与 Schema 升级演示")
    sub.add_parser("degraded", help="运行脏数据、未来穿越拦截与漂移降级熔断演示")

    reg = sub.add_parser("register-schema", help="注册新的特征 Schema JSON 文件")
    reg.add_argument("--schema-file", required=True, help="Schema JSON 文件路径")
    reg.add_argument("--strict-overlap", action="store_true", help="生效窗重叠时直接抛错而非标记冲突")

    ev = sub.add_parser("evaluate", help="评估单条竞价请求 JSON")
    ev.add_argument("--request-json", required=True, help="竞价请求 JSON 字符串或文件路径")
    ev.add_argument("--bootstrap", action="store_true", help="先加载样例基础 Schema 与事件")

    dc = sub.add_parser("drift-check", help="对比基线与当前特征样本计算 PSI/CSI 漂移")
    dc.add_argument("--baseline-file", required=True, help="基线样本 JSON 路径")
    dc.add_argument("--current-file", required=True, help="当前观测样本 JSON 路径")
    dc.add_argument("--apply-fallback", action="store_true", help="超阈时自动推进熔断开关")

    tg = sub.add_parser("toggle-fallback", help="基于乐观锁手动切换命名空间降级档位")
    tg.add_argument("--tier", required=True, choices=["FULL_FEATURES", "LIGHT_FEATURES", "STATIC_CATEGORY_PRIOR"])
    tg.add_argument("--expected-lock", required=True, type=int, help="当前已知 lock_version")
    tg.add_argument("--reason", default="cli_manual_toggle", help="切换原因")

    rp = sub.add_parser(
        "replay-receipt",
        help="按决策单签发时可见历史原样重放并核验；无可见依据旧单标记不可重放",
    )
    rp.add_argument("--receipt-id", required=True, help="待重放的决策单 receipt_id")
    return parser


def _load_json_arg(raw: str) -> Any:
    candidate = Path(raw)
    if candidate.is_file():
        with candidate.open("r", encoding="utf-8") as handle:
            return json.load(handle)
    return json.loads(raw)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    runtime = BridgeRuntime(db_path=args.db_path, policy_path=args.policy_path)
    try:
        if args.command == "demo":
            result = runtime.run_demo_scenario()
        elif args.command == "degraded":
            result = runtime.run_degraded_scenario()
        elif args.command == "register-schema":
            payload = _load_json_arg(args.schema_file)
            spec, report = runtime.registry.register_schema(
                payload,
                mark_conflict_on_overlap=not args.strict_overlap,
            )
            result = {"schema": spec.to_dict(), "conflict_report": report.to_dict()}
        elif args.command == "evaluate":
            if args.bootstrap:
                runtime.bootstrap_baseline()
            req_payload = _load_json_arg(args.request_json)
            result = runtime.evaluate_request(req_payload)
        elif args.command == "drift-check":
            base_data = _load_json_arg(args.baseline_file)
            curr_data = _load_json_arg(args.current_file)
            base_samples = base_data["baseline_feature_samples"] if isinstance(base_data, dict) else base_data
            curr_samples = curr_data["drifted_feature_samples"] if isinstance(curr_data, dict) else curr_data
            report = runtime.drift.evaluate_drift(base_samples, curr_samples, namespace=runtime.namespace)
            result = {"drift_report": report.to_dict()}
            if args.apply_fallback:
                switch = runtime.fallback.apply_drift_report(report, actor="cli_drift_check")
                result["fallback_switch"] = switch.to_dict()
        elif args.command == "toggle-fallback":
            try:
                switch = runtime.fallback.toggle_switch(
                    target_tier=args.tier,
                    expected_lock_version=args.expected_lock,
                    tripped_by="cli_operator",
                    reason=args.reason,
                    namespace=runtime.namespace,
                )
                result = {"fallback_switch": switch.to_dict()}
            except OptimisticLockConflict as exc:
                print(json.dumps({"error": "optimistic_lock_conflict", "detail": str(exc)}, ensure_ascii=False))
                return 2
        elif args.command == "replay-receipt":
            try:
                result = runtime.replay_receipt(args.receipt_id)
            except KeyError as exc:
                print(json.dumps({"error": "receipt_not_found", "detail": str(exc)}, ensure_ascii=False))
                return 2
        else:
            parser.error(f"Unknown command: {args.command}")
            return 2

        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    finally:
        runtime.close()


if __name__ == "__main__":
    sys.exit(main())
