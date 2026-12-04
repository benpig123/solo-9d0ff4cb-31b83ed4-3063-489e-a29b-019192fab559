"""Flask 应用工厂与 HTTP API / 演练页路由。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from flask import Flask, jsonify, render_template, request

from .config import SHARD_NAMES, load_config
from .errors import (
    ConflictError,
    DrillError,
    NotFoundError,
    SwitchBusy,
    ValidationError,
)
from .retirement import RetirementManager
from .storage import Coordinator, ShardStore, new_event_id, now_iso


def _payload() -> dict[str, Any]:
    data = request.get_json(silent=True)
    if isinstance(data, dict):
        return data
    form = request.form
    return {k: form.get(k) for k in form.keys()} if form else {}


def _as_int(value: Any, field: str, minimum: int = 0, maximum: int = 10**15) -> int:
    if isinstance(value, bool):
        raise ValidationError(f"{field} 必须是整数")
    try:
        result = int(value)
    except (TypeError, ValueError):
        raise ValidationError(f"{field} 必须是整数，收到：{value!r}")
    if result < minimum or result > maximum:
        raise ValidationError(f"{field} 超出允许范围 [{minimum}, {maximum}]")
    return result


def create_app(data_dir: str | Path | None = None) -> Flask:
    config = load_config()
    if data_dir is not None:
        # 测试入口：显式指定数据目录，覆盖环境变量。
        config = type(config)(
            data_dir=Path(data_dir),
            host=config.host,
            port=config.port,
            switch_delay_ms=config.switch_delay_ms,
            default_wait_timeout_ms=config.default_wait_timeout_ms,
            max_wait_timeout_ms=config.max_wait_timeout_ms,
        )
    config.data_dir.mkdir(parents=True, exist_ok=True)

    app = Flask(__name__)
    app.config["DRILL_CONFIG"] = config

    store = ShardStore(config.data_dir)
    coord = Coordinator(config.coordinator_db)
    manager = RetirementManager(store, coord, config)
    manager.bootstrap()
    app.config["DRILL_MANAGER"] = manager

    # ---------------------------------------------------------- error handlers
    @app.errorhandler(DrillError)
    def handle_drill_error(exc: DrillError):
        body = {"ok": False, "error": str(exc), "code": exc.code}
        if isinstance(exc, SwitchBusy):
            body["retry_after_ms"] = exc.wait_timeout_ms
        return jsonify(body), exc.http_status

    @app.errorhandler(404)
    def handle_404(_exc):
        if request.path.startswith("/api/"):
            return jsonify({"ok": False, "error": "接口不存在", "code": "NOT_FOUND"}), 404
        return render_template("index.html"), 404

    # ------------------------------------------------------------------ pages
    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/api/health")
    def health():
        return jsonify(
            {
                "ok": True,
                "service": "ci-shard-retire-drill",
                "time": now_iso(),
                "mode": manager.coord.get_kv("routing_mode", "dual"),
            }
        )

    @app.get("/api/state")
    def get_state():
        return jsonify(manager.snapshot())

    # --------------------------------------------------------------- reports
    @app.post("/api/report")
    def report_increment():
        data = _payload()
        entry = str(data.get("entry", "")).strip().lower()
        artifact = str(data.get("artifact", "")).strip()
        note = str(data.get("note", "")).strip()[:200]
        client_ts = str(data.get("client_ts", "")).strip()[:64]

        if entry not in SHARD_NAMES:
            raise ValidationError(f"entry 必须是 {', '.join(SHARD_NAMES)} 之一")
        if not artifact:
            raise ValidationError("artifact 不能为空（CI 制品名，例如 ci-build-1234.tar.gz）")
        if len(artifact) > 200:
            raise ValidationError("artifact 最长 200 字符")
        byte_count = _as_int(data.get("bytes"), "bytes", minimum=0, maximum=10**15)

        event_id = str(data.get("event_id", "")).strip()
        if not event_id:
            event_id = new_event_id()
        if len(event_id) > 128:
            raise ValidationError("event_id 最长 128 字符")

        policy = str(data.get("switch_policy", "normal")).strip().lower() or "normal"
        wait_timeout_ms = None
        if data.get("wait_timeout_ms") not in (None, ""):
            wait_timeout_ms = _as_int(
                data.get("wait_timeout_ms"), "wait_timeout_ms", minimum=50, maximum=30000
            )

        # 路由（切换中可能短等；超时抛 SwitchBusy -> 503，且尚未入账）。
        # ticket 覆盖“路由决策 -> 事务提交”整段窗口，切换合并前会排空
        # 目标分片上的在途令牌，杜绝旧库迟到写入漏并。
        shard_name, route_meta, ticket = manager.route_report(entry, policy, wait_timeout_ms)

        try:
            # 跨片幂等：同一 event_id 已入账则只返回确认，不再插入。
            existing = store.find_event_across(event_id)
            if existing is not None:
                if existing["artifact"] != artifact or int(existing["bytes"]) != byte_count:
                    raise ConflictError(
                        f"event_id {event_id} 已以不同载荷入账："
                        f"{existing['artifact']} / {existing['bytes']}B "
                        f"（本次 {artifact} / {byte_count}B）。幂等重放必须使用相同载荷。"
                    )
                return jsonify(
                    {
                        "ok": True,
                        "accounted": True,
                        "duplicate": True,
                        "event_id": event_id,
                        "artifact": artifact,
                        "bytes": byte_count,
                        "entry": entry,
                        "routed_to": existing["_shard"],
                        **route_meta,
                        "message": "同一 event_id 已入账，本次为重放，未重复计数",
                    }
                ), 200

            outcome, row = store.shards[shard_name].insert(
                event_id=event_id,
                artifact=artifact,
                byte_count=byte_count,
                note=note,
                client_ts=client_ts,
                entry=entry,
            )
            if outcome == "duplicate" and row is not None:
                if row["artifact"] != artifact or int(row["bytes"]) != byte_count:
                    raise ConflictError(f"event_id {event_id} 已存在且载荷不一致")
                return jsonify(
                    {
                        "ok": True,
                        "accounted": True,
                        "duplicate": True,
                        "event_id": event_id,
                        "routed_to": shard_name,
                        **route_meta,
                        "message": "并发重放命中已入账记录，未重复计数",
                    }
                ), 200

            return jsonify(
                {
                    "ok": True,
                    "accounted": True,
                    "duplicate": False,
                    "event_id": event_id,
                    "artifact": artifact,
                    "bytes": byte_count,
                    "entry": entry,
                    "routed_to": shard_name,
                    "committed": True,
                    **route_meta,
                }
            ), 201
        finally:
            ticket.release()

    # ---------------------------------------------------------------- query
    @app.get("/api/totals")
    def get_totals():
        artifact = request.args.get("artifact", "").strip()
        # 读租约覆盖“选分片 -> 逐片读完”全程：与 detach 移库互斥，
        # 保证查询不会读到一半时另一片被移走，且查询开始前已提交的
        # 增量全部进入本次去重汇总（每笔只计一次）。
        with manager.read_lease():
            result = manager.store.federated_totals(manager.readable_shard_names())
            if artifact:
                match = next(
                    (a for a in result["artifacts"] if a["artifact"] == artifact), None
                )
                payload: dict[str, Any] = {
                    "ok": True,
                    "artifact": artifact,
                    "found": match is not None,
                    "total_bytes": match["total_bytes"] if match else 0,
                    "unique_events": match["unique_events"] if match else 0,
                    "by_entry": match["by_entry"] if match else None,
                    "duplicates_collapsed": result["duplicates_collapsed"],
                    "conflicts": result["conflicts"],
                    "read_shards": result["read_shards"],
                }
                return jsonify(payload)
            return jsonify({"ok": True, **result})

    @app.get("/api/increments")
    def list_increments():
        artifact = request.args.get("artifact", "").strip()
        limit = _as_int(request.args.get("limit", 50), "limit", minimum=1, maximum=500)
        rows: list[dict[str, Any]] = []
        with manager.read_lease():
            for name in manager.readable_shard_names():
                for row in store.shards[name].all_rows():
                    row["physical_shard"] = name
                    rows.append(row)
        if artifact:
            rows = [r for r in rows if r["artifact"] == artifact]
        rows.sort(key=lambda r: (r.get("created_at", ""), int(r.get("_rowid", 0))), reverse=True)
        return jsonify({"ok": True, "count": len(rows[:limit]), "items": rows[:limit]})

    # ------------------------------------------------------------ retirement
    @app.post("/api/retire/start")
    def retire_start():
        data = _payload()
        target = str(data.get("target", "")).strip().lower()
        op = manager.start_retirement(target)
        return jsonify({"ok": True, "op": op, "state": manager.snapshot()}), 201

    @app.post("/api/retire/<op_id>/resume")
    def retire_resume(op_id: str):
        data = _payload()
        delay = data.get("switch_delay_ms")
        delay_val = _as_int(delay, "switch_delay_ms", minimum=0, maximum=60000) if delay not in (None, "") else None
        inject = bool(data.get("inject_failure", False))
        stage = data.get("fail_stage")
        op = manager.resume(
            op_id,
            switch_delay_ms=delay_val,
            inject_failure=inject,
            fail_stage=str(stage) if stage else None,
        )
        return jsonify({"ok": True, "op": op, "state": manager.snapshot()})

    @app.post("/api/retire/<op_id>/fail")
    def retire_fail(op_id: str):
        data = _payload()
        reason = str(data.get("reason", "")).strip() or None
        op = manager.request_fail(op_id, reason)
        return jsonify({"ok": True, "op": op, "state": manager.snapshot()})

    @app.post("/api/retire/<op_id>/detach")
    def retire_detach(op_id: str):
        result = manager.detach(op_id)
        return jsonify({"ok": True, **result, "state": manager.snapshot()})

    @app.get("/api/ops")
    def list_ops():
        return jsonify({"ok": True, "ops": coord.list_ops(50)})

    # ------------------------------------------------------------- demo data
    @app.post("/api/seed")
    def seed_demo():
        """生成一组示例增量，方便打开页面即看到双分片计量。"""
        import random

        rng = random.Random(20261204)
        samples = [
            ("ci-build-1024", "ci-artifact/app-linux-x64.tar.gz", 18_432_000),
            ("ci-build-1024", "ci-artifact/app-linux-arm64.tar.gz", 17_900_000),
            ("ci-build-1025", "ci-artifact/sdk.zip", 4_210_000),
            ("ci-build-1026", "ci-artifact/frontend-dist.tar.gz", 2_860_000),
            ("ci-cache", "ci-cache/node-modules.tar.zst", 96_500_000),
            ("ci-cache", "ci-cache/pypi-wheels.tar.zst", 61_200_000),
        ]
        created = []
        # 每个制品的增量交错落到两个入口，模拟两个下载进程。
        for i, (batch, artifact, base) in enumerate(samples):
            entry = SHARD_NAMES[i % 2]
            event_id = f"evt-seed-{i+1:03d}-{batch}"
            # 重置后重复 seed 时用固定 ID 触发幂等，不会重复计数。
            # 直接写入路径同样登记在途令牌，切换合并前会被排空。
            with manager.write_ticket(entry):
                outcome, _ = store.shards[entry].insert(
                    event_id=event_id,
                    artifact=artifact,
                    byte_count=base + rng.randint(-50_000, 50_000),
                    note="示例流量",
                    entry=entry,
                )
            created.append({"event_id": event_id, "entry": entry, "outcome": outcome})
        return jsonify({"ok": True, "created": created, "state": manager.snapshot()}), 201

    @app.post("/api/admin/reset")
    def admin_reset():
        manager.reset()
        manager.store.init_all()
        return jsonify({"ok": True, "state": manager.snapshot()})

    return app


def create_app_default() -> Flask:
    return create_app()
