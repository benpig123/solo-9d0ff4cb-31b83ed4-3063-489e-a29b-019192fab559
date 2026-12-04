"""分片退役状态机与上报路由。

状态/阶段：

    dual（路由模式）
      └─ start(target) -> op=Paused（生效前检查点；双分片仍正常读写）
             ├─ fail()                       -> op=Failed，模式保持/恢复 dual
             └─ resume() -> 后台线程：
                    Draining（切换窗口，report 可 wait/redirect，可被 abort）
                      -> Merging（目标库幂等合并进保留库，单事务）
                      -> Completed（路由模式 retired，全部入口转保留库）
                    任一步故障/中止 -> Failed + 模式回滚 dual（双分片恢复）

关键语义：
* Paused 期间退役尚未生效，两个入口的上报都写各自分片；
* Draining 期间，发往退役入口的上报可选 ``wait``（短等切流结果，
  超时返回 503 且不入账）或 ``redirect``（立即写保留库）；
* 故障回滚后，wait 中被唤醒的上报改投恢复后的“本入口库”；
  已提交的上报（含 redirect 到保留库的）一律保留并计入总量；
* Completed 后由调用方 detach 移走退役库文件，重启后仅凭
  coordinator.db + 保留库即可查全量、继续上报。
"""

from __future__ import annotations

import json
import threading
import time
import uuid
from typing import Any, Optional

from .config import SHARD_NAMES, SHARD_LABELS, Config
from .errors import NotFoundError, RetirementFault, RetirementStateError, SwitchBusy
from .storage import Coordinator, ShardStore, now_iso


class RetirementManager:
    def __init__(self, store: ShardStore, coord: Coordinator, config: Config):
        self.store = store
        self.coord = coord
        self.config = config
        # Condition 的默认锁是 RLock，允许同一线程重入。
        self.cond = threading.Condition()
        self.abort_events: dict[str, threading.Event] = {}
        self._workers: list[threading.Thread] = []
        self.boot_notes: list[str] = []

    # ------------------------------------------------------------------ boot
    def bootstrap(self) -> None:
        mode = self.coord.get_kv("routing_mode")
        if not mode:
            self.coord.set_kv("routing_mode", "dual")
            mode = "dual"
        if mode == "retired":
            # 退役库可能已被移走：绝不能在这里把它重新创建成空库；
            # 只初始化保留库（历史已合并在内）。
            retained = self.coord.get_kv("retained_shard")
            if retained not in SHARD_NAMES:
                retained = "b"
            self.store.init_all((retained,))
        else:
            self.store.init_all()
        self._recover_on_boot()

    def _recover_on_boot(self) -> None:
        """进程重启后恢复控制面：切换中断的操作判定失败并回到双分片。"""
        mode = self.coord.get_kv("routing_mode", "dual")
        active_id = self.coord.get_kv("active_op_id", "") or ""
        op = self.coord.get_op(active_id) if active_id else None
        if mode == "switching" or (op is not None and op["phase"] in ("draining", "merging")):
            if op is not None and op["phase"] in ("draining", "merging"):
                self.coord.update_op(
                    op["id"],
                    phase="failed",
                    error="服务/容器重启导致切换线程中断；启动时已恢复双分片读写，已提交数据不受影响",
                )
                self.boot_notes.append(f"操作 {op['id']} 因重启中断，已回滚双分片")
            self.coord.set_kv("routing_mode", "dual")
            self.coord.set_kv("active_op_id", "")
        elif op is not None and op["phase"] == "paused":
            # 暂停检查点是持久化的，重启后仍可继续/模拟失败。
            self.boot_notes.append(f"检测到停在检查点的退役操作 {op['id']}，可继续")

    # -------------------------------------------------------------- routing
    def route_report(
        self,
        entry: str,
        policy: str = "normal",
        wait_timeout_ms: Optional[int] = None,
    ) -> tuple[str, dict[str, Any]]:
        """决定一条上报写入哪个物理分片。

        返回 ``(shard_name, route_meta)``；短等超时抛 :class:`SwitchBusy`。
        """
        if entry not in SHARD_NAMES:
            from .errors import ValidationError

            raise ValidationError(f"未知入口 {entry!r}，可选：{', '.join(SHARD_NAMES)}")

        policy = policy or "normal"
        if policy not in ("normal", "wait", "redirect"):
            from .errors import ValidationError

            raise ValidationError("switch_policy 必须是 normal / wait / redirect")

        timeout_ms = int(wait_timeout_ms or self.config.default_wait_timeout_ms)
        timeout_ms = max(50, min(timeout_ms, self.config.max_wait_timeout_ms))

        with self.cond:
            mode = self.coord.get_kv("routing_mode", "dual")

            if mode == "dual":
                return entry, {
                    "route": "home",
                    "mode": "dual",
                    "message": "双分片运行中，写入本入口对应的分片库",
                }

            if mode == "retired":
                retained = self.coord.get_kv("retained_shard")
                if retained not in SHARD_NAMES:  # 防御：状态损坏时回到本入口
                    return entry, {"route": "home", "mode": "retired?"}
                return retained, {
                    "route": "all_to_retained",
                    "mode": "retired",
                    "message": f"退役已生效，入口 {entry} 的上报转入保留库 {retained}",
                }

            # mode == switching
            op = self._active_op_locked()
            target = op["target"] if op else None
            retained = op["retained"] if op else self.coord.get_kv("retained_shard")
            if entry != target or target is None:
                return entry, {
                    "route": "home",
                    "mode": "switching",
                    "message": "切换期间保留入口照常写本库",
                }

            # 发往“正在退役的入口”
            if policy == "redirect":
                return retained, {
                    "route": "redirect_to_retained",
                    "mode": "switching",
                    "message": f"切换窗口：上报立即转到保留库 {retained}",
                }

            if policy == "normal":
                # 默认策略也做一次短等，给切换一个完成窗口；超时则明确 503。
                pass

            deadline = time.monotonic() + timeout_ms / 1000.0
            while self.coord.get_kv("routing_mode", "dual") == "switching":
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise SwitchBusy(timeout_ms)
                self.cond.wait(timeout=min(remaining, 0.2))

            final_mode = self.coord.get_kv("routing_mode", "dual")
            if final_mode == "retired":
                ret = self.coord.get_kv("retained_shard", retained)
                return ret, {
                    "route": "waited_then_retained",
                    "mode": "retired",
                    "waited_ms": timeout_ms,
                    "message": f"短等后切换成功，上报写入保留库 {ret}",
                }
            # 切换失败回滚 -> 双分片恢复，改投本入口库
            return entry, {
                "route": "waited_then_restored_home",
                "mode": "dual",
                "waited_ms": timeout_ms,
                "message": "短等后切换失败并回滚双分片，上报改回本入口库",
            }

    def _active_op_locked(self) -> Optional[dict[str, Any]]:
        active_id = self.coord.get_kv("active_op_id", "") or ""
        if not active_id:
            return None
        return self.coord.get_op(active_id)

    # ---------------------------------------------------------- retirement
    def start_retirement(self, target: str) -> dict[str, Any]:
        if target not in SHARD_NAMES:
            from .errors import ValidationError

            raise ValidationError(f"要退役的分片必须是 {', '.join(SHARD_NAMES)} 之一")
        with self.cond:
            if self.coord.get_kv("routing_mode", "dual") == "retired":
                raise RetirementStateError(
                    "已有分片退役生效，当前为保留单库运行；如需重新演练，请先“重置演练数据”"
                )
            active = self._active_op_locked()
            if active is not None and active["phase"] in ("paused", "draining", "merging"):
                raise RetirementStateError(
                    f"已有进行中的退役操作 {active['id']}（阶段 {active['phase']}），"
                    "请先继续、模拟失败或等待其结束"
                )
            retained = "b" if target == "a" else "a"
            op_id = "ret-" + uuid.uuid4().hex[:12]
            ts = now_iso()
            op = self.coord.create_op(
                id=op_id,
                target=target,
                retained=retained,
                phase="paused",
                policy="wait",
                switch_delay_ms=self.config.switch_delay_ms,
                wait_timeout_ms=self.config.default_wait_timeout_ms,
                inject_failure=0,
                fail_stage=None,
                abort_requested=0,
                error=None,
                detail={
                    "checkpoint": "paused_before_cutover",
                    "message": "已停在退役生效前检查点：此时仍为双分片读写，可查询、上报，可继续或模拟失败",
                },
                created_at=ts,
                updated_at=ts,
            )
            self.coord.set_kv("active_op_id", op_id)
            self.abort_events[op_id] = threading.Event()
            self.cond.notify_all()
            return op

    def resume(
        self,
        op_id: str,
        switch_delay_ms: Optional[int] = None,
        inject_failure: bool = False,
        fail_stage: Optional[str] = None,
    ) -> dict[str, Any]:
        with self.cond:
            op = self.coord.get_op(op_id)
            if op is None:
                raise NotFoundError(f"退役操作 {op_id} 不存在")
            if op["phase"] != "paused":
                raise RetirementStateError(
                    f"操作当前阶段为 {op['phase']}，只有 paused 检查点可以继续"
                )
            if switch_delay_ms is None:
                delay = int(op["switch_delay_ms"])
            else:
                delay = max(0, min(int(switch_delay_ms), 60000))
            stage = (fail_stage or "drain").strip()
            if stage not in ("drain", "merge", "cutover"):
                from .errors import ValidationError

                raise ValidationError("fail_stage 必须是 drain / merge / cutover")
            self.abort_events.setdefault(op_id, threading.Event())
            self.coord.update_op(
                op_id,
                phase="draining",
                switch_delay_ms=delay,
                inject_failure=1 if inject_failure else 0,
                fail_stage=stage if inject_failure else None,
                abort_requested=0,
                error=None,
                updated_at=now_iso(),
            )
            self.coord.set_kv("routing_mode", "switching")
            self.cond.notify_all()
            op = self.coord.get_op(op_id)

        worker = threading.Thread(
            target=self._run_switch,
            args=(op_id, delay, bool(inject_failure), stage),
            name=f"retire-{op_id}",
            daemon=True,
        )
        self._workers.append(worker)
        worker.start()
        return op

    def request_fail(self, op_id: str, reason: Optional[str] = None) -> dict[str, Any]:
        """模拟失败 / 中止。

        * paused 阶段：立即回滚（退役从未生效）；
        * draining/merging：置中止事件，后台线程在检查点回滚。
        """
        with self.cond:
            op = self.coord.get_op(op_id)
            if op is None:
                raise NotFoundError(f"退役操作 {op_id} 不存在")
            phase = op["phase"]
            if phase in ("completed", "failed"):
                raise RetirementStateError(f"操作已终态（{phase}），不能再模拟失败")
            if phase == "paused":
                return self._rollback_locked(
                    op_id, reason or "值班员在生效前检查点模拟失败：退役取消，保持双分片"
                )
            event = self.abort_events.get(op_id)
            if event is not None:
                event.set()
            self.coord.update_op(
                op_id,
                abort_requested=1,
                error=reason or "值班员在切换窗口请求中止",
                updated_at=now_iso(),
            )
            self.cond.notify_all()
            return self.coord.get_op(op_id)  # type: ignore[return-value]

    def detach(self, op_id: str) -> dict[str, Any]:
        """退役成功后把退役库文件移到归档目录。"""
        with self.cond:
            op = self.coord.get_op(op_id)
            if op is None:
                raise NotFoundError(f"退役操作 {op_id} 不存在")
            if op["phase"] != "completed":
                raise RetirementStateError("只有已完成的退役操作才能移走退役库")
            if self.coord.get_kv("routing_mode") != "retired":
                raise RetirementStateError("路由模式不是 retired，不能移走分片")
            target = op["target"]
            moved = self.store.detach_shard(target, self.config.archive_dir)
            detail = dict(op.get("detail") or {})
            detail["detached"] = {"at": now_iso(), "files": moved}
            self.coord.update_op(
                op_id, detail=detail, updated_at=now_iso()
            )
            self.coord.set_kv(f"detached_{target}", "1")
            self.cond.notify_all()
            return {
                "op_id": op_id,
                "target": target,
                "moved_files": moved,
                "archive_dir": str(self.config.archive_dir),
                "already_detached": not moved,
            }

    def reset(self) -> None:
        with self.cond:
            active = self._active_op_locked()
            if active is not None and active["phase"] in ("paused", "draining", "merging"):
                raise RetirementStateError(
                    f"存在进行中的退役操作 {active['id']}，请先结束后再重置"
                )
            self.store.reset_files()
            self.coord._init_schema()  # 重新建表（文件已删）
            self.coord.set_kv("routing_mode", "dual")
            self.coord.set_kv("active_op_id", "")
            self.abort_events.clear()
            self.cond.notify_all()

    # ------------------------------------------------------------- internals
    def _set_phase(self, op_id: str, phase: str) -> None:
        with self.cond:
            self.coord.update_op(op_id, phase=phase, updated_at=now_iso())
            self.cond.notify_all()

    def _rollback_locked(self, op_id: str, error: str) -> dict[str, Any]:
        """调用方须持有 self.cond（Condition 默认 RLock，可重入）。"""
        op = self.coord.get_op(op_id)
        if op is not None and op["phase"] == "completed":
            return op
        self.coord.update_op(
            op_id, phase="failed", error=error, updated_at=now_iso()
        )
        self.coord.set_kv("routing_mode", "dual")
        self.coord.set_kv("active_op_id", "")
        self.cond.notify_all()
        return self.coord.get_op(op_id)  # type: ignore[return-value]

    def _rollback(self, op_id: str, error: str) -> None:
        with self.cond:
            self._rollback_locked(op_id, error)
        self.abort_events.pop(op_id, None)

    def _run_switch(
        self, op_id: str, delay_ms: int, inject_failure: bool, fail_stage: str
    ) -> None:
        try:
            event = self.abort_events.get(op_id)
            # 1) 切换窗口（drain）：给交错上报留出时间，可被中止。
            delay_s = max(0, delay_ms) / 1000.0
            deadline = time.monotonic() + delay_s
            while time.monotonic() < deadline:
                if event is not None and event.is_set():
                    raise RetirementFault("收到中止请求：切换窗口中止，恢复双分片读写")
                time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
            if event is not None and event.is_set():
                raise RetirementFault("收到中止请求：切换窗口中止，恢复双分片读写")
            if inject_failure and fail_stage == "drain":
                raise RetirementFault("注入故障：切换窗口中断（模拟下载进程连接异常）")

            # 2) 合并：目标库 -> 保留库，单事务、幂等。
            #    ShardDB.merge_from(src) 把 src 的行合并进 self（保留库）。
            self._set_phase(op_id, "merging")
            op = self.coord.get_op(op_id)
            assert op is not None
            merge_info = self.store.shards[op["retained"]].merge_from(
                self.store.shards[op["target"]],
                fault="merge" if inject_failure and fail_stage == "merge" else None,
                abort_check=event.is_set if event is not None else None,
            )
            if event is not None and event.is_set():
                raise RetirementFault("收到中止请求：合并完成后切流前中止，恢复双分片")
            if inject_failure and fail_stage == "cutover":
                raise RetirementFault("注入故障：切流状态提交失败，回滚为双分片")

            # 3) 生效：先落路由状态再通知等待中的上报。
            with self.cond:
                self.coord.set_kv("routing_mode", "retired")
                self.coord.set_kv("retired_shard", op["target"])
                self.coord.set_kv("retained_shard", op["retained"])
                self.coord.set_kv("active_op_id", "")
                detail = dict(op.get("detail") or {})
                detail.update(
                    {
                        "cutover_at": now_iso(),
                        "merge": merge_info,
                        "message": "退役已生效：历史增量已幂等合并进保留库，全部入口转保留库",
                    }
                )
                self.coord.update_op(
                    op_id,
                    phase="completed",
                    error=None,
                    detail=detail,
                    updated_at=now_iso(),
                )
                self.cond.notify_all()
        except RetirementFault as exc:
            self._rollback(op_id, str(exc))
        except Exception as exc:  # noqa: BLE001 - 后台线程必须兜底并回滚
            self._rollback(op_id, f"切换过程发生未预期错误：{type(exc).__name__}: {exc}")
        finally:
            self.abort_events.pop(op_id, None)

    # ------------------------------------------------------------- snapshot
    def snapshot(self) -> dict[str, Any]:
        mode = self.coord.get_kv("routing_mode", "dual") or "dual"
        active_id = self.coord.get_kv("active_op_id", "") or ""
        active = self.coord.get_op(active_id) if active_id else None
        recent = self.coord.list_ops(10)
        latest = recent[0] if recent else None
        retired_target = self.coord.get_kv("retired_shard")
        retained = self.coord.get_kv("retained_shard")

        shards: list[dict[str, Any]] = []
        for name in SHARD_NAMES:
            shard = self.store.shards[name]
            stats = shard.stats()
            status = "active"
            if mode == "retired" and name == retired_target:
                status = "retired_detached" if not stats["exists"] else "retired_pending_detach"
            elif mode == "switching" and active is not None and name == active["target"]:
                status = "switching_target"
            shards.append(
                {
                    "name": name,
                    "label": SHARD_LABELS[name],
                    "status": status,
                    **stats,
                }
            )

        return {
            "ok": True,
            "mode": mode,
            "active_op": active,
            "latest_op": latest,
            "ops": recent,
            "shards": shards,
            "retired_shard": retired_target,
            "retained_shard": retained,
            "config": {
                "switch_delay_ms": self.config.switch_delay_ms,
                "default_wait_timeout_ms": self.config.default_wait_timeout_ms,
                "max_wait_timeout_ms": self.config.max_wait_timeout_ms,
            },
            "data_dir": str(self.config.data_dir),
            "archive_dir": str(self.config.archive_dir),
            "server_time": now_iso(),
            "boot_notes": self.boot_notes,
        }

    def readable_shard_names(self) -> tuple[str, ...]:
        """总量查询应读取的物理分片：退役后只读保留库（历史已合并）。"""
        mode = self.coord.get_kv("routing_mode", "dual") or "dual"
        if mode == "retired":
            retained = self.coord.get_kv("retained_shard")
            if retained in SHARD_NAMES:
                return (retained,)
        return SHARD_NAMES
