#!/usr/bin/env python3
"""三类“漏计”竞态的专项回归（真实 Flask 子进程 + 真实 SQLite 文件）。

覆盖任务要求的三个交错场景：

1. ``late-report`` 迟到上报：一条发往退役入口的上报在切流前已完成路由、
   但写入被外部写锁卡住（模拟旧库请求未结束）；切换线程必须在合并前
   排空该在途令牌。随后释放锁，断言这笔 201 成功的增量随合并进入保留库、
   移库 + 真实重启后仍可查到且只计一次；同时断言等待期间保留入口 B 的
   新上报秒级完成（排空只等目标分片，不阻塞保留入口）。
2. ``query-detach`` 查询撞上移库：制品的全部金丝雀事件先提交，随后
   4 个查询线程在 resume -> 合并 -> detach 的整个窗口内持续查询；
   每一次查询都必须返回完整总量/事件数，不得有短少或异常；多轮并
   每轮真实重启核对持久化。
3. ``cutover-failure`` 切流失败：在 ``fail_stage=cutover``（合并已提交、
   切流状态提交前注入故障）下并发 redirect/wait/normal 上报；断言操作
   failed、模式恢复 dual、三条已确认上报全部可查（3170/5），物理分布
   符合预期；随后双分片恢复后的新上报照常，再次退役成功 -> 移库 ->
   重启后总量不变。

用法：
    python scripts/race_test.py
（需要 Flask；与 self_test.py 一样会自行拉起 ``python -m drill.server``
子进程，仅依赖标准库 + 被测环境的 Flask。）
退出码 0 表示全部断言通过。
"""

from __future__ import annotations

import os
import sqlite3
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from self_test import Checker, Server, http, parallel  # noqa: E402


def wait_total(s: Server, artifact: str, want_bytes: int, want_events: int,
               timeout: float = 15.0) -> dict:
    """轮询指定制品总量直到达到期望值；返回最后一次查询结果。"""
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        _, q = http("GET", s.base, f"/api/totals?artifact={artifact}")
        last = q
        if q.get("total_bytes") == want_bytes and q.get("unique_events") == want_events:
            return q
        time.sleep(0.1)
    return last


def archive_artifact_sum(data_dir: Path, artifact: str) -> tuple[int, int]:
    archives = list((data_dir / "retired").glob("shard_a.retired-*.db"))
    assert archives, "retired/ 下应有归档库"
    con = sqlite3.connect(f"file:{archives[0]}?mode=ro", uri=True, timeout=5)
    try:
        row = con.execute(
            "SELECT COALESCE(SUM(bytes),0), COUNT(*) FROM increments WHERE artifact=?",
            (artifact,),
        ).fetchone()
        return int(row[0]), int(row[1])
    finally:
        con.close()


# ----------------------------------------------------------- 1) late report
def race_late_report(s: Server, c: Checker):
    print("\n=== 竞态 1：迟到上报（切流前选中旧库、合并后才落账）+ 保留入口不被阻塞 ===")
    tag = f"race-late-{int(time.time())}"
    art = f"art-{tag}"

    st, d = http("POST", s.base, "/api/report",
                 {"entry": "a", "artifact": art, "bytes": 100, "event_id": f"{tag}-base"})
    c.require(st == 201 and d.get("routed_to") == "a", "基线事件 base=100 入账 A")

    op = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    oid = op["id"]

    # 用一个外部 RESERVED 写锁卡住 shard_a：让“已路由到 A”的迟到上报
    # 阻塞在 INSERT 上，精确模拟“旧库请求还没结束”。
    lock = sqlite3.connect(str(s.data_dir / "shard_a.db"), timeout=5)
    lock.execute("PRAGMA busy_timeout=0")
    lock.execute("BEGIN IMMEDIATE")

    box: dict = {}

    def late_report():
        box["late"] = http(
            "POST", s.base, "/api/report",
            {"entry": "a", "artifact": art, "bytes": 777, "event_id": f"{tag}-late",
             "switch_policy": "normal"},
        )

    t_late = threading.Thread(target=late_report, daemon=True)
    t_late.start()
    time.sleep(1.0)  # 让迟到请求完成路由并阻塞在 A 的写锁上

    # 旧库请求在途期间，保留入口 B 的上报必须秒级完成（此时还在 paused/dual）。
    t0 = time.time()
    st_b1, d_b1 = http("POST", s.base, "/api/report",
                       {"entry": "b", "artifact": art, "bytes": 222, "event_id": f"{tag}-b-before"})
    dt_b1 = time.time() - t0
    c.check(st_b1 == 201 and d_b1.get("routed_to") == "b" and dt_b1 < 5.0,
            f"A 请求被锁卡住时，保留入口 B 上报 222 仍快速入账（{dt_b1*1000:.0f}ms, status={st_b1}）")

    # 开始切换（窗口 0ms）。修复后的切换线程会在合并前阻塞等待 A 的在途令牌。
    st, d = http("POST", s.base, f"/api/retire/{oid}/resume", {"switch_delay_ms": 0})
    c.check(st == 200 and d["op"]["phase"] == "draining", "resume 进入 draining")

    time.sleep(0.6)
    # 排空等待期间（切换中）再从保留入口 B 上报一笔，验证排空屏障不挡保留入口。
    t0 = time.time()
    st_b2, d_b2 = http("POST", s.base, "/api/report",
                       {"entry": "b", "artifact": art, "bytes": 333, "event_id": f"{tag}-b-drain",
                        "switch_policy": "normal"})
    dt_b2 = time.time() - t0
    c.check(st_b2 == 201 and d_b2.get("routed_to") == "b" and dt_b2 < 5.0,
            f"排空 A 在途写入期间，保留入口 B 的切换中上报 333 照常写 B（{dt_b2*1000:.0f}ms）")

    # 确认切换尚未越过排空点（操作仍未 completed），然后释放 A 写锁。
    op_mid = s.get_op(oid)
    c.check(op_mid is not None and op_mid["phase"] in ("draining", "merging"),
            f"释放锁前切换停在排空/合并阶段（phase={op_mid['phase'] if op_mid else None}）")

    lock.commit()
    lock.close()
    t_late.join(timeout=20)
    st_late, d_late = box.get("late", (None, {}))
    c.check(st_late == 201 and d_late.get("committed") is True,
            f"迟到上报在锁释放后提交并收到成功回执（status={st_late}, routed_to={d_late.get('routed_to')}）")

    op_done = s.wait_phase(oid)
    c.require(op_done["phase"] == "completed",
              f"排空迟到写入后切换完成（phase={op_done['phase']}, error={op_done.get('error')}）")
    merge = (op_done.get("detail") or {}).get("merge") or {}
    c.check(merge.get("source_events") == 2 and merge.get("inserted") == 2,
            f"合并把 A 的 base+late 共 2 条幂等复制进 B（merge={merge}）")

    # 100(base,A) + 777(late,A) + 222(B) + 333(B) = 1432 / 4
    q = wait_total(s, art, 1432, 4)
    c.check(q.get("total_bytes") == 1432 and q.get("unique_events") == 4,
            f"迟到的 777 已被排空纳入合并：权威总量 1432/4（实际 {q.get('total_bytes')}/{q.get('unique_events')}，read={q.get('read_shards')}）")

    # 同 ID 重放仍幂等，不重复计数。
    st, d = http("POST", s.base, "/api/report",
                 {"entry": "a", "artifact": art, "bytes": 777, "event_id": f"{tag}-late"})
    c.check(st == 200 and d.get("duplicate") is True, "迟到事件同 ID 重放被幂等去重")
    q = wait_total(s, art, 1432, 4)
    c.check(q.get("total_bytes") == 1432, "重放后总量仍为 1432（每笔只算一次）")

    # 移库 + 真实重启后仍能查到。
    det = s.req("POST", f"/api/retire/{oid}/detach", {})
    c.check(any("shard_a.retired-" in p for p in det.get("moved_files", [])), "退役库 A 已移到归档目录")
    s.restart()
    snap = s.req("GET", "/api/state")
    c.check(snap["mode"] == "retired" and snap["retained_shard"] == "b", "重启后控制面仍为 retired/A→B")
    q = wait_total(s, art, 1432, 4)
    c.check(q.get("total_bytes") == 1432 and q.get("unique_events") == 4,
            f"移库+重启后迟到增量仍可查：1432/4（实际 {q.get('total_bytes')}/{q.get('unique_events')}）")

    r1 = s.req("POST", "/api/report",
               {"entry": "a", "artifact": art, "bytes": 9, "event_id": f"{tag}-post-a"})
    r2 = s.req("POST", "/api/report",
               {"entry": "b", "artifact": art, "bytes": 1, "event_id": f"{tag}-post-b"})
    c.check(r1["routed_to"] == "b" and r2["routed_to"] == "b", "重启后两个入口的新上报都写入保留库 B")
    q = wait_total(s, art, 1442, 6)
    c.check(q.get("total_bytes") == 1442 and q.get("unique_events") == 6,
            f"重启后新上报计入：1442/6（实际 {q.get('total_bytes')}/{q.get('unique_events')}）")

    arch_bytes, arch_events = archive_artifact_sum(s.data_dir, art)
    c.check((arch_bytes, arch_events) == (877, 2),
            f"归档的 A 库完好且含 base+late=877/2（实际 {arch_bytes}/{arch_events}）")


# ----------------------------------------------------------- 2) query vs detach
def race_query_detach(s: Server, c: Checker):
    print("\n=== 竞态 2：总量查询轰炸撞上移库（多轮 + 真实重启） ===")
    for cycle in range(3):
        tag = f"qcoll-{cycle}-{int(time.time()*1000) % 100000}"
        art = f"art-{tag}"
        plan = [("a", i, 100 + i) for i in range(5)] + [("b", i, 200 + i) for i in range(4)]
        want_bytes = sum(b for _, _, b in plan)
        want_events = len(plan)
        for entry, i, b in plan:
            st, d = http("POST", s.base, "/api/report",
                         {"entry": entry, "artifact": art, "bytes": b, "event_id": f"{tag}-{entry}{i}"})
            c.require(st == 201, f"cycle{cycle} 金丝雀事件 {tag}-{entry}{i} 提交成功")

        op = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
        oid = op["id"]

        findings: list = []
        qcount = [0]
        stop = threading.Event()

        def query_loop():
            while not stop.is_set():
                qcount[0] += 1
                try:
                    st, q = http("GET", s.base, f"/api/totals?artifact={art}", timeout=10)
                    if (st != 200 or q.get("total_bytes") != want_bytes
                            or q.get("unique_events") != want_events):
                        findings.append((st, q.get("total_bytes"), q.get("unique_events"),
                                         q.get("read_shards"), q.get("code")))
                except Exception as exc:  # noqa: BLE001
                    findings.append(("exc", repr(exc)))

        threads = [threading.Thread(target=query_loop, daemon=True) for _ in range(4)]
        for t in threads:
            t.start()
        time.sleep(0.05)
        st, d = http("POST", s.base, f"/api/retire/{oid}/resume", {"switch_delay_ms": 250})
        c.check(st == 200, f"cycle{cycle} resume 成功")
        op_done = s.wait_phase(oid)
        c.require(op_done["phase"] == "completed",
                  f"cycle{cycle} 切换完成（{op_done['phase']}: {op_done.get('error')}）")

        # 查询线程继续跑着的时候移库，制造正面碰撞。
        det = s.req("POST", f"/api/retire/{oid}/detach", {})
        c.check(bool(det.get("moved_files")), f"cycle{cycle} detach 移动退役库")
        time.sleep(0.8)  # 让查询覆盖移库后的窗口
        stop.set()
        for t in threads:
            t.join(timeout=15)

        c.check(qcount[0] >= 20, f"cycle{cycle} 并发查询样本充足（{qcount[0]} 次）")
        c.check(not findings,
                f"cycle{cycle} 碰撞窗口内 {qcount[0]} 次查询全部完整返回 {want_bytes}/{want_events}"
                f"（异常/短少 {len(findings)} 个：{findings[:3]}）")

        q = wait_total(s, art, want_bytes, want_events)
        c.check(q.get("read_shards") == ["b"], f"cycle{cycle} 移库后查询只读保留库 B（read={q.get('read_shards')}）")

        s.restart()
        q = wait_total(s, art, want_bytes, want_events)
        c.check(q.get("total_bytes") == want_bytes and q.get("unique_events") == want_events,
                f"cycle{cycle} 移库+重启后总量完整 {want_bytes}/{want_events}（实际 {q.get('total_bytes')}/{q.get('unique_events')}）")

        # 回到双分片初始态，进入下一轮。
        st, d = http("POST", s.base, "/api/admin/reset", {})
        c.check(st == 200 and d.get("ok") is True, f"cycle{cycle} 重置演练数据以开始下一轮")


# ----------------------------------------------------------- 3) cutover failure
def race_cutover_failure(s: Server, c: Checker):
    print("\n=== 竞态 3：切流提交故障（合并已提交）-> 回滚双分片 -> 已确认字节可查 -> 再退役成功 ===")
    tag = f"cutfail-{int(time.time())}"
    art = f"art-{tag}"

    s.req("POST", "/api/report", {"entry": "a", "artifact": art, "bytes": 1000, "event_id": f"{tag}-a0"})
    s.req("POST", "/api/report", {"entry": "b", "artifact": art, "bytes": 2000, "event_id": f"{tag}-b0"})

    op = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    oid = op["id"]

    # 先 resume（模式同步切到 switching），再发交错上报，确保 wait/normal 进入等待。
    st, d = http("POST", s.base, f"/api/retire/{oid}/resume",
                 {"switch_delay_ms": 500, "inject_failure": True, "fail_stage": "cutover"})
    c.check(st == 200 and d["op"]["phase"] == "draining", "以 cutover 故障点开始切换")

    box: dict = {}

    def do_redir():
        box["redir"] = http("POST", s.base, "/api/report",
                            {"entry": "a", "artifact": art, "bytes": 77,
                             "event_id": f"{tag}-redir", "switch_policy": "redirect"})

    def do_wait():
        box["wait"] = http("POST", s.base, "/api/report",
                           {"entry": "a", "artifact": art, "bytes": 88,
                            "event_id": f"{tag}-wait", "switch_policy": "wait",
                            "wait_timeout_ms": 8000})

    def do_normal():
        box["normal"] = http("POST", s.base, "/api/report",
                             {"entry": "a", "artifact": art, "bytes": 5,
                              "event_id": f"{tag}-normal"})

    results, errors = parallel([do_redir, do_wait, do_normal])
    c.check(all(e is None for e in errors), f"切流故障交错并发无异常（errors={errors}）")

    op_done = s.wait_phase(oid)
    c.require(op_done["phase"] == "failed" and "切流" in (op_done.get("error") or ""),
              f"cutover 注入故障使操作 failed（{op_done.get('error')}）")
    snap = s.req("GET", "/api/state")
    c.check(snap["mode"] == "dual" and snap["active_op"] is None,
            f"切流失败后恢复双分片读写、无活动操作（mode={snap['mode']}）")

    sr, dr = box["redir"]
    sw, dw = box["wait"]
    sn, dn = box["normal"]
    c.check(sr == 201 and dr.get("routed_to") == "b" and dr.get("route") == "redirect_to_retained",
            f"故障窗口 redirect 已确认写入 B（status={sr}, route={dr.get('route')}）")
    c.check(sw == 201 and dw.get("routed_to") == "a"
            and dw.get("route") == "waited_then_restored_home",
            f"wait 上报被唤醒后改投恢复的 A 库（status={sw}, route={dw.get('route')}）")
    c.check(sn == 201 and dn.get("routed_to") == "a"
            and dn.get("route") == "waited_then_restored_home",
            f"默认 normal 上报回滚后写回 A（status={sn}, route={dn.get('route')}）")

    # 1000+2000+77+88+5 = 3170 / 5
    q = wait_total(s, art, 3170, 5)
    c.check(q.get("total_bytes") == 3170 and q.get("unique_events") == 5,
            f"切流失败后全部已确认字节照常可查：3170/5（实际 {q.get('total_bytes')}/{q.get('unique_events')}）")

    rows_a = {r["event_id"]: r["bytes"] for r in (sqlite_rows(s.data_dir, "a") or [])}
    rows_b = {r["event_id"]: r["bytes"] for r in (sqlite_rows(s.data_dir, "b") or [])}
    c.check(f"{tag}-a0" in rows_a and f"{tag}-wait" in rows_a and f"{tag}-normal" in rows_a,
            f"回滚后 A 物理含 a0/wait/normal（A ids={sorted(rows_a)}）")
    c.check(f"{tag}-b0" in rows_b and f"{tag}-redir" in rows_b and f"{tag}-a0" in rows_b,
            f"cutover 故障发生在合并提交之后：B 保留原 B 事件、redirect 事件与已合并的 a0 副本（B ids={sorted(rows_b)}）")
    c.check(q.get("duplicates_collapsed", 0) >= 1,
            f"跨片合并副本被 event_id 去重折叠（duplicates_collapsed={q.get('duplicates_collapsed')}），总量不重复")

    # 恢复双分片后新上报各回各家。
    r_a = s.req("POST", "/api/report",
                {"entry": "a", "artifact": art, "bytes": 42, "event_id": f"{tag}-after-a"})
    r_b = s.req("POST", "/api/report",
                {"entry": "b", "artifact": art, "bytes": 7, "event_id": f"{tag}-after-b"})
    c.check(r_a["routed_to"] == "a" and r_b["routed_to"] == "b", "恢复后 A/B 入口分别写回本库")
    q = wait_total(s, art, 3219, 7)
    c.check(q.get("total_bytes") == 3219 and q.get("unique_events") == 7,
            f"恢复后新上报计入：3219/7（实际 {q.get('total_bytes')}/{q.get('unique_events')}）")

    # 再次退役 A -> 成功（合并幂等，已存在的 a0 副本跳过）-> 移库 -> 重启。
    op2 = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    oid2 = op2["id"]
    s.req("POST", f"/api/retire/{oid2}/resume", {"switch_delay_ms": 200})
    op2_done = s.wait_phase(oid2)
    c.require(op2_done["phase"] == "completed", f"故障恢复后再次退役成功（{op2_done.get('error')}）")
    m2 = (op2_done.get("detail") or {}).get("merge") or {}
    c.check(m2.get("source_events") == 4 and m2.get("inserted") == 3,
            f"二次合并 A 的 4 条（a0/wait/normal/after-a），a0 已在 B 故新插入 3（merge={m2}）")
    q = wait_total(s, art, 3219, 7)
    c.check(q.get("total_bytes") == 3219, "二次退役合并后权威总量不变（幂等去重）")
    s.req("POST", f"/api/retire/{oid2}/detach", {})
    c.check(not (s.data_dir / "shard_a.db").exists(), "二次退役后 A 库已移走")
    s.restart()
    q = wait_total(s, art, 3219, 7)
    c.check(q.get("total_bytes") == 3219 and q.get("unique_events") == 7,
            f"切流失败恢复 -> 再退役 -> 移库 -> 重启全链路后 3219/7 仍完整（实际 {q.get('total_bytes')}/{q.get('unique_events')}）")


def sqlite_rows(data_dir: Path, shard: str):
    """与 self_test.db_rows 相同的只读物理核对（避免再导入私有函数）。"""
    path = data_dir / f"shard_{shard}.db"
    if not path.exists():
        return None
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
    try:
        rows = con.execute(
            "SELECT event_id, artifact, bytes, entry FROM increments ORDER BY rowid"
        ).fetchall()
        return [{"event_id": r[0], "artifact": r[1], "bytes": int(r[2]), "entry": r[3]}
                for r in rows]
    finally:
        con.close()


# ------------------------------------------------------------------- main
def run() -> int:
    try:
        import flask  # noqa: F401
    except ImportError:
        print("当前 Python 缺少 Flask。请使用安装了依赖的解释器（例如容器内或 "
              "PYTHONPATH 指向 flask 安装目录）后运行：python scripts/race_test.py")
        return 2

    scenarios = [
        ("late-report", race_late_report),
        ("query-detach", race_query_detach),
        ("cutover-failure", race_cutover_failure),
    ]
    total_pass = total_fail = 0
    for name, fn in scenarios:
        c = Checker(name)
        s = Server(f"race-{name}")
        try:
            fn(s, c)
        except Exception as exc:  # noqa: BLE001
            c.failures.append(f"场景异常中断：{type(exc).__name__}: {exc}")
            print(f"  \033[31mSCENARIO ERROR\033[0m  {type(exc).__name__}: {exc}")
            log = s.log_path.read_text(errors="replace")[-3000:] if s.log_path.exists() else ""
            print("  --- 服务器日志尾部 ---")
            print("\n".join("  | " + line for line in log.splitlines()[-40:]))
        finally:
            s.cleanup()
        total_pass += c.passes
        total_fail += len(c.failures)
        print(f"[{name}] 通过 {c.passes} 项，失败 {len(c.failures)} 项")

    print("\n" + "=" * 68)
    print(f"竞态专项自测汇总：断言通过 {total_pass}，失败 {total_fail}")
    if total_fail:
        print("存在失败项，请检查上方 FAIL 与服务器日志。")
        return 1
    print("三类竞态全部通过 ✅（迟到上报排空、查询撞移库、切流失败回滚）")
    return 0


if __name__ == "__main__":
    raise SystemExit(run())
