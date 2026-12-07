"""端到端场景：站点独立重启 + 两次回退，验证 I1~I5，并展示保留空间与停写成本。

运行：python -m blocksim.scenario
产物：run/ 下的 events.jsonl、metrics.json、report.md、report.svg
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any, Callable, Optional

from .cluster import ApiError, Cluster


def _read_site_stats(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]

RUN_DIR = Path(__file__).resolve().parent.parent / "run"
BUDGET = 600                 # 保留预算（字节），故意调小以便演示停写
PAYLOAD = "x" * 60           # 每个块版本 60 字节
BIG_PAYLOAD = "z" * 200

# ---------------------------------------------------------------------------
# 断言与日志
# ---------------------------------------------------------------------------


class Recorder:
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []
        self.checks: list[dict[str, Any]] = []
        self.metric_rows: list[dict[str, Any]] = []

    def event(self, phase: str, title: str, detail: Any = None) -> None:
        rec = {"phase": phase, "title": title, "detail": detail}
        self.events.append(rec)
        print(f"[{phase}] {title}")
        if detail not in (None, "", []):
            print(f"    -> {json.dumps(detail, ensure_ascii=False)}")

    def check(self, name: str, ok: bool, detail: Any = None) -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        mark = "PASS" if ok else "FAIL"
        print(f"    [{mark}] {name}" + (f"  {json.dumps(detail, ensure_ascii=False)}"
                                        if detail not in (None, "") else ""))
        return ok

    def expect_error(self, name: str, kind: str, fn: Callable[[], Any]) -> bool:
        try:
            fn()
        except ApiError as e:
            return self.check(name, e.kind == kind,
                              {"got": e.kind, "want": kind, "body": e.body})
        return self.check(name, False, {"got": "no error", "want": kind})

    def metrics(self, rows: list[dict[str, Any]]) -> None:
        self.metric_rows = rows


def catch_up(cluster: Cluster, primary_sid: str, replica_sid: str,
             rec: Recorder, phase: str) -> None:
    """RECOVERING 站点从主站点 WAL 拉取缺失前缀，逐条过围栏，追平后转 ONLINE。"""
    primary = cluster.client(primary_sid)
    replica = cluster.client(replica_sid)
    p_state = primary.state()
    r_wm = replica.stats()["watermark"]
    for m in p_state["wal"]:
        if m["seq"] <= r_wm:
            continue
        verdict = replica.offer(m)
        rec.event(phase, f"反熵 offer seq={m['seq']} {m['op']} {m['bid']} g{m['gen']}",
                  verdict)
        if verdict.get("accept"):
            replica.replicate(m)
        r_wm = replica.stats()["watermark"]
    hw = primary.stats()["watermark"]
    replica.set_hw(hw)
    replica.recover_done()


def sample_both(cluster: Cluster, phase: str) -> list[dict[str, Any]]:
    return [cluster.client(sid).sample(phase) for sid in ("A", "B")]


# ---------------------------------------------------------------------------
# 主场景
# ---------------------------------------------------------------------------


def run() -> Recorder:
    rec = Recorder()
    if RUN_DIR.exists():
        shutil.rmtree(RUN_DIR)
    RUN_DIR.mkdir(parents=True)
    cluster = Cluster(RUN_DIR / "data", budget=BUDGET)

    try:
        # ================= P0 启动双站点 =================
        a = cluster.start("A")
        b = cluster.start("B")
        rec.event("P0", "双站点独立进程启动", {"budget": BUDGET, "ports": cluster.ports})

        # ================= P1 初始块 + 检查点 + 回退前视图租约 =================
        r = a.write("PUT", "b1", PAYLOAD)
        cluster.replicate_commit(a, b, r["committed"])
        r = a.write("PUT", "b2", PAYLOAD)
        cluster.replicate_commit(a, b, r["committed"])
        r = a.write("PUT", "b3", PAYLOAD)
        cluster.replicate_commit(a, b, r["committed"])
        cp1 = a.checkpoint()
        b.checkpoint()
        rec.event("P1", "写入 b1/b2/b3 并在两站点建检查点 cp3",
                  {"cp_seq": cp1["seq"], "graveyard_digest": cp1["graveyard_digest"]})

        lease = a.issue_lease("client-old", ttl=1000.0)
        lid = lease["lease_id"]
        # 租约是会话态：同步到对端，使两站点都能服务该历史视图（I1）
        b.post("/leases", {"client": "client-old", "ttl": 1000.0,
                           "mirror": lid, "view_seq": lease["view_seq"]})
        rec.event("P1", "client-old 取得基于回退前视图(seq=3)的读租约，同步两站点",
                  {"lease": lid, "view_seq": lease["view_seq"], "bids": lease["bids"]})
        view_read = a.read("b2", lid)
        rec.check("I1-租约视图读 b2 命中当时版本",
                  view_read["gen"] == 1 and view_read["payload"] == PAYLOAD,
                  view_read)
        sample_both(cluster, "t01-检查点cp3+读租约")

        # ================= P2  churn：更新 + 确认删除 =================
        r = a.write("PUT", "b2", PAYLOAD.replace("x", "y"))   # b2 -> g2
        cluster.replicate_commit(a, b, r["committed"])
        r = a.write("DELETE", "b3")                            # 确认删除 b3
        cluster.replicate_commit(a, b, r["committed"])
        del_seq = r["committed"]["seq"]
        r = a.write("PUT", "b4", PAYLOAD)
        cluster.replicate_commit(a, b, r["committed"])
        cp2 = a.checkpoint()
        b.checkpoint()
        rec.event("P2", "b2 升级 g2、b3 确认删除(墓碑)、新增 b4，建检查点 cp6",
                  {"delete_seq": del_seq, "b3_tombstone":
                   [g for g in a.state()["graveyard"] if g["bid"] == "b3"]})

        # 当前视图读 b3 -> 墓碑 FENCED
        rec.expect_error("I2-当前视图读已删除 b3 被墓碑拒绝", "FENCED",
                         lambda: a.read("b3"))
        # 回退前租约读 b3：租约视图里有 b3，且 payload 尚未 GC -> 历史读成功
        old_b3 = a.read("b3", lid)
        rec.check("I1-回退前租约仍能历史读 b3(视图内未删)",
                  old_b3["gen"] == 1 and old_b3["payload"] == PAYLOAD,
                  {"bid": old_b3["bid"], "gen": old_b3["gen"]})
        sample_both(cluster, "t02-churn后(更新+确认删除)")

        # ================= P3 第一次回退：B 回退到 cp3 + 独立重启 =================
        rb = b.rollback(cp1["seq"])
        rec.event("P3", "回退#1：B 回退到 cp3（graveyard 不截断、租约保留、进 RECOVERING）",
                  rb)
        rec.check("回退后 graveyard 条目仍在（围栏独立于检查点）",
                  rb["graveyard_entries"] == 1 and
                  any(g["bid"] == "b3" for g in b.state()["graveyard"]))
        rec.check("回退后试探写区被清空", b.state()["tentative"] == [])
        rec.check("回退不清理读租约（I1 的会话态保留）",
                  rb["leases_preserved"] == 1 and lid in b.state()["leases"])

        # 独立重启 B：从磁盘 WAL+graveyard 重建
        b = cluster.restart("B")
        rec.event("P3", "B 杀进程后独立重启，从磁盘重建索引",
                  b.health())
        rec.check("I5-重启后模式仍为 RECOVERING、watermark=3",
                  b.health()["mode"] == "RECOVERING" and b.health()["watermark"] == 3)
        rec.check("I5-重启后墓碑仍在",
                  any(g["bid"] == "b3" for g in b.state()["graveyard"]))
        sample_both(cluster, "t03-回退#1+独立重启(B恢复中)")

        # 旧视图反熵推送已删除的 b3（模拟对端旧视图想把 b3 灌回来）。
        # 用 seq=4（下一个期望位）排除 seq 干扰，单独验证墓碑围栏；
        # 另加一个乱序 seq=99 验证围栏检查先于连续性检查。
        stale = {"seq": 4, "op": "PUT", "bid": "b3", "gen": 1,
                 "payload": PAYLOAD, "origin": "B-OLD-VIEW"}
        stale_gap = {**stale, "seq": 99}
        rec.expect_error("I2-旧视图 offer 复活 b3 被围栏拒绝(offer)", "FENCED",
                         lambda: b.offer(stale))
        rec.expect_error("I2-旧视图直接 replicate 复活 b3 同样被拒", "FENCED",
                         lambda: b.replicate(stale))
        rec.expect_error("I2-乱序 seq 的复活企图仍先报 FENCED 而非 STALE_GEN",
                         "FENCED", lambda: b.replicate(stale_gap))

        # 恢复中拒绝新写与 GC（G1/G2）
        rec.expect_error("G1/G2-RECOVERING 中写被拒", "NOT_RECOVERED",
                         lambda: b.write("PUT", "bX", PAYLOAD))
        gate = b.gc_gate()
        rec.check("恢复中 GC 闸门关闭", gate["open"] is False
                  and gate["gates"]["G1_index_rebuilt_online"] is False
                  and gate["gates"]["G2_caught_up"] is False, gate)

        # B 追主：拉 seq 4..6（b2-g2、DELETE b3、b4），逐条过围栏
        catch_up(cluster, "A", "B", rec, "P3")
        rec.check("B 追平后转 ONLINE", b.health()["mode"] == "ONLINE")
        rec.check("追平后 b3 仍是墓碑（重放 DELETE 没有复活它）",
                  "b3" not in b.state()["index"]
                  and any(g["bid"] == "b3" for g in b.state()["graveyard"]))
        rec.expect_error("I2-追平后读 b3 仍被围栏", "FENCED", lambda: b.read("b3"))
        # 历史读在 B 上同样成立
        old_b3_b = b.read("b3", lid)
        rec.check("I1-B 站回退前租约历史读 b3 成功", old_b3_b["gen"] == 1)
        sample_both(cluster, "t04-回退#1追平")

        # ================= P4 并存：回退后新增块 + 历史块 + 墓碑 =================
        r = a.write("PUT", "b5", PAYLOAD)
        cluster.replicate_commit(a, b, r["committed"])
        st_a, st_b = a.state(), b.state()
        rec.event("P4", "追平后新增 b5：历史块/新块/墓碑三态并存",
                  {"A_index": st_a["index"], "B_index": st_b["index"],
                   "graveyard": st_a["graveyard"]})
        rec.check("I3-两站点索引一致且三态并存",
                  st_a["index"] == st_b["index"]
                  == {"b1": 1, "b2": 2, "b4": 1, "b5": 1}
                  and any(g["bid"] == "b3" for g in st_a["graveyard"]))
        rec.check("I1-旧租约继续读 b1（回退前历史块）",
                  a.read("b1", lid)["gen"] == 1)
        rec.check("新块 b5 当前读正常", a.read("b5")["gen"] == 1)

        # A 独立重启，围栏与租约仍在
        a = cluster.restart("A")
        rec.event("P4", "A 独立重启", a.health())
        rec.check("I5-A 重启后墓碑/索引/租约均保留",
                  any(g["bid"] == "b3" for g in a.state()["graveyard"])
                  and lid in a.state()["leases"]
                  and a.state()["index"] == {"b1": 1, "b2": 2, "b4": 1, "b5": 1})
        rec.check("I1-A 重启后旧租约历史读 b3 仍成功",
                  a.read("b3", lid)["gen"] == 1)
        sample_both(cluster, "t05-三态并存+A独立重启")

        # ================= P5 第二次回退：A 回退到 cp3，再追平 =================
        # 再制造一段新历史 b6/b7，让第二次回退有后缀可丢
        r = a.write("PUT", "b6", PAYLOAD)
        cluster.replicate_commit(a, b, r["committed"])
        r = a.write("PUT", "b7", PAYLOAD)
        cluster.replicate_commit(a, b, r["committed"])
        a.checkpoint(); b.checkpoint()
        rb2 = a.rollback(cp1["seq"])
        rec.event("P5", "回退#2：A 回退到 cp3（B 保留完整历史作为主）", rb2)
        rec.check("回退#2 后 b3 墓碑依旧不复活",
                  any(g["bid"] == "b3" for g in a.state()["graveyard"])
                  and "b3" not in a.state()["index"])
        rec.expect_error("I2-回退#2 后旧视图推 b3 仍被围栏", "FENCED",
                         lambda: a.offer(stale))
        # A 以 B 为主追平
        catch_up(cluster, "B", "A", rec, "P5")
        rec.check("A 二次回退后再次追平 ONLINE", a.health()["mode"] == "ONLINE")
        rec.check("追平后 b6/b7 回来、b3 仍墓碑",
                  a.state()["index"] == b.state()["index"]
                  and "b3" not in a.state()["index"])
        # 删除后重建同 bid 的新一代：合法（不是复活，gen 高于墓碑 gen）
        r = b.write("PUT", "b3", PAYLOAD.replace("x", "n"))   # b3 g2 > 墓碑 g2?
        # DELETE b3 时 gen=2（index gen1 +1），新 PUT 分配 max_gen(2)+1=3 -> g3
        cluster.replicate_commit(b, a, r["committed"])
        rec.check("删除后以更高 generation 重建 b3 合法（新块语义）",
                  b.state()["index"]["b3"] == 3,
                  {"b3_gen": b.state()["index"]["b3"],
                   "graveyard": [g for g in b.state()["graveyard"] if g["bid"] == "b3"]})
        rec.expect_error("旧代 g1 仍被围栏", "FENCED",
                         lambda: a.offer({"seq": 100, "op": "PUT", "bid": "b3",
                                          "gen": 1, "payload": PAYLOAD,
                                          "origin": "OLD"}))
        sample_both(cluster, "t06-回退#2追平+删除后重建")

        # ================= P6 GC 闸门：租约到期前后 =================
        gate_before = a.gc_gate()
        rec.event("P6", "租约有效时 GC 闸门状态", gate_before)
        rec.check("G3-有效租约挡住 GC", gate_before["open"] is False
                  and gate_before["gates"]["G3_no_active_lease"] is False)
        rec.expect_error("租约未到期 run_gc 被拒", "GC_GATE_CLOSED", lambda: a.gc())

        # 推进虚拟时钟超过 TTL（两站点都推进）
        a.clock(2000.0)
        b.clock(2000.0)
        rec.expect_error("租约到期后历史读返回 410", "LEASE_EXPIRED",
                         lambda: a.read("b2", lid))
        gate_after = a.gc_gate()
        rec.check("租约到期后闸门全部打开", gate_after["open"] is True, gate_after)

        before = a.stats()
        gc_res = a.gc()
        rec.event("P6", "A 执行 GC：回收旧版本与墓碑 payload，graveyard 条目保留",
                  {"before_retained": before["retained_block_bytes"],
                   **{k: gc_res[k] for k in ("reclaimed_bytes", "reclaimed_files",
                                             "graveyard_kept")}})
        rec.check("G4-墓碑 payload 可回收但围栏条目保留",
                  gc_res["graveyard_kept"] >= 1
                  and any(g["bid"] == "b3" for g in a.state()["graveyard"]))
        rec.expect_error("GC 后围栏仍生效：旧视图复活 b3-g1 被拒", "FENCED",
                         lambda: a.offer(stale))
        rec.check("GC 后当前读不受影响", a.read("b5")["gen"] == 1)
        sample_both(cluster, "t07-租约到期+GC回收")

        # ================= P7 保留空间与停写成本 =================
        rec.event("P7", f"保留预算={BUDGET}B，单版本 {len(PAYLOAD)}B；制造保留压力",
                  {"note": "租约到期前多版本+墓碑 payload 均不能释放"})
        # 先在 B 上制造多版本：连续更新同一 bid，旧版本受保留规则占用空间
        stalls: list[dict[str, Any]] = []
        for i in range(12):
            try:
                r = b.write("PUT", "b8", BIG_PAYLOAD if i >= 8 else PAYLOAD)
                cluster.replicate_commit(b, a, r["committed"])
            except ApiError as e:
                if e.kind == "STALLED":
                    stalls.append({"i": i, "used": e.body.get("retained"),
                                   "budget": e.body.get("budget")})
                else:
                    raise
        rec.event("P7", "超预算后新 PUT 进入停写(503 可重试)；DELETE/复制/读仍放行",
                  {"stalled_writes": len(stalls), "first": stalls[0] if stalls else None})
        rec.check("停写确实发生且可被客户端观测", len(stalls) > 0, stalls[:2])
        sample_both(cluster, "t07b-B超预算停写中")

        # 停写期间 DELETE 仍被允许（删除路径不能被保留压力堵死）
        try:
            r = b.write("DELETE", "b8")
            cluster.replicate_commit(b, a, r["committed"])
            delete_during_stall = True
        except ApiError as e:
            delete_during_stall = False
        rec.check("停写期间 DELETE 与复制仍放行", delete_during_stall)

        # 推进时钟让新租约窗口为空后 GC，解除停写
        b.clock(2000.0); a.clock(2000.0)
        gate_b = b.gc_gate()
        if gate_b["open"]:
            gc_b = b.gc()
            rec.event("P7", "B GC 释放空间",
                      {"reclaimed_bytes": gc_b["reclaimed_bytes"],
                       "mode_after": b.stats()["mode"]})
        else:
            rec.event("P7", "B 闸门未开，先清理多版本再 GC", gate_b)
            b.gc()
        rec.check("GC 后停写解除回 ONLINE", b.stats()["mode"] == "ONLINE",
                  {"mode": b.stats()["mode"], "retained": b.stats()["retained_block_bytes"]})
        # 停写解除后写恢复
        r = b.write("PUT", "b9", PAYLOAD)
        cluster.replicate_commit(b, a, r["committed"])
        rec.check("停写解除后新写恢复", b.read("b9")["gen"] == 1)
        sample_both(cluster, "t08-保留压力停写+GC解除")

        # ================= 指标采样汇总（读各站点 stats.jsonl 全量采样） =================
        rows = []
        for sid in ("A", "B"):
            c = cluster.client(sid)
            c.sample("final")
            for d in _read_site_stats(RUN_DIR / "data" / f"site-{sid.lower()}" / "stats.jsonl"):
                rows.append(d)
        rec.metrics(rows)
        rec.event("END", "最终站点指标", [r for r in rows if r["phase"] == "final"])

    finally:
        cluster.stop_all()

    # ================= 落盘产物 =================
    with open(RUN_DIR / "events.jsonl", "w", encoding="utf-8") as f:
        for e in rec.events:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
        for c in rec.checks:
            f.write(json.dumps({"phase": "CHECK", **c}, ensure_ascii=False) + "\n")
    with open(RUN_DIR / "metrics.json", "w", encoding="utf-8") as f:
        json.dump(rec.metric_rows, f, ensure_ascii=False, indent=2)
    return rec


if __name__ == "__main__":
    rec = run()
    failed = [c for c in rec.checks if not c["ok"]]
    print("\n" + "=" * 70)
    print(f"检查项 {len(rec.checks)} 个，通过 {len(rec.checks) - len(failed)}，"
          f"失败 {len(failed)}")
    if failed:
        for c in failed:
            print("  FAIL:", c["name"], c.get("detail"))
        raise SystemExit(1)
    print("全部通过")
