"""存储引擎级冒烟测试：不启动 HTTP，直接验证围栏/回退/GC 闸门核心语义。

运行：python -m blocksim.test_smoke
"""
from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from .storage import (
    FencedError, GcGateError, LeaseExpiredError, Mutation, NotFoundError,
    NotRecoveredError, StalledError, Storage,
)


def main() -> None:
    root = Path(tempfile.mkdtemp(prefix="blocksim-smoke-"))
    ok = 0
    try:
        s = Storage(root / "site", "X", retention_budget=10_000)

        # 提交历史：PUT b1 g1，先签租约（视图含 b1），再 DELETE、PUT b2
        s.apply_mutation(Mutation(1, "PUT", "b1", 1, "v1", "test"))
        lease = s.issue_lease("c", ttl=10.0)
        s.apply_mutation(Mutation(2, "DELETE", "b1", 2, None, "test"))
        s.apply_mutation(Mutation(3, "PUT", "b2", 1, "v2", "test"))
        cp = s.checkpoint()
        assert "b1" not in s.index and s.index == {"b2": 1}
        ok += 1

        # 检查点之后再写一段历史
        s.apply_mutation(Mutation(4, "PUT", "b2", 2, "v2b", "test"))
        assert s.read_at_lease("b1", lease.lease_id)["gen"] == 1  # 历史读
        ok += 1

        # 回退：WAL 截断、墓碑保留、租约保留、RECOVERING
        rb = s.rollback(cp["seq"])
        assert rb["watermark"] == 3 and rb["graveyard_entries"] == 1
        assert rb["leases_preserved"] == 1 and s.meta["mode"] == "RECOVERING"
        assert s.index == {"b2": 1}
        ok += 1

        # 围栏：旧代复活被拒（offer 与 apply 两条路径）
        for fn in (lambda: s.check_offer(Mutation(4, "PUT", "b1", 1, "x", "old")),
                   lambda: s.apply_mutation(Mutation(4, "PUT", "b1", 1, "x", "old"))):
            try:
                fn()
                raise AssertionError("应当 FENCED")
            except FencedError:
                pass
        ok += 1

        # 追主：同代 DELETE 幂等重放 + 新 PUT
        s.meta["cluster_hw"] = 4
        s.apply_mutation(Mutation(4, "DELETE", "b1", 2, None, "replay"))
        assert len(s.graveyard) == 1  # 不重复写墓碑
        s.recover_done()  # 水位 4 追平 hw 4
        assert s.meta["mode"] == "ONLINE"
        ok += 1

        # 删除后以更高 generation 重建合法
        s.apply_mutation(Mutation(5, "PUT", "b1", 3, "new", "test"))
        assert s.index["b1"] == 3
        ok += 1

        # 租约历史读在到期前后
        assert s.read_at_lease("b1", lease.lease_id)["gen"] == 1
        s.advance_clock(11.0)
        try:
            s.read_at_lease("b1", lease.lease_id)
            raise AssertionError("租约应已到期")
        except LeaseExpiredError:
            pass
        ok += 1

        # GC 闸门与回收：租约到期后闸门开，回收不拆围栏
        gate = s.gc_gate_report()
        assert gate["open"] and gate["gates"]["G3_no_active_lease"]
        gc = s.run_gc()
        assert gc["graveyard_kept"] == 1
        try:
            s.check_offer(Mutation(6, "PUT", "b1", 1, "x", "old"))
            raise AssertionError("GC 后围栏仍应生效")
        except FencedError:
            pass
        ok += 1

        # 预算停写：小预算下新写提议被 STALLED（503 语义）
        small = Storage(root / "small", "Y", retention_budget=10)
        small.apply_mutation(Mutation(1, "PUT", "q", 1, "x" * 50, "test"))
        try:
            small.propose_put("q", "x" * 50, "test")  # 已超预算，更新也被拒
            raise AssertionError("应当触发 STALLED")
        except StalledError:
            pass
        ok += 1

        # RECOVERING 中 GC 被 G1/G2 拒绝
        small.set_mode("RECOVERING")
        try:
            small.run_gc()
            raise AssertionError("恢复中 GC 应被拒")
        except GcGateError:
            pass
        ok += 1

        # 重启重建：新实例从同一目录装载，状态一致
        s2 = Storage(root / "site", "X", retention_budget=10_000)
        assert s2.index == s.index and len(s2.graveyard) == len(s.graveyard)
        assert s2.meta["watermark"] == s.meta["watermark"]
        ok += 1

    finally:
        shutil.rmtree(root, ignore_errors=True)

    print(f"smoke OK：{ok} 组断言全部通过")


if __name__ == "__main__":
    main()
