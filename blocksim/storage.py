"""块索引复制模拟 —— 站点本地持久化存储引擎。

目录布局（每个站点一个 data_dir）：
  meta.json          站点元数据：mode、watermark、max_gen、集群高水位、预算等
  wal.jsonl          只追加提交日志（承载历史的修改：PUT/DELETE），回退可截断后缀
  tentative.json     未提交试探写（不承载历史，回退/重启即弃）
  graveyard.jsonl    确认删除墓碑（只追加，回退不截断）——generation 围栏的权威来源
  index.json         内存索引的持久镜像（bid -> 当前 generation）
  blocks/            块 payload，文件名 b{bid}_g{gen}.bin，多版本并存
  checkpoints/       检查点快照 cp{seq}.json
  leases.json        读租约（会话态；回退保留，TTL 到期失效）
  stats.jsonl        指标采样
"""
from __future__ import annotations

import hashlib
import json
import os
import threading
from dataclasses import dataclass, field, asdict
from typing import Any, Optional

# ---------------------------------------------------------------------------
# 错误类型：kind 字段会映射成 HTTP 状态/错误码，供场景脚本断言
# ---------------------------------------------------------------------------


class SimError(Exception):
    kind = "SIM_ERROR"
    http_status = 400

    def __init__(self, message: str, **extra: Any) -> None:
        super().__init__(message)
        self.extra = extra

    def to_dict(self) -> dict[str, Any]:
        return {"error": self.kind, "message": str(self), **self.extra}


class FencedError(SimError):
    """写入的 generation 已被墓碑围栏（确认删除不复活，I2）。"""
    kind = "FENCED"
    http_status = 409


class StaleGenError(SimError):
    """generation 落后于当前最新代。"""
    kind = "STALE_GEN"
    http_status = 409


class LeaseExpiredError(SimError):
    kind = "LEASE_EXPIRED"
    http_status = 410


class NotFoundError(SimError):
    kind = "NOT_FOUND"
    http_status = 404


class NotRecoveredError(SimError):
    """RECOVERING 中拒绝写/GC（G1/G2 闸门）。"""
    kind = "NOT_RECOVERED"
    http_status = 503


class GcGateError(SimError):
    kind = "GC_GATE_CLOSED"
    http_status = 412


class StalledError(SimError):
    """保留预算超限，停写。"""
    kind = "STALLED"
    http_status = 503


# ---------------------------------------------------------------------------
# 数据结构
# ---------------------------------------------------------------------------


@dataclass
class Mutation:
    """承载历史的修改：WAL 记录。"""
    seq: int
    op: str               # "PUT" | "DELETE"
    bid: str
    gen: int
    payload: Optional[str] = None   # PUT 的 payload（base64 文本，模拟字节）
    origin: str = ""                # 发起站点

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @staticmethod
    def from_dict(d: dict[str, Any]) -> "Mutation":
        return Mutation(**d)


@dataclass
class Lease:
    lease_id: str
    view_seq: int                 # 签发时的提交视图（watermark）
    bids: list[str]               # 视图覆盖的 bid 快照
    issued_at: float
    expires_at: float
    client: str

    def alive(self, now: float) -> bool:
        return now < self.expires_at


def _atomic_write_json(path: str, obj: Any) -> None:
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _append_jsonl(path: str, obj: Any) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def _read_jsonl(path: str) -> list[dict[str, Any]]:
    if not os.path.exists(path):
        return []
    out: list[dict[str, Any]] = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


def _digest(obj: Any) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:16]


# ---------------------------------------------------------------------------
# 存储引擎
# ---------------------------------------------------------------------------


class Storage:
    def __init__(self, data_dir: str, site_id: str, retention_budget: int = 10_000) -> None:
        self.data_dir = data_dir
        self.site_id = site_id
        self.lock = threading.RLock()
        self.now = 0.0                     # 虚拟时钟，由 API 推进
        os.makedirs(os.path.join(data_dir, "blocks"), exist_ok=True)
        os.makedirs(os.path.join(data_dir, "checkpoints"), exist_ok=True)

        self.meta_path = os.path.join(data_dir, "meta.json")
        self.wal_path = os.path.join(data_dir, "wal.jsonl")
        self.tent_path = os.path.join(data_dir, "tentative.json")
        self.grave_path = os.path.join(data_dir, "graveyard.jsonl")
        self.index_path = os.path.join(data_dir, "index.json")
        self.lease_path = os.path.join(data_dir, "leases.json")
        self.stats_path = os.path.join(data_dir, "stats.jsonl")

        # 内存态
        self.meta: dict[str, Any] = {}
        self.wal: list[Mutation] = []
        self.graveyard: list[dict[str, Any]] = []      # {bid,gen,seq}
        self.index: dict[str, int] = {}                # bid -> 当前 generation
        self.leases: dict[str, Lease] = {}
        self.tentative: list[dict[str, Any]] = []
        self.stall_events: list[dict[str, Any]] = []
        self.stall_since: Optional[float] = None
        self.rejected_writes = 0

        self._load(retention_budget)

    # ---------------- 持久化装载 / 重建 ----------------

    def _load(self, retention_budget: int = 10_000) -> None:
        if os.path.exists(self.meta_path):
            with open(self.meta_path, encoding="utf-8") as f:
                self.meta = json.load(f)
        else:
            self.meta = {
                "site_id": self.site_id,
                "mode": "ONLINE",                # ONLINE | RECOVERING | STALLED
                "watermark": 0,
                "max_gen": {},                   # bid -> 已见最大 generation
                "cluster_hw": 0,
                "retention_budget": retention_budget,
                "stall_total_ms": 0.0,
            }
        # 显式构造参数始终覆盖磁盘值（同一数据目录可用不同预算重新拉起）
        self.meta["retention_budget"] = retention_budget
        # graveyard 先于 WAL 装载：围栏永远以墓碑为准
        self.graveyard = _read_jsonl(self.grave_path)
        self.wal = [Mutation.from_dict(d) for d in _read_jsonl(self.wal_path)]
        if os.path.exists(self.index_path):
            with open(self.index_path, encoding="utf-8") as f:
                self.index = json.load(f)
        if os.path.exists(self.lease_path):
            for d in json.load(open(self.lease_path, encoding="utf-8")):
                self.leases[d["lease_id"]] = Lease(**d)
        if os.path.exists(self.tent_path):
            self.tentative = json.load(open(self.tent_path, encoding="utf-8"))
        # 重启即重建索引（不相信任何内存态，I5）
        self._rebuild_index_from_wal()

    def _rebuild_index_from_wal(self, reset_max_gen: bool = False) -> None:
        """从 WAL 前缀重放进索引；墓碑压制同代及更老代的复活。

        正常装载时 max_gen 随 WAL 增量维护；回退重建时 max_gen 已先恢复成
        检查点快照（reset_max_gen=True），重放不得再把回退点之后的代顶回来。
        """
        index: dict[str, int] = {}
        if reset_max_gen:
            max_gen: dict[str, int] = dict(self.meta.get("max_gen", {}))
        else:
            max_gen = dict(self.meta.get("max_gen", {}))
        deleted: dict[str, int] = {g["bid"]: g["gen"] for g in self.graveyard}
        wm = 0
        for m in self.wal:
            if m.seq != wm + 1:
                raise SimError(f"WAL 不连续：期望 seq {wm + 1}，实际 {m.seq}")
            wm = m.seq
            if not reset_max_gen:
                max_gen[m.bid] = max(max_gen.get(m.bid, 0), m.gen)
            if m.op == "DELETE":
                index.pop(m.bid, None)
                deleted[m.bid] = max(deleted.get(m.bid, 0), m.gen)
            else:  # PUT
                if m.bid in deleted and m.gen <= deleted[m.bid]:
                    # 旧 WAL 里若存在被围栏记录（正常流程不会有，防御性跳过）
                    continue
                index[m.bid] = m.gen
        self.index = index
        self.meta["max_gen"] = max_gen
        self.meta["watermark"] = wm

    # ---------------- 基础工具 ----------------

    def _save_meta(self) -> None:
        _atomic_write_json(self.meta_path, self.meta)

    def _save_index(self) -> None:
        _atomic_write_json(self.index_path, self.index)

    def _save_leases(self) -> None:
        _atomic_write_json(self.lease_path, [asdict(l) for l in self.leases.values()])

    def _block_path(self, bid: str, gen: int) -> str:
        return os.path.join(self.data_dir, "blocks", f"b{bid}_g{gen}.bin")

    def _payload_size(self, payload: Optional[str]) -> int:
        return len(payload.encode()) if payload else 0

    def _grave_map(self) -> dict[str, int]:
        return {g["bid"]: g["gen"] for g in self.graveyard}

    def graveyard_digest(self) -> str:
        return _digest(sorted((g["bid"], g["gen"], g["seq"]) for g in self.graveyard))

    # ---------------- 时钟 / 模式 ----------------

    def advance_clock(self, delta: float) -> None:
        with self.lock:
            self.now += delta
            self._reevaluate_stall_locked()

    def set_mode(self, mode: str) -> None:
        with self.lock:
            self.meta["mode"] = mode
            self._save_meta()

    # ---------------- 试探写（不承载历史） ----------------

    def propose_put(self, bid: str, payload: str, origin: str) -> dict[str, Any]:
        """本地新写提议：先落 tentative 区，返回待提交 mutation（含新 generation）。"""
        with self.lock:
            # 预算先于模式检查：首次超预算时 mode 尚未翻成 STALLED，也要直接拒
            if self.retained_bytes() > self.meta["retention_budget"] \
                    or self.meta["mode"] == "STALLED":
                self.rejected_writes += 1
                raise StalledError("保留预算超限，停写中",
                                   retained=self.retained_bytes(),
                                   budget=self.meta["retention_budget"])
            if self.meta["mode"] == "RECOVERING":
                raise NotRecoveredError(f"站点 {self.site_id} 恢复中，拒绝写",
                                        watermark=self.meta["watermark"],
                                        cluster_hw=self.meta["cluster_hw"])
            # generation 围栏检查
            deleted = self._grave_map().get(bid)
            next_gen = self.meta["max_gen"].get(bid, 0) + 1
            if deleted is not None and next_gen <= deleted:
                raise FencedError(f"bid {bid} 已确认删除到 g{deleted}，旧代被围栏",
                                  bid=bid, deleted_gen=deleted)
            tent = {"op": "PUT", "bid": bid, "gen": next_gen,
                    "payload": payload, "origin": origin}
            self.tentative.append(tent)
            _atomic_write_json(self.tent_path, self.tentative)
            return tent

    def propose_delete(self, bid: str, origin: str) -> dict[str, Any]:
        with self.lock:
            if self.meta["mode"] == "RECOVERING":
                raise NotRecoveredError("恢复中，拒绝写")
            if bid not in self.index:
                if bid in self._grave_map():
                    raise FencedError(f"bid {bid} 已在墓地", bid=bid,
                                      deleted_gen=self._grave_map()[bid])
                raise NotFoundError(f"bid {bid} 不存在", bid=bid)
            gen = self.index[bid]
            tent = {"op": "DELETE", "bid": bid, "gen": gen + 1, "payload": None,
                    "origin": origin}
            self.tentative.append(tent)
            _atomic_write_json(self.tent_path, self.tentative)
            return tent

    def _discard_tentative_locked(self, tent: dict[str, Any]) -> None:
        self.tentative = [t for t in self.tentative if t is not tent]
        _atomic_write_json(self.tent_path, self.tentative)

    # ---------------- 提交（本地与复制共用，承载历史） ----------------

    def apply_mutation(self, m: Mutation) -> dict[str, Any]:
        """把一条已提交修改应用到本站：围栏检查 -> 写 payload -> 追加 WAL -> 更新索引。"""
        with self.lock:
            # 幂等：重复 seq 直接视为已应用
            if m.seq <= self.meta["watermark"]:
                existing = next((x for x in self.wal if x.seq == m.seq), None)
                if existing and existing.op == m.op and existing.bid == m.bid and existing.gen == m.gen:
                    return {"seq": m.seq, "dup": True}
                raise StaleGenError(f"seq {m.seq} 已被占用且内容不一致",
                                    seq=m.seq, watermark=self.meta["watermark"])

            # 围栏先于 seq 检查：即使乱序/旧视图推送，复活企图也必须报 FENCED（I2）
            deleted = self._grave_map().get(m.bid)
            idempotent_delete = False
            if deleted is not None and m.gen <= deleted:
                # I2：任何来源（本地/复制/反熵重放）都不能复活被围栏的代。
                # 例外：回退后 graveyard 保留而 WAL 被截断，追主时重放当初那条
                # 同代 DELETE —— 幂等确认：WAL 仍要补齐（保证 seq 连续），
                # 但不重复写墓碑。
                if m.op == "DELETE" and m.gen == deleted:
                    idempotent_delete = True
                else:
                    raise FencedError(
                        f"bid {m.bid} g{m.gen} 被墓碑 g{deleted} 围栏，拒绝复活",
                        bid=m.bid, gen=m.gen, deleted_gen=deleted, source=m.origin)

            if m.seq != self.meta["watermark"] + 1:
                raise StaleGenError("seq 不连续，拒绝乱序应用",
                                    seq=m.seq, expected=self.meta["watermark"] + 1)

            if m.gen <= self.meta["max_gen"].get(m.bid, 0) and m.op != "DELETE":
                raise StaleGenError("generation 落后", bid=m.bid, gen=m.gen,
                                    max_gen=self.meta["max_gen"].get(m.bid))

            # 先落 payload（临时文件 rename，崩溃只多出孤儿文件，绝不缺数据）
            if m.op == "PUT":
                tmp = self._block_path(m.bid, m.gen) + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write(m.payload or "")
                os.replace(tmp, self._block_path(m.bid, m.gen))

            _append_jsonl(self.wal_path, m.to_dict())
            self.wal.append(m)
            self.meta["watermark"] = m.seq
            self.meta["max_gen"][m.bid] = max(
                self.meta["max_gen"].get(m.bid, 0), m.gen)

            if m.op == "DELETE":
                if not idempotent_delete:
                    self.graveyard.append({"bid": m.bid, "gen": m.gen, "seq": m.seq})
                    _append_jsonl(self.grave_path,
                                  {"bid": m.bid, "gen": m.gen, "seq": m.seq})
                self.index.pop(m.bid, None)
            else:
                self.index[m.bid] = m.gen

            # 从 tentative 区移除对应提议（本地提交路径）
            self.tentative = [t for t in self.tentative
                              if not (t["bid"] == m.bid and t["gen"] == m.gen)]
            _atomic_write_json(self.tent_path, self.tentative)
            self._save_index()
            self._save_meta()
            self._reevaluate_stall_locked()
            return {"seq": m.seq, "dup": False,
                    "idempotent_delete": idempotent_delete}

    def commit_tentative(self, tent: dict[str, Any], seq: int) -> Mutation:
        m = Mutation(seq=seq, op=tent["op"], bid=tent["bid"], gen=tent["gen"],
                     payload=tent.get("payload"), origin=tent["origin"])
        self.apply_mutation(m)
        return m

    def next_seq(self) -> int:
        with self.lock:
            return max(self.meta["cluster_hw"], self.meta["watermark"]) + 1

    # ---------------- 反熵 offer：旧视图推送在协议层被拦 ----------------

    def check_offer(self, m: Mutation) -> dict[str, Any]:
        with self.lock:
            deleted = self._grave_map().get(m.bid)
            if deleted is not None and m.gen <= deleted:
                # 回退追主场景：同代 DELETE 的幂等重放需要放行（WAL 补齐用）
                if m.op == "DELETE" and m.gen == deleted:
                    return {"accept": True, "idempotent_delete": True,
                            "expected_seq": self.meta["watermark"] + 1}
                raise FencedError("反熵推送命中墓碑围栏，拒绝复活",
                                  bid=m.bid, gen=m.gen, deleted_gen=deleted)
            if m.seq <= self.meta["watermark"]:
                return {"accept": False, "reason": "ALREADY_HAVE", "seq": m.seq}
            return {"accept": True, "expected_seq": self.meta["watermark"] + 1}

    # ---------------- 检查点 / 回退 ----------------

    def checkpoint(self) -> dict[str, Any]:
        with self.lock:
            seq = self.meta["watermark"]
            cp = {
                "seq": seq,
                "site_id": self.site_id,
                "index": dict(self.index),
                "max_gen": dict(self.meta["max_gen"]),
                "graveyard_digest": self.graveyard_digest(),
                "graveyard_tip": len(self.graveyard),
                "leases_digest": _digest(sorted(self.leases.keys())),
                "created_at": self.now,
            }
            path = os.path.join(self.data_dir, "checkpoints", f"cp{seq}.json")
            _atomic_write_json(path, cp)
            return cp

    def list_checkpoints(self) -> list[int]:
        out = []
        d = os.path.join(self.data_dir, "checkpoints")
        for name in os.listdir(d):
            if name.startswith("cp") and name.endswith(".json"):
                out.append(int(name[2:-5]))
        return sorted(out)

    def rollback(self, cp_seq: Optional[int] = None) -> dict[str, Any]:
        """按检查点回退：截断 WAL 后缀，graveyard 不动，重建索引，进 RECOVERING。"""
        with self.lock:
            cps = self.list_checkpoints()
            if not cps:
                raise SimError("没有检查点，无法回退")
            if cp_seq is None:
                cp_seq = cps[-1]
            if cp_seq not in cps:
                raise NotFoundError(f"检查点 cp{cp_seq} 不存在")
            cp = json.load(open(os.path.join(
                self.data_dir, "checkpoints", f"cp{cp_seq}.json"), encoding="utf-8"))

            # G4 的回退侧：墓碑只能更多。旧检查点的墓地摘要必须是当前墓地的前缀
            if self.graveyard_digest() != cp["graveyard_digest"]:
                if len(self.graveyard) < cp["graveyard_tip"]:
                    raise FencedError("当前墓碑少于检查点记录，拒绝回退（围栏不可倒退）")

            # 1. 截断 WAL（承载历史的后缀被丢弃；这是合法的回退语义）
            kept = [m for m in self.wal if m.seq <= cp_seq]
            tmp = self.wal_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                for m in kept:
                    f.write(json.dumps(m.to_dict(), ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.wal_path)
            self.wal = kept

            # 2. 试探写全部丢弃（不承载历史）
            self.tentative = []
            _atomic_write_json(self.tent_path, [])

            # 3. 从检查点 + WAL 前缀重建索引；graveyard 原样保留（I2）。
            # max_gen 回退到检查点快照：回退点之后见过的 generation 不再算数，
            # 否则追主重放同代会被误判 STALE_GEN。
            self.meta["watermark"] = 0
            self.meta["max_gen"] = dict(cp["max_gen"])
            self._rebuild_index_from_wal(reset_max_gen=True)
            self.meta["mode"] = "RECOVERING"
            self._save_index()
            self._save_meta()
            # 租约不动（I1）
            return {"rolled_back_to": cp_seq,
                    "watermark": self.meta["watermark"],
                    "graveyard_entries": len(self.graveyard),
                    "leases_preserved": len(self.leases),
                    "mode": self.meta["mode"]}

    def recover_done(self) -> None:
        with self.lock:
            if self.meta["watermark"] >= self.meta["cluster_hw"]:
                self.meta["mode"] = "ONLINE"
                self._save_meta()
            else:
                raise NotRecoveredError("尚未追平集群高水位",
                                        watermark=self.meta["watermark"],
                                        cluster_hw=self.meta["cluster_hw"])

    # ---------------- 读租约与历史读 ----------------

    def issue_lease(self, client: str, ttl: float) -> Lease:
        with self.lock:
            lid = f"lease-{client}-{int(self.now * 1000)}-{len(self.leases)}"
            lease = Lease(
                lease_id=lid,
                view_seq=self.meta["watermark"],
                bids=sorted(self.index.keys()),
                issued_at=self.now,
                expires_at=self.now + ttl,
                client=client,
            )
            self.leases[lid] = lease
            self._save_leases()
            return lease

    def read_current(self, bid: str) -> dict[str, Any]:
        with self.lock:
            return self._read_locked(bid, None)

    def read_at_lease(self, bid: str, lease_id: str) -> dict[str, Any]:
        with self.lock:
            lease = self.leases.get(lease_id)
            if lease is None:
                raise NotFoundError("租约不存在", lease_id=lease_id)
            if not lease.alive(self.now):
                raise LeaseExpiredError("租约已到期", lease_id=lease_id,
                                        expires_at=lease.expires_at, now=self.now)
            return self._read_locked(bid, lease)

    def _read_locked(self, bid: str, lease: Optional[Lease]) -> dict[str, Any]:
        deleted_gen = self._grave_map().get(bid)
        # 确定要读的 generation：租约视图读当时的代，否则读当前代
        if lease is not None:
            if bid not in lease.bids:
                # 租约视图里没有该 bid：若后来被确认删除 -> 410 墓碑；否则 404
                if deleted_gen is not None:
                    raise FencedError("视图内该块已被确认删除", bid=bid,
                                      deleted_gen=deleted_gen)
                raise NotFoundError("该 bid 不在租约视图内", bid=bid)
            gen = self._gen_at_or_before(bid, lease.view_seq)
        else:
            if bid in self.index:
                gen = self.index[bid]
            elif deleted_gen is not None:
                raise FencedError("该块已确认删除（墓碑）", bid=bid,
                                  deleted_gen=deleted_gen)
            else:
                raise NotFoundError("bid 不存在", bid=bid)
        path = self._block_path(bid, gen)
        if not os.path.exists(path):
            raise NotFoundError("版本已被 GC 回收", bid=bid, gen=gen)
        with open(path, encoding="utf-8") as f:
            payload = f.read()
        return {"bid": bid, "gen": gen, "payload": payload,
                "tombstoned_gen": deleted_gen,
                "view_seq": lease.view_seq if lease else self.meta["watermark"]}

    def _gen_at_or_before(self, bid: str, seq: int) -> int:
        """重放 WAL 到 seq，求 bid 在该视图下的 generation。"""
        gen = 0
        for m in self.wal:
            if m.seq > seq:
                break
            if m.bid != bid:
                continue
            if m.op == "PUT":
                gen = m.gen
            else:
                gen = 0  # 视图内已删除
        if gen == 0:
            raise FencedError("该视图下块已删除", bid=bid)
        return gen

    # ---------------- GC：先重建索引再放行回收 ----------------

    def gc_gate_report(self) -> dict[str, Any]:
        """五条闸门的逐条检查结果。"""
        with self.lock:
            alive_leases = [l for l in self.leases.values() if l.alive(self.now)]
            gates = {
                # G1：索引已重建且站点可服务；STALLED 是"可服务但禁新写"，
                # 必须允许 GC，否则空间压力永远无法解除。只有 RECOVERING 被挡。
                "G1_index_rebuilt_online": self.meta["mode"] in ("ONLINE", "STALLED"),
                "G2_caught_up": self.meta["watermark"] >= self.meta["cluster_hw"],
                "G3_no_active_lease": len(alive_leases) == 0,
                "G4_graveyard_durable": os.path.exists(self.grave_path)
                    and self.graveyard_digest() is not None,
                "G5_only_committed_reclaim": True,  # GC 只遍历 WAL/墓地，结构上保证
            }
            return {
                "open": all(gates.values()),
                "gates": gates,
                "mode": self.meta["mode"],
                "watermark": self.meta["watermark"],
                "cluster_hw": self.meta["cluster_hw"],
                "active_leases": len(alive_leases),
            }

    def run_gc(self) -> dict[str, Any]:
        with self.lock:
            report = self.gc_gate_report()
            if not report["open"]:
                raise GcGateError("GC 闸门未全部满足", **report)

            alive_lease_bids = {b for l in self.leases.values()
                                if l.alive(self.now) for b in l.bids}
            reclaimed_files: list[str] = []
            reclaimed_bytes = 0

            # 1) 块版本回收
            for bid, cur_gen in self.index.items():
                lease_protected = bid in alive_lease_bids
                for name in os.listdir(os.path.join(self.data_dir, "blocks")):
                    if not name.startswith(f"b{bid}_g") or not name.endswith(".bin"):
                        continue
                    gen = int(name.split("_g")[1][:-4])
                    if gen < cur_gen and not lease_protected:
                        # 被新代取代且无租约引用
                        p = os.path.join(self.data_dir, "blocks", name)
                        reclaimed_bytes += os.path.getsize(p)
                        reclaimed_files.append(name)
                        os.remove(p)
            # 2) 墓碑块：所有引用租约到期后回收 payload，但 graveyard 条目永久保留（G4）
            for g in self.graveyard:
                bid, dgen = g["bid"], g["gen"]
                if bid in alive_lease_bids:
                    continue
                # 墓碑 gen 本身没有 payload（DELETE 不写文件）；回收它之前的所有 payload
                for name in list(os.listdir(os.path.join(self.data_dir, "blocks"))):
                    if name.startswith(f"b{bid}_g") and name.endswith(".bin"):
                        gen = int(name.split("_g")[1][:-4])
                        if gen < dgen:
                            p = os.path.join(self.data_dir, "blocks", name)
                            reclaimed_bytes += os.path.getsize(p)
                            reclaimed_files.append(name)
                            os.remove(p)

            # 3) 旧检查点：只保留最新一个
            cps = self.list_checkpoints()
            for old in cps[:-1]:
                p = os.path.join(self.data_dir, "checkpoints", f"cp{old}.json")
                reclaimed_files.append(f"cp{old}.json")
                os.remove(p)

            self._reevaluate_stall_locked()
            return {"reclaimed_files": reclaimed_files,
                    "reclaimed_bytes": reclaimed_bytes,
                    "graveyard_kept": len(self.graveyard),
                    **self.space_stats()}

    # ---------------- 空间 / 停写指标 ----------------

    def space_stats(self) -> dict[str, Any]:
        with self.lock:
            blocks_dir = os.path.join(self.data_dir, "blocks")
            total = sum(os.path.getsize(os.path.join(blocks_dir, f))
                        for f in os.listdir(blocks_dir)) if os.path.isdir(blocks_dir) else 0
            live = 0
            for bid, gen in self.index.items():
                p = self._block_path(bid, gen)
                if os.path.exists(p):
                    live += os.path.getsize(p)
            cp_dir = os.path.join(self.data_dir, "checkpoints")
            cp_bytes = sum(os.path.getsize(os.path.join(cp_dir, f))
                           for f in os.listdir(cp_dir)) if os.path.isdir(cp_dir) else 0
            wal_bytes = os.path.getsize(self.wal_path) if os.path.exists(self.wal_path) else 0
            grave_bytes = os.path.getsize(self.grave_path) if os.path.exists(self.grave_path) else 0
            return {
                "site": self.site_id,
                "mode": self.meta["mode"],
                "watermark": self.meta["watermark"],
                "cluster_hw": self.meta["cluster_hw"],
                "live_bytes": live,
                "retained_block_bytes": total,
                "checkpoint_bytes": cp_bytes,
                "wal_bytes": wal_bytes,
                "graveyard_bytes": grave_bytes,
                "retained_total": total + cp_bytes + wal_bytes + grave_bytes,
                "budget": self.meta["retention_budget"],
                "amplification": round(total / live, 2) if live else None,
                "over_budget": total > self.meta["retention_budget"],
                "active_leases": sum(1 for l in self.leases.values() if l.alive(self.now)),
                "graveyard_entries": len(self.graveyard),
                "rejected_writes": self.rejected_writes,
                "stall_events": len(self.stall_events),
                "stall_total_ms": round(self.meta.get("stall_total_ms", 0.0), 1),
            }

    def retained_bytes(self) -> int:
        return self.space_stats()["retained_block_bytes"]

    def _reevaluate_stall_locked(self) -> None:
        """预算闸门：超预算 STALLED，回落到 80% 低水位解除。"""
        budget = self.meta["retention_budget"]
        used = self.retained_bytes()
        mode = self.meta["mode"]
        if mode == "RECOVERING":
            return
        if used > budget and mode != "STALLED":
            self.meta["mode"] = "STALLED"
            self.stall_since = self.now
            self.stall_events.append({"at": self.now, "used": used, "budget": budget})
        elif mode == "STALLED" and used <= budget * 0.8 and self.stall_since is not None:
            self.meta["stall_total_ms"] = self.meta.get("stall_total_ms", 0.0) \
                + (self.now - self.stall_since)
            self.stall_since = None
            self.meta["mode"] = "ONLINE"
        self._save_meta()

    def sample_stats(self, phase: str) -> dict[str, Any]:
        with self.lock:
            s = self.space_stats()
            s["phase"] = phase
            s["now"] = self.now
            _append_jsonl(self.stats_path, s)
            return s

    def set_cluster_hw(self, hw: int) -> None:
        with self.lock:
            self.meta["cluster_hw"] = max(self.meta["cluster_hw"], hw)
            self._save_meta()
