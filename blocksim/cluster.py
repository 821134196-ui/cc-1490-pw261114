"""HTTP 客户端 + 双站点进程编排（独立重启 = 杀进程再拉起）。"""
from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional


class ApiError(Exception):
    def __init__(self, status: int, body: dict[str, Any]) -> None:
        super().__init__(f"HTTP {status}: {body}")
        self.status = status
        self.body = body

    @property
    def kind(self) -> Optional[str]:
        return self.body.get("error")


class Client:
    def __init__(self, site_id: str, base: str) -> None:
        self.site_id = site_id
        self.base = base

    def _call(self, method: str, path: str, obj: Optional[dict] = None) -> dict[str, Any]:
        data = json.dumps(obj).encode() if obj is not None else None
        req = urllib.request.Request(
            self.base + path, data=data, method=method,
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return json.loads(resp.read().decode())
        except urllib.error.HTTPError as e:
            raise ApiError(e.code, json.loads(e.read().decode())) from None

    def get(self, path: str) -> dict[str, Any]:
        return self._call("GET", path)

    def post(self, path: str, obj: Optional[dict] = None) -> dict[str, Any]:
        return self._call("POST", path, obj or {})

    # -- 语义化快捷方法 --
    def write(self, op: str, bid: str, payload: str = "") -> dict[str, Any]:
        return self.post("/write", {"op": op, "bid": bid, "payload": payload})

    def replicate(self, mutation: dict[str, Any]) -> dict[str, Any]:
        return self.post("/replicate", {"mutation": mutation})

    def offer(self, mutation: dict[str, Any]) -> dict[str, Any]:
        return self.post("/offer", {"mutation": mutation})

    def checkpoint(self) -> dict[str, Any]:
        return self.post("/checkpoint")

    def rollback(self, cp_seq: Optional[int] = None) -> dict[str, Any]:
        return self.post("/rollback", {"cp_seq": cp_seq})

    def recover_done(self) -> dict[str, Any]:
        return self.post("/recover-done")

    def issue_lease(self, client: str, ttl: float) -> dict[str, Any]:
        return self.post("/leases", {"client": client, "ttl": ttl})

    def read(self, bid: str, lease_id: Optional[str] = None) -> dict[str, Any]:
        path = f"/blocks/{bid}"
        if lease_id:
            path += f"?lease={lease_id}"
        return self.get(path)

    def clock(self, delta: float) -> dict[str, Any]:
        return self.post("/clock", {"delta": delta})

    def gc(self) -> dict[str, Any]:
        return self.post("/gc")

    def gc_gate(self) -> dict[str, Any]:
        return self.get("/gc/gate")

    def stats(self) -> dict[str, Any]:
        return self.get("/stats")

    def state(self) -> dict[str, Any]:
        return self.get("/state")

    def health(self) -> dict[str, Any]:
        return self.get("/health")

    def sample(self, phase: str) -> dict[str, Any]:
        return self.post("/sample", {"phase": phase})

    def set_hw(self, hw: int) -> dict[str, Any]:
        return self.post("/cluster-hw", {"hw": hw})


@dataclass
class SiteProc:
    site_id: str
    port: int
    data_dir: Path
    proc: subprocess.Popen
    budget: int


class Cluster:
    def __init__(self, root: Path, budget: int = 10_000,
                 ports: Optional[dict[str, int]] = None) -> None:
        self.root = root
        self.budget = budget
        ports = ports or {"A": 8201, "B": 8202}
        self.ports = ports
        self.procs: dict[str, SiteProc] = {}
        self.log_dir = root / "logs"
        self.log_dir.mkdir(parents=True, exist_ok=True)

    def client(self, site_id: str) -> Client:
        return Client(site_id, f"http://127.0.0.1:{self.ports[site_id]}")

    def start(self, site_id: str) -> Client:
        data_dir = self.root / f"site-{site_id.lower()}"
        data_dir.mkdir(parents=True, exist_ok=True)
        log = open(self.log_dir / f"site-{site_id.lower()}.log", "a", encoding="utf-8")
        cmd = [sys.executable, "-m", "blocksim.server",
               "--site", site_id,
               "--data-dir", str(data_dir),
               "--port", str(self.ports[site_id]),
               "--budget", str(self.budget)]
        proc = subprocess.Popen(cmd, cwd=Path(__file__).resolve().parent.parent,
                                stdout=log, stderr=subprocess.STDOUT)
        self.procs[site_id] = SiteProc(site_id, self.ports[site_id], data_dir, proc, self.budget)
        c = self.client(site_id)
        for _ in range(100):
            try:
                c.health()
                return c
            except Exception:
                time.sleep(0.05)
        raise RuntimeError(f"站点 {site_id} 启动超时")

    def stop(self, site_id: str) -> None:
        sp = self.procs.pop(site_id)
        sp.proc.terminate()
        try:
            sp.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            sp.proc.kill()

    def restart(self, site_id: str) -> Client:
        """独立重启：杀进程，磁盘状态原样保留，再拉起。"""
        self.stop(site_id)
        return self.start(site_id)

    def stop_all(self) -> None:
        for sid in list(self.procs):
            self.stop(sid)

    def replicate_commit(self, primary: Client, replica: Client,
                         mutation: dict[str, Any]) -> None:
        """把主站点的提交复制到从站点（带反熵 offer 预检查演示）。"""
        try:
            verdict = replica.offer(mutation)
            if not verdict.get("accept", False):
                return  # 对端已有或拒绝
        except ApiError as e:
            if e.kind == "FENCED":
                raise
            raise
        replica.replicate(mutation)
        primary.set_hw(mutation["seq"])
        replica.set_hw(mutation["seq"])
