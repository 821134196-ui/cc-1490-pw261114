"""站点 HTTP 服务：每个站点是一个独立 OS 进程。

只依赖标准库。线程化 HTTP，Storage 内部有锁保证串行化。
"""
from __future__ import annotations

import argparse
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .storage import (
    FencedError, GcGateError, LeaseExpiredError, Mutation, NotFoundError,
    NotRecoveredError, SimError, StalledError, StaleGenError, Storage,
)


def make_handler(storage: Storage) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):  # 静音
            pass

        def _send(self, code: int, obj: dict) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_err(self, err: SimError) -> None:
            self._send(err.http_status, err.to_dict())

        def _body(self) -> dict:
            n = int(self.headers.get("Content-Length", 0))
            if not n:
                return {}
            return json.loads(self.rfile.read(n).decode())

        def do_GET(self) -> None:
            try:
                if self.path == "/health":
                    self._send(200, {"site": storage.site_id,
                                     "mode": storage.meta["mode"],
                                     "watermark": storage.meta["watermark"]})
                elif self.path == "/stats":
                    self._send(200, storage.space_stats())
                elif self.path == "/gc/gate":
                    self._send(200, storage.gc_gate_report())
                elif self.path == "/state":
                    self._send(200, {
                        "index": storage.index,
                        "graveyard": storage.graveyard,
                        "wal": [m.to_dict() for m in storage.wal],
                        "tentative": storage.tentative,
                        "leases": {k: v.__dict__ for k, v in storage.leases.items()},
                        "checkpoints": storage.list_checkpoints(),
                    })
                elif self.path.startswith("/blocks/"):
                    rest = self.path[len("/blocks/"):]
                    path_part, _, query = rest.partition("?")
                    parts = path_part.split("/")
                    bid = parts[0]
                    lease_id = None
                    for kv in query.split("&"):
                        if kv.startswith("lease="):
                            lease_id = kv[len("lease="):]
                    if lease_id:
                        self._send(200, storage.read_at_lease(bid, lease_id))
                    else:
                        self._send(200, storage.read_current(bid))
                elif self.path == "/leases":
                    self._send(200, {"leases": [v.__dict__
                                                for v in storage.leases.values()]})
                else:
                    self._send(404, {"error": "NOT_FOUND", "message": self.path})
            except SimError as e:
                self._send_err(e)

        def do_POST(self) -> None:
            try:
                body = self._body()
                if self.path == "/write":
                    # 客户端写：propose -> 分配 seq -> 本地提交（对端复制由 driver 编排）
                    if body["op"] == "PUT":
                        tent = storage.propose_put(body["bid"], body["payload"],
                                                   storage.site_id)
                    else:
                        tent = storage.propose_delete(body["bid"], storage.site_id)
                    seq = storage.next_seq()
                    m = storage.commit_tentative(tent, seq)
                    storage.set_cluster_hw(seq)
                    self._send(200, {"committed": m.to_dict()})
                elif self.path == "/replicate":
                    # 对端推来的已提交修改：过围栏后追加（I2 在接收端强制）
                    m = Mutation(**body["mutation"])
                    res = storage.apply_mutation(m)
                    storage.set_cluster_hw(m.seq)
                    self._send(200, res)
                elif self.path == "/offer":
                    # 反熵探测：旧视图在真正推送前先被围栏判定
                    m = Mutation(**body["mutation"])
                    self._send(200, storage.check_offer(m))
                elif self.path == "/leases":
                    if "mirror" in body:
                        # 对端镜像：保持相同 lease_id / view_seq
                        from .storage import Lease as _Lease
                        lease = _Lease(
                            lease_id=body["mirror"], view_seq=body["view_seq"],
                            bids=[b for b, g in storage.index.items()],
                            issued_at=storage.now,
                            expires_at=storage.now + float(body["ttl"]),
                            client=body["client"])
                        storage.leases[lease.lease_id] = lease
                        storage._save_leases()
                        self._send(200, lease.__dict__)
                    else:
                        lease = storage.issue_lease(body["client"], body["ttl"])
                        self._send(200, lease.__dict__)
                elif self.path == "/checkpoint":
                    self._send(200, storage.checkpoint())
                elif self.path == "/rollback":
                    self._send(200, storage.rollback(body.get("cp_seq")))
                elif self.path == "/recover-done":
                    storage.recover_done()
                    self._send(200, {"mode": storage.meta["mode"]})
                elif self.path == "/clock":
                    storage.advance_clock(float(body["delta"]))
                    self._send(200, {"now": storage.now})
                elif self.path == "/gc":
                    self._send(200, storage.run_gc())
                elif self.path == "/gc/dry-run":
                    self._send(200, storage.gc_gate_report())
                elif self.path == "/sample":
                    self._send(200, storage.sample_stats(body["phase"]))
                elif self.path == "/cluster-hw":
                    storage.set_cluster_hw(int(body["hw"]))
                    self._send(200, {"cluster_hw": storage.meta["cluster_hw"]})
                else:
                    self._send(404, {"error": "NOT_FOUND", "message": self.path})
            except SimError as e:
                self._send_err(e)

    return Handler


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--site", required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--budget", type=int, default=10_000)
    args = ap.parse_args()

    storage = Storage(args.data_dir, args.site, retention_budget=args.budget)
    storage.meta["retention_budget"] = args.budget
    storage._save_meta()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(storage))
    print(json.dumps({"event": "site_started", "site": args.site,
                      "port": args.port, "mode": storage.meta["mode"],
                      "watermark": storage.meta["watermark"]}), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()
        sys.exit(0)


if __name__ == "__main__":
    main()
