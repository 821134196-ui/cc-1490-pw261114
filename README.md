# 两站点块索引复制模拟

在本机用两个**独立 OS 进程**模拟双站点块索引复制，验证检查点回退、确认删除不复活、
历史读租约、先重建后回收的 GC 闸门，以及多保留空间与停写成本。纯 Python 标准库，无第三方依赖。

## 运行

```bash
python -m blocksim.test_smoke      # 存储引擎级冒烟测试（11 组断言，不起 HTTP）
python -m blocksim.scenario        # 端到端场景：双进程 + 两次回退 + 两次独立重启（39 项断言）
python -m blocksim.report          # 由 run/ 采样生成 report.md 与 report.html
```

产物在 `run/`：

- `events.jsonl` — 事件时间线与全部断言结果
- `metrics.json` — 10 个阶段、两站点的保留/停写采样
- `report.md` / `report.html` — 文字报告与内联 SVG 图表（含悬停提示、暗色模式、数据表）
- `data/site-a|b/` — 站点持久化目录（WAL、graveyard、检查点、payload、租约）

## 模块

| 文件 | 职责 |
|---|---|
| `blocksim/storage.py` | 存储引擎：WAL、graveyard 围栏、检查点/回退、租约、GC 五闸门、预算停写 |
| `blocksim/server.py` | 站点 HTTP 服务（每站点一个独立进程，线程化，标准库 http.server） |
| `blocksim/cluster.py` | HTTP 客户端与进程编排：启动/杀进程/重启、反熵 offer、复制 |
| `blocksim/scenario.py` | 端到端场景与 39 项不变量断言 |
| `blocksim/report.py` | Markdown/HTML 报告与 SVG 图表生成 |
| `blocksim/test_smoke.py` | 引擎级冒烟测试 |
| `DESIGN.zh-CN.md` | 设计说明：两类修改的区分、围栏协议、回退协议、GC 闸门、成本模型 |

## 核心机制（详见 DESIGN.zh-CN.md）

1. **哪类修改保留决定历史**：只有已提交的 PUT/DELETE 进只追加 WAL 并带单调 seq；
   DELETE 写成独立 graveyard 墓碑，**回退不截断**。未提交试探写与内存态不承载历史，回退即弃；
   读租约是会话态，回退保留、TTL 到期失效。
2. **确认删除不复活（I2）**：generation 围栏在接收端对本地写、复制、反熵 offer 统一强制；
   被墓碑围栏的旧代任何来源都返回 `FENCED`；只有更高 generation 的重建合法（新块语义）。
3. **先重建后回收（I4）**：GC 需同时满足 G1 索引重建且非 RECOVERING、G2 复制追平、
   G3 无有效租约、G4 墓碑持久化、G5 只回收已提交对象。墓碑 payload 可回收，围栏条目永久保留。
4. **停写成本**：保留超预算只拒新 PUT（503 可重试），DELETE/复制/读/租约照常；
   GC 回落到 80% 低水位后自动解除。
