"""读取 run/ 下的事件与采样指标，生成 report.md 与 report.html（内联 SVG）。

图表（遵循 dataviz 规范）：
  1. 模式时间带：每站点随阶段的 ONLINE/RECOVERING/STALLED 状态条（status 色 + 文字标签）
  2. 分组柱状：各阶段两站点保留块字节（分类色 A=蓝 B=橙，预算线）
  3. 最终保留构成：两站点堆叠柱（活跃/冗余版本/WAL/检查点/墓碑）
  4. KPI 瓦片 + 完整数据表（对比度 WARN 的补救通道）
"""
from __future__ import annotations

import html
import json
from pathlib import Path

RUN_DIR = Path(__file__).resolve().parent.parent / "run"

# 已用 validate_palette.js 验证的分类槽位（light/dark 各一组）
CAT = {"A": {"light": "#2a78d6", "dark": "#3987e5"},
       "B": {"light": "#eb6834", "dark": "#d95926"}}
SEQ = {"light": "#2a78d6", "dark": "#3987e5"}
STATUS = {  # status 调色板，固定不参与系列着色
    "ONLINE":     {"light": "#0ca30c", "dark": "#0ca30c"},
    "RECOVERING": {"light": "#fab219", "dark": "#fab219"},
    "STALLED":    {"light": "#d03b3b", "dark": "#d03b3b"},
}
STACK = [  # 保留构成的五个部件，同色系不同深浅 + 中性灰
    ("live_bytes", "活跃版本", {"light": "#2a78d6", "dark": "#3987e5"}),
    ("retained_block_bytes", "冗余/墓碑块", {"light": "#86b6ef", "dark": "#1c5cab"}),
    ("wal_bytes", "WAL 日志", {"light": "#6250d6", "dark": "#9085e9"}),
    ("checkpoint_bytes", "检查点", {"light": "#1baf7a", "dark": "#199e70"}),
    ("graveyard_bytes", "墓碑记录", {"light": "#c3c2b7", "dark": "#898781"}),
]


def load() -> tuple[list[dict], list[dict], list[dict]]:
    events: list[dict] = []
    checks: list[dict] = []
    with open(RUN_DIR / "events.jsonl", encoding="utf-8") as f:
        for line in f:
            d = json.loads(line)
            if d.get("phase") == "CHECK":
                checks.append(d)
            else:
                events.append(d)
    metrics = json.load(open(RUN_DIR / "metrics.json", encoding="utf-8"))
    return events, checks, metrics


def phases(metrics: list[dict]) -> list[str]:
    seen: list[str] = []
    for m in metrics:
        if m["phase"] not in seen:
            seen.append(m["phase"])
    return seen


# ---------------------------------------------------------------------------
# Markdown 报告
# ---------------------------------------------------------------------------


def build_markdown(events, checks, metrics) -> str:
    ps = phases(metrics)
    lines = ["# 两站点块索引复制模拟报告", ""]
    passed = sum(1 for c in checks if c["ok"])
    lines += [f"- 断言检查：**{passed}/{len(checks)} 通过**",
              f"- 阶段采样点：{len(ps)} 个", ""]

    lines += ["## 事件时间线", "", "| 阶段 | 事件 | 细节 |", "|---|---|---|"]
    for e in events:
        detail = json.dumps(e["detail"], ensure_ascii=False) if e["detail"] not in (None, "", []) else ""
        lines.append(f"| {e['phase']} | {e['title']} | {detail} |")
    lines.append("")

    lines += ["## 不变量断言", "", "| 结果 | 检查项 | 细节 |", "|---|---|---|"]
    for c in checks:
        lines.append(f"| {'✅' if c['ok'] else '❌'} | {c['name']} | "
                     f"{json.dumps(c.get('detail'), ensure_ascii=False) if c.get('detail') else ''} |")
    lines.append("")

    lines += ["## 分阶段保留指标（字节）", "",
              "| 阶段 | 站点 | 模式 | 水位 | 活跃 | 块保留 | 保留总计 | 预算 | 放大 | 停写/拒写 | 租约 | 墓碑 |",
              "|---|---|---|---|---:|---:|---:|---:|---:|---|---:|---:|"]
    for p in ps:
        for m in [x for x in metrics if x["phase"] == p]:
            lines.append(
                f"| {p} | {m['site']} | {m['mode']} | {m['watermark']}/{m['cluster_hw']} | "
                f"{m['live_bytes']} | {m['retained_block_bytes']} | {m['retained_total']} | "
                f"{m['budget']} | {m['amplification']} | "
                f"{m['stall_events']}/{m['rejected_writes']} | {m['active_leases']} | {m['graveyard_entries']} |")
    lines.append("")

    finals = [m for m in metrics if m["phase"] == "final"]
    lines += ["## 多保留空间与停写成本（终态）", ""]
    for m in finals:
        overhead = m["retained_total"] - m["live_bytes"]
        lines += [
            f"### 站点 {m['site']}",
            f"- 活跃数据 {m['live_bytes']}B，保留总计 {m['retained_total']}B，"
            f"**多保留 {overhead}B（{m['retained_total'] / max(m['live_bytes'], 1):.2f}× 总量放大）**",
            f"- 构成：冗余/墓碑块 {m['retained_block_bytes'] - m['live_bytes']}B + "
            f"WAL {m['wal_bytes']}B + 检查点 {m['checkpoint_bytes']}B + 墓碑记录 {m['graveyard_bytes']}B",
            f"- 停写事件 {m['stall_events']} 次，累计停写 {m['stall_total_ms']:.0f} 虚拟毫秒，"
            f"拒绝新写 {m['rejected_writes']} 次（503 可重试；DELETE/复制/读不受影响）",
            ""]
    lines += [
        "## 成本结论",
        "1. **空间成本**：逻辑删除（墓碑）与历史读租约要求物理 payload 延迟释放，"
        "叠加多版本、WAL 与检查点冗余，终态保留总量是活跃数据的数倍；预算越紧，停写越早。",
        "2. **停写成本**：超预算只停新 PUT（可重试），DELETE/复制/读/租约继续放行，"
        "保证删除围栏与追主不被空间压力堵死；GC 在五闸门满足后释放空间并自动解除停写。",
        "3. **回收被租约 TTL 串行化**：G3 使保留时长 ≥ 最长读租约寿命，这是历史读（I1）的直接代价。",
        ""]
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# HTML / SVG
# ---------------------------------------------------------------------------


def _esc(s) -> str:
    return html.escape(str(s), quote=True)


def chart_mode_strip(metrics: list[dict], ps: list[str]) -> str:
    """两站点模式时间带。"""
    row_h, label_w, gap = 34, 70, 8
    band_w, h = 760, row_h * 2 + gap * 3 + 30
    cell = band_w / len(ps)
    out = [f'<svg viewBox="0 0 {label_w + band_w + 20} {h}" role="img" aria-label="站点模式时间带">']
    for ri, sid in enumerate(("A", "B")):
        y = gap + ri * (row_h + gap)
        out.append(f'<text x="0" y="{y + row_h / 2 + 4}" class="axis-label">{sid} 站</text>')
        for ci, p in enumerate(ps):
            m = next(x for x in metrics if x["phase"] == p and x["site"] == sid)
            x = label_w + ci * cell
            fill = STATUS[m["mode"]]["light"]
            out.append(
                f'<g class="hit"><rect x="{x + 1}" y="{y}" width="{cell - 2}" height="{row_h}" '
                f'rx="4" fill="{fill}"><title>{_esc(p)} / {sid}: {m["mode"]} '
                f'水位{m["watermark"]}/{m["cluster_hw"]}</title></rect>'
                f'<text x="{x + cell / 2}" y="{y + row_h / 2 + 4}" class="band-label">'
                f'{_esc(m["mode"])}</text></g>')
    # 阶段名（倾斜）
    for ci, p in enumerate(ps):
        x = label_w + ci * cell + cell / 2
        out.append(f'<text x="{x}" y="{h - 8}" class="axis-label" text-anchor="end" '
                   f'transform="rotate(-28 {x} {h - 8})">{_esc(p)}</text>')
    out.append("</svg>")
    # 状态图例（icon+文字，非颜色单独表意）
    legend = " ".join(
        f'<span class="legend-item"><span class="swatch" style="background:{v["light"]}"></span>'
        f'{k}</span>' for k, v in STATUS.items())
    return f'<div class="chart-card"><h3>站点模式时间带（两次回退/独立重启/停写）</h3>' \
           f'{"".join(out)}<div class="legend">{legend}</div></div>'


def chart_retained_bars(metrics: list[dict], ps: list[str]) -> str:
    """分组柱：每阶段两站点 retained_block_bytes + 预算线。"""
    w, h = 860, 320
    pad_l, pad_b, pad_t, pad_r = 64, 96, 18, 16
    plot_w = w - pad_l - pad_r
    plot_h = h - pad_t - pad_b
    budget = max(m["budget"] for m in metrics)
    ymax = max([m["retained_block_bytes"] for m in metrics] + [budget]) * 1.15
    group_w = plot_w / len(ps)
    bar_w = min(24, group_w / 3)

    def y(v):
        return pad_t + plot_h - v / ymax * plot_h

    out = [f'<svg viewBox="0 0 {w} {h}" role="img" aria-label="各阶段保留块字节分组柱状图">']
    # 网格 + y 轴刻度
    for i in range(5):
        v = ymax * i / 4
        yy = y(v)
        out.append(f'<line x1="{pad_l}" y1="{yy:.1f}" x2="{w - pad_r}" y2="{yy:.1f}" class="grid"/>')
        out.append(f'<text x="{pad_l - 8}" y="{yy + 4:.1f}" text-anchor="end" class="axis-label">'
                   f'{int(v)}</text>')
    # 预算线
    yy = y(budget)
    out.append(f'<line x1="{pad_l}" y1="{yy:.1f}" x2="{w - pad_r}" y2="{yy:.1f}" class="budget-line"/>')
    out.append(f'<text x="{w - pad_r}" y="{yy - 5:.1f}" text-anchor="end" class="budget-label">'
               f'保留预算 {budget}B</text>')
    # 柱
    for ci, p in enumerate(ps):
        gx = pad_l + ci * group_w + group_w / 2
        for k, sid in enumerate(("A", "B")):
            m = next(x for x in metrics if x["phase"] == p and x["site"] == sid)
            v = m["retained_block_bytes"]
            x = gx + (k - 0.5) * (bar_w + 2) - bar_w / 2
            top = y(v)
            out.append(
                f'<g class="hit"><path d="M{x:.1f},{y(0):.1f} v{-(y(0) - top):.1f} '
                f'a4,4 0 0 1 4,-4 h{bar_w - 8:.1f} a4,4 0 0 1 4,4 v{(y(0) - top):.1f} z" '
                f'fill="{CAT[sid]["light"]}"><title>{_esc(p)} / {sid}: 块保留 {v}B，'
                f'模式 {m["mode"]}，放大 {m["amplification"]}</title></path></g>')
        out.append(f'<text x="{gx:.1f}" y="{h - pad_b + 16}" text-anchor="end" class="axis-label" '
                   f'transform="rotate(-28 {gx:.1f} {h - pad_b + 16})">{_esc(p)}</text>')
    out.append(f'<line x1="{pad_l}" y1="{y(0):.1f}" x2="{w - pad_r}" y2="{y(0):.1f}" class="axis"/>')
    out.append("</svg>")
    legend = " ".join(
        f'<span class="legend-item"><span class="swatch" style="background:{CAT[s]["light"]}"></span>'
        f'站点 {s} 块保留字节</span>' for s in ("A", "B"))
    return f'<div class="chart-card"><h3>各阶段保留块字节 vs 预算（超预算即停写）</h3>' \
           f'{"".join(out)}<div class="legend">{legend}</div></div>'


def chart_stack(metrics: list[dict]) -> str:
    """终态保留总量堆叠构成（两站点）。"""
    finals = [m for m in metrics if m["phase"] == "final"]
    # retained_block_bytes 含 live，构成里把冗余部分拆开
    rows = []
    for m in finals:
        rows.append({
            "site": m["site"],
            "live_bytes": m["live_bytes"],
            "retained_block_bytes": m["retained_block_bytes"] - m["live_bytes"],
            "wal_bytes": m["wal_bytes"],
            "checkpoint_bytes": m["checkpoint_bytes"],
            "graveyard_bytes": m["graveyard_bytes"],
        })
    w, h = 560, 300
    pad_l, pad_b, pad_t, pad_r = 64, 40, 18, 16
    plot_h = h - pad_t - pad_b
    ymax = max(sum(r[k] for k, _, _ in STACK) for r in rows) * 1.1
    bar_w, gap = 48, 90
    base_x = pad_l + 60

    def y(v):
        return pad_t + plot_h - v / ymax * plot_h

    out = [f'<svg viewBox="0 0 {w} {h}" role="img" aria-label="终态保留空间构成堆叠柱">']
    for i in range(5):
        v = ymax * i / 4
        yy = y(v)
        out.append(f'<line x1="{pad_l}" y1="{yy:.1f}" x2="{w - pad_r}" y2="{yy:.1f}" class="grid"/>')
        out.append(f'<text x="{pad_l - 8}" y="{yy + 4:.1f}" text-anchor="end" class="axis-label">'
                   f'{int(v)}</text>')
    for ri, r in enumerate(rows):
        x = base_x + ri * (bar_w + gap)
        cum = 0
        for key, label, color in STACK:
            v = r[key]
            if v <= 0:
                continue
            top = y(cum + v)
            bottom = y(cum)
            out.append(
                f'<g class="hit"><rect x="{x}" y="{top:.1f}" width="{bar_w}" '
                f'height="{(bottom - top - 2):.1f}" fill="{color["light"]}">'
                f'<title>站点 {r["site"]} / {label}: {v}B</title></rect></g>')
            cum += v
        out.append(f'<text x="{x + bar_w / 2}" y="{h - pad_b + 18}" text-anchor="middle" '
                   f'class="axis-label">站点 {r["site"]}</text>')
        out.append(f'<text x="{x + bar_w / 2}" y="{y(cum) - 6:.1f}" text-anchor="middle" '
                   f'class="direct-label">{cum}B</text>')
    out.append(f'<line x1="{pad_l}" y1="{y(0):.1f}" x2="{w - pad_r}" y2="{y(0):.1f}" class="axis"/>')
    out.append("</svg>")
    legend = " ".join(
        f'<span class="legend-item"><span class="swatch" style="background:{c["light"]}"></span>'
        f'{label}</span>' for _, label, c in STACK)
    return f'<div class="chart-card"><h3>终态保留空间构成（多保留了什么）</h3>' \
           f'{"".join(out)}<div class="legend">{legend}</div></div>'


def kpi_tiles(metrics: list[dict], checks: list[dict]) -> str:
    finals = [m for m in metrics if m["phase"] == "final"]
    total_live = sum(m["live_bytes"] for m in finals)
    total_keep = sum(m["retained_total"] for m in finals)
    stalls = sum(m["stall_events"] for m in finals)
    rejected = sum(m["rejected_writes"] for m in finals)
    passed = sum(1 for c in checks if c["ok"])
    tiles = [
        ("断言通过", f"{passed}/{len(checks)}", "I1~I5 全部不变量"),
        ("保留总量放大", f"{total_keep / max(total_live, 1):.2f}×",
         f"活跃 {total_live}B / 保留 {total_keep}B"),
        ("停写事件", str(stalls), "超预算触发，GC 后自动解除"),
        ("拒绝新写", str(rejected), "503 可重试，删除/复制/读不停"),
    ]
    return '<div class="kpi-row">' + "".join(
        f'<div class="stat-tile"><div class="stat-label">{l}</div>'
        f'<div class="stat-value">{v}</div><div class="stat-delta">{_esc(d)}</div></div>'
        for l, v, d in tiles) + "</div>"


def data_table(metrics: list[dict], ps: list[str]) -> str:
    head = ("阶段", "站点", "模式", "水位", "活跃B", "块保留B", "保留总计B", "预算B",
            "放大", "停写", "拒写", "租约", "墓碑")
    body = []
    for p in ps:
        for m in [x for x in metrics if x["phase"] == p]:
            body.append((p, m["site"], m["mode"], f'{m["watermark"]}/{m["cluster_hw"]}',
                         m["live_bytes"], m["retained_block_bytes"], m["retained_total"],
                         m["budget"], m["amplification"], m["stall_events"],
                         m["rejected_writes"], m["active_leases"], m["graveyard_entries"]))
    return '<div class="chart-card"><h3>完整采样数据表（所有图表数值的可核对视图）</h3>' \
           '<table><thead><tr>' + "".join(f"<th>{h}</th>" for h in head) + "</tr></thead><tbody>" + \
           "".join("<tr>" + "".join(f"<td>{_esc(c)}</td>" for c in row) + "</tr>" for row in body) + \
           "</tbody></table></div>"


def build_html(events, checks, metrics) -> str:
    ps = phases(metrics)
    passed = sum(1 for c in checks if c["ok"])
    timeline = "".join(
        f'<li><span class="phase-tag">{_esc(e["phase"])}</span> {_esc(e["title"])}'
        + (f'<code>{_esc(json.dumps(e["detail"], ensure_ascii=False))}</code>'
           if e["detail"] not in (None, "", []) else "") + "</li>"
        for e in events)
    checks_html = "".join(
        f'<li class="{"ok" if c["ok"] else "bad"}">{"✅" if c["ok"] else "❌"} {_esc(c["name"])}</li>'
        for c in checks)
    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>两站点块索引复制模拟报告</title>
<style>
:root {{
  --surface: #fcfcfb; --page: #f9f9f7; --ink: #0b0b0b; --ink-2: #52514e;
  --muted: #898781; --grid: #e1e0d9; --axis: #c3c2b7; --border: rgba(11,11,11,.10);
}}
@media (prefers-color-scheme: dark) {{
  :root {{ --surface: #1a1a19; --page: #0d0d0d; --ink: #f0efec; --ink-2: #c3c2b7;
    --muted: #898781; --grid: #2c2c2a; --axis: #383835; --border: rgba(255,255,255,.10); }}
}}
* {{ box-sizing: border-box; }}
body {{ margin:0; background:var(--page); color:var(--ink);
  font: 14px/1.6 system-ui,-apple-system,"Segoe UI",sans-serif; }}
.wrap {{ max-width: 960px; margin: 0 auto; padding: 28px 20px 60px; }}
h1 {{ font-size: 24px; margin: 0 0 6px; }}
h2 {{ font-size: 18px; margin: 32px 0 10px; }}
h3 {{ font-size: 15px; margin: 0 0 12px; color: var(--ink-2); font-weight: 600; }}
.sub {{ color: var(--ink-2); margin-bottom: 20px; }}
.chart-card, .kpi-row > div {{ background: var(--surface); border:1px solid var(--border);
  border-radius: 10px; padding: 16px; }}
.chart-card {{ margin-bottom: 18px; overflow-x:auto; }}
.kpi-row {{ display:grid; grid-template-columns: repeat(4,1fr); gap:12px; margin: 18px 0; }}
.stat-label {{ color: var(--ink-2); font-size:12px; }}
.stat-value {{ font-size:30px; font-weight:650; margin:2px 0; }}
.stat-delta {{ color: var(--muted); font-size:12px; }}
svg {{ width:100%; height:auto; display:block; }}
.grid {{ stroke: var(--grid); stroke-width:1; }}
.axis {{ stroke: var(--axis); stroke-width:1; }}
.axis-label {{ fill: var(--muted); font-size:11px; }}
.band-label {{ fill:#fff; font-size:11px; font-weight:600; }}
.direct-label {{ fill: var(--ink); font-size:11px; font-weight:600; }}
.budget-line {{ stroke:#d03b3b; stroke-width:1.5; stroke-dasharray:5 4; }}
.budget-label {{ fill:#d03b3b; font-size:11px; font-weight:600; }}
.legend {{ display:flex; flex-wrap:wrap; gap:14px; margin-top:10px; font-size:12px; color:var(--ink-2); }}
.legend-item {{ display:inline-flex; align-items:center; gap:6px; }}
.swatch {{ width:12px; height:12px; border-radius:3px; display:inline-block; }}
.hit {{ cursor:default; }}
table {{ border-collapse:collapse; width:100%; font-size:12.5px; }}
th,td {{ border-bottom:1px solid var(--grid); padding:6px 8px; text-align:left;
  font-variant-numeric: tabular-nums; }}
th {{ color: var(--ink-2); font-weight:600; }}
ul.timeline {{ list-style:none; padding:0; margin:0; }}
ul.timeline li {{ padding:6px 0; border-bottom:1px solid var(--grid); }}
.phase-tag {{ display:inline-block; min-width:34px; color:var(--ink-2); font-weight:600;
  font-size:12px; margin-right:6px; }}
code {{ background: var(--grid); padding:1px 6px; border-radius:4px; font-size:11.5px;
  margin-left:8px; color:var(--ink-2); }}
ul.checks {{ columns:2; list-style:none; padding:0; font-size:13px; }}
ul.checks li {{ padding:3px 0; break-inside:avoid; }}
li.bad {{ color:#d03b3b; font-weight:600; }}
@media (max-width:720px) {{ .kpi-row {{ grid-template-columns:repeat(2,1fr); }} ul.checks {{ columns:1; }} }}
</style></head>
<body><div class="wrap">
<h1>两站点块索引复制：检查点回退 · 删除围栏 · 先重建后回收</h1>
<div class="sub">独立 OS 进程双站点 · 两次检查点回退 · 各含一次独立重启 · {passed}/{len(checks)} 断言通过</div>
{kpi_tiles(metrics, checks)}
<h2>站点模式与保留空间</h2>
{chart_mode_strip(metrics, ps)}
{chart_retained_bars(metrics, ps)}
{chart_stack(metrics)}
{data_table(metrics, ps)}
<h2>事件时间线</h2>
<ul class="timeline">{timeline}</ul>
<h2>不变量断言（I1 历史读 / I2 删除不复活 / I3 三态并存 / I4 GC 闸门 / I5 独立重启）</h2>
<ul class="checks">{checks_html}</ul>
</div></body></html>"""


def main() -> None:
    events, checks, metrics = load()
    (RUN_DIR / "report.md").write_text(build_markdown(events, checks, metrics), encoding="utf-8")
    (RUN_DIR / "report.html").write_text(build_html(events, checks, metrics), encoding="utf-8")
    print(f"report.md / report.html 已生成；{sum(1 for c in checks if c['ok'])}/{len(checks)} 断言通过")


if __name__ == "__main__":
    main()
