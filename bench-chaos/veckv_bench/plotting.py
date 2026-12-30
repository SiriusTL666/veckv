"""The four report charts (300 DPI PNG, Chinese labels).

Style: one validated categorical palette in fixed order (blue, orange, aqua; CVD-checked), 2px lines,
>=8px markers with a surface ring, solid hairline grid, no dual axes, legends plus sparse direct labels.
Every number plotted here is also tabulated in results/benchmark_report.md.
"""

from __future__ import annotations

import math
import random
import statistics
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib import font_manager  # noqa: E402
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter  # noqa: E402

SURFACE, INK, INK2, MUTED, GRID, AXIS = "#fcfcfb", "#0b0b0b", "#52514e", "#898781", "#e1e0d9", "#c3c2b7"
BLUE, ORANGE, AQUA = "#2a78d6", "#eb6834", "#1baf7a"
SERIES = (BLUE, ORANGE, AQUA)
CJK_FONTS = ("Microsoft YaHei", "PingFang SC", "Noto Sans SC", "Source Han Sans SC", "WenQuanYi Micro Hei",
             "Noto Sans CJK SC", "SimHei", "Heiti SC", "Noto Sans CJK JP", "Arial Unicode MS")


def setup() -> str:
    available = {f.name for f in font_manager.fontManager.ttflist}
    font = next((name for name in CJK_FONTS if name in available), None)
    if font is None:
        raise RuntimeError("未找到中文字体：Windows 自带微软雅黑；Linux 请安装 fonts-wqy-microhei 或 fonts-noto-cjk，"
                           "或使用 ./run_in_docker.sh 运行")
    plt.rcParams.update({
        "font.family": "sans-serif", "font.sans-serif": [font, "DejaVu Sans"], "axes.unicode_minus": False,
        "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
        "axes.edgecolor": AXIS, "axes.linewidth": 0.8, "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "grid.linestyle": "-", "axes.axisbelow": True,
        "axes.labelcolor": INK2, "axes.titlecolor": INK, "axes.titlesize": 11.5, "axes.titleweight": "bold",
        "axes.titlelocation": "left", "axes.titlepad": 10, "axes.labelsize": 10, "text.color": INK,
        "xtick.color": MUTED, "ytick.color": MUTED, "xtick.labelcolor": INK2, "ytick.labelcolor": INK2,
        "xtick.labelsize": 9, "ytick.labelsize": 9, "xtick.major.size": 0, "ytick.major.size": 0,
        "lines.linewidth": 2, "lines.solid_capstyle": "round", "lines.solid_joinstyle": "round",
        "legend.frameon": False, "legend.fontsize": 9, "legend.labelcolor": INK2,
        "savefig.dpi": 300, "savefig.bbox": "tight", "savefig.pad_inches": 0.25,
    })
    return font


def _marker(ax, x, y, color, **kw):
    """>=8px dots wearing a 2px surface ring."""
    ax.plot(x, y, linestyle="none", marker="o", markersize=8, markerfacecolor=color,
            markeredgecolor=SURFACE, markeredgewidth=2, zorder=4, **kw)


def _line(ax, x, y, color, label, **kw):
    ax.plot(x, y, color=color, label=label, zorder=3, **kw)
    _marker(ax, x, y, color)


def _end_label(ax, x, y, text, dy=0.0):
    ax.annotate(text, (x, y), xytext=(6, dy), textcoords="offset points", va="center", fontsize=8.5, color=INK2)


def _bar_labels(ax, bars, fmt):
    for bar in bars:
        height = bar.get_height()
        ax.annotate(fmt(height), (bar.get_x() + bar.get_width() / 2, height), xytext=(0, 3),
                    textcoords="offset points", ha="center", va="bottom", fontsize=8.5, color=INK2)


def _finish(fig, path: Path, title: str, subtitle: str, footnote: str, rows: int = 1) -> Path:
    """Title block above the panels, footnote below, nothing overlapping."""
    if rows == 1:
        fig.subplots_adjust(top=0.76, bottom=0.18, left=0.06, right=0.96, wspace=0.36)
        title_y, subtitle_y, foot_y = 0.985, 0.905, 0.01
    else:
        fig.subplots_adjust(top=0.86, bottom=0.09, left=0.07, right=0.96, wspace=0.28, hspace=0.42)
        title_y, subtitle_y, foot_y = 0.99, 0.945, 0.005
    fig.text(0.012, title_y, title, ha="left", va="top", fontsize=14, fontweight="bold", color=INK)
    fig.text(0.012, subtitle_y, subtitle, ha="left", va="top", fontsize=10, color=INK2, linespacing=1.5)
    fig.text(0.012, foot_y, footnote, ha="left", va="bottom", fontsize=8, color=MUTED)
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path)
    plt.close(fig)
    return path


def _thousands(ax, axis="y"):
    fmt = FuncFormatter(lambda v, _: f"{v:,.0f}")
    (ax.yaxis if axis == "y" else ax.xaxis).set_major_formatter(fmt)


# ============================== 01 scalability ==============================
def _paired_bars(ax, labels, solid, light, colors, fmt, extra_handles=()):
    """Per shard count: solid bar = data plane, light bar = via gateway (same hue = same shard count)."""
    width = 0.34
    xs = list(range(len(labels)))
    _bar_labels(ax, ax.bar([x - width / 2 - 0.02 for x in xs], solid, width=width, color=colors, zorder=3), fmt)
    _bar_labels(ax, ax.bar([x + width / 2 + 0.02 for x in xs], light, width=width, color=colors, alpha=0.32, zorder=3), fmt)
    ax.set_xticks(xs, labels)
    ax.grid(axis="x", visible=False)
    ax.set_ylim(0, max(solid + light) * 1.3)
    from matplotlib.patches import Patch
    ax.legend(handles=[Patch(facecolor=INK2, label="数据面：预计算向量，直连分片主节点"),
                       Patch(facecolor=INK2, alpha=0.32, label="经 Gateway：含单实例 Embedder"), *extra_handles],
              loc="upper left")


def plot_scalability(data: dict[str, Any], path: Path, footnote: str) -> Path:
    fig, axes = plt.subplots(2, 2, figsize=(15, 10.5))
    (qps_ax, p99_ax), (write_ax, search_ax) = axes
    configs = sorted(data["configs"].items(), key=lambda kv: int(kv[0]))
    colors = list(SERIES[:len(configs)])
    for (shards, cfg), color in zip(configs, colors):
        docs = [s["docs"] for s in cfg["stages"]]
        qps = [s["search"]["throughput_rps"] for s in cfg["stages"]]
        p99 = [s["search"]["p99"] for s in cfg["stages"]]
        _line(qps_ax, docs, qps, color, f"{shards} 分片")
        _line(p99_ax, docs, p99, color, f"{shards} 分片")
    caps = [cfg["embedder"]["throughput_rps"] for _, cfg in configs if cfg.get("embedder")]
    top = max(s["search"]["throughput_rps"] for _, cfg in configs for s in cfg["stages"])
    if caps:
        cap = sum(caps) / len(caps)
        qps_ax.axhline(cap, color=INK2, linewidth=1, zorder=2, label=f"Embedder 单独压测上限 ≈ {cap:,.0f}/s")
        top = max(top, cap)
    qps_ax.set_ylim(0, top * 1.3)
    qps_ax.set(title="经 Gateway 端到端检索吞吐", xlabel="文档规模（篇）", ylabel="QPS（越高越好）")
    p99_ax.set(title="经 Gateway 端到端检索 P99 延迟", xlabel="文档规模（篇）", ylabel="毫秒（越低越好）")
    p99_ax.set_ylim(0, max(s["search"]["p99"] for _, cfg in configs for s in cfg["stages"]) * 1.2)
    for ax in (qps_ax, p99_ax):
        _thousands(ax, "x")
        ax.margins(x=0.12)
    _thousands(qps_ax)
    qps_ax.legend(loc="lower right")
    labels = [f"{shards} 分片" for shards, _ in configs]
    doc_caps = [cfg["embedder_docs"]["throughput_rps"] for _, cfg in configs if cfg.get("embedder_docs")]
    handles = []
    if doc_caps:
        from matplotlib.lines import Line2D
        cap = sum(doc_caps) / len(doc_caps)
        write_ax.axhline(cap, color=INK2, linewidth=1, zorder=4)
        handles.append(Line2D([], [], color=INK2, linewidth=1, label=f"Embedder 单独向量化整篇文档 ≈ {cap:,.0f}/s"))
    if all(cfg.get("dataplane") for _, cfg in configs):
        _paired_bars(write_ax, labels, [cfg["dataplane"]["write"]["throughput_rps"] for _, cfg in configs],
                     [cfg["write_docs_per_s"] for _, cfg in configs], colors, lambda v: f"{v:,.0f}", handles)
        _paired_bars(search_ax, labels, [cfg["dataplane"]["search"]["throughput_rps"] for _, cfg in configs],
                     [cfg["stages"][-1]["search"]["throughput_rps"] for _, cfg in configs], colors, lambda v: f"{v:,.0f}")
    write_ax.set(title="写入吞吐（SYNC 复制）", ylabel="文档/秒（越高越好）")
    search_ax.set(title=f"检索吞吐（{data['stages'][-1]:,} 篇文档）", ylabel="QPS（越高越好）")
    return _finish(fig, path, "图 1  水平扩展性：1 / 2 / 4 分片",
                   f"每种分片数都是全新集群（每分片 1 主 1 从，SYNC 复制）。上排：经 Gateway 端到端，{data['concurrency']} 并发闭环"
                   f"（{data.get('client', '多进程客户端')}）"
                   f"{data['duration_s']:g} 秒/点，HNSW Top-{data['top_k']}；\n下排：同样的一致性哈希路由、KV+向量双写与 Scatter-Gather，"
                   f"但用预计算向量绕过单实例 Embedder，单独衡量分片存储层的扩展能力", footnote, rows=2)


# ============================== 02 consistency ==============================
def plot_consistency(data: dict[str, Any], path: Path, footnote: str) -> Path:
    fig, axes = plt.subplots(1, 2, figsize=(14, 5.6))
    delays = data["delays"]
    for mode, color in (("SYNC", BLUE), ("ASYNC", ORANGE)):
        rows = data["rows"][mode]
        name = "SYNC 同步强一致" if mode == "SYNC" else "ASYNC 异步最终一致"
        thr = [r["throughput_rps"] for r in rows]
        _line(axes[0], delays, thr, color, name)
        _end_label(axes[0], delays[-1], thr[-1], f"{thr[-1]:.0f}/s")
        p50 = [r["p50"] for r in rows]
        p99 = [r["p99"] for r in rows]
        axes[1].fill_between(delays, p50, p99, color=color, alpha=0.10, linewidth=0, zorder=2)
        axes[1].plot(delays, p99, color=color, linewidth=1, alpha=0.7, zorder=3)
        _line(axes[1], delays, p50, color, name)
        _end_label(axes[1], delays[-1], p50[-1], f"P50 {p50[-1]:.0f} ms")
    axes[0].set(title="写入吞吐", xlabel="注入到副本的单向网络延迟（ms）", ylabel="写/秒（越高越好）")
    axes[1].set(title="写入延迟（实线 P50，浅色带上沿 P99）", xlabel="注入到副本的单向网络延迟（ms）",
                ylabel="毫秒（越低越好）")
    for ax in axes:
        ax.set_xticks(delays)
        ax.set_ylim(bottom=0)
        ax.margins(x=0.1)
    axes[0].legend(loc="lower left")
    return _finish(fig, path, "图 2  一致性与性能权衡：SYNC vs ASYNC 复制",
                   f"经 chaos-agent 对全部副本注入 tc netem 延迟；每点 {data['writes']} 次写入、{data['concurrency']} 并发；"
                   f"SYNC 写入 replicated=true 比例 {data['sync_replicated']:.0%}，ASYNC 为 {data['async_replicated']:.0%}",
                   footnote)


# ============================== 03 index ==============================
def plot_index(data: dict[str, Any], path: Path, footnote: str) -> Path:
    fig, axes = plt.subplots(1, 3, figsize=(16, 5.6), gridspec_kw={"width_ratios": [1.2, 1.0, 0.85]})
    engine = data["engine"]
    sizes = engine["sizes"]
    for index_type, color in (("FLAT", BLUE), ("HNSW", ORANGE)):
        p50 = [row["p50"] for row in engine[index_type]]
        p99 = [row["p99"] for row in engine[index_type]]
        axes[0].fill_between(sizes, p50, p99, color=color, alpha=0.10, linewidth=0, zorder=2)
        _line(axes[0], sizes, p50, color, "FLAT 精确检索" if index_type == "FLAT" else "HNSW 近似检索")
        _end_label(axes[0], sizes[-1], p50[-1], f"{p50[-1]:.2f} ms")
    axes[0].set_xscale("log")
    axes[0].set(title="单分片检索延迟 vs 向量规模", xlabel="向量条数（对数轴）", ylabel="毫秒，实线 P50 / 带上沿 P99")
    axes[0].xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v / 1000:g}k"))
    axes[0].xaxis.set_minor_formatter(NullFormatter())
    axes[0].set_xticks(sizes)
    axes[0].set_ylim(bottom=0)
    axes[0].margins(x=0.18)
    axes[0].legend(loc="upper left")
    recall = [r * 100 for r in engine["recall"]]
    axes[1].axhline(100, color=BLUE, linewidth=1, alpha=0.8, zorder=2)
    axes[1].annotate("FLAT = 100%（精确基准）", (sizes[0], 100), xytext=(0, 6), textcoords="offset points",
                     fontsize=8.5, color=INK2)
    _line(axes[1], sizes, recall, ORANGE, "HNSW")
    for x, y in zip(sizes, recall):
        axes[1].annotate(f"{y:.1f}%", (x, y), xytext=(0, -15), textcoords="offset points", ha="center",
                         fontsize=8, color=INK2)
    axes[1].set_xscale("log")
    axes[1].xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v / 1000:g}k"))
    axes[1].xaxis.set_minor_formatter(NullFormatter())
    axes[1].set_xticks(sizes)
    axes[1].margins(x=0.1)
    low = min(recall)
    axes[1].set_ylim(max(0, math.floor(low / 5) * 5 - 5), 102)
    axes[1].set(title="HNSW Recall@10（以 FLAT 为真值）", xlabel="向量条数（对数轴）", ylabel="Recall@10（%）")
    e2e = data["e2e"]
    groups = ["P50", "P99"]
    width = 0.32
    for offset, (index_type, color) in zip((-width / 2 - 0.02, width / 2 + 0.02), (("FLAT", BLUE), ("HNSW", ORANGE))):
        values = [e2e[index_type]["p50"], e2e[index_type]["p99"]]
        bars = axes[2].bar([i + offset for i in range(2)], values, width=width, color=color, zorder=3, label=index_type)
        _bar_labels(axes[2], bars, lambda v: f"{v:.1f}")
    axes[2].set_xticks(range(2), groups)
    axes[2].grid(axis="x", visible=False)
    axes[2].legend(loc="upper left")
    axes[2].set(title="端到端检索延迟（经 Gateway）", ylabel="毫秒（越低越好）")
    axes[2].annotate(f"HNSW Recall@10 = {e2e['recall'] * 100:.1f}%", (0.98, 0.97), xycoords="axes fraction",
                     ha="right", va="top", fontsize=9, color=INK2)
    axes[2].set_ylim(0, max(e2e["FLAT"]["p99"], e2e["HNSW"]["p99"]) * 1.25)
    return _finish(fig, path, "图 3  索引精度与速度权衡：FLAT vs HNSW",
                   f"左、中：独立向量分片引擎，{engine['queries']} 条留出查询、Top-10，数据为语料句子的真实 bge-small-zh 嵌入；"
                   f"右：{e2e['docs']} 篇文档、{e2e['queries']} 条查询经 Gateway 双分片检索", footnote)


# ============================== 04 failover ==============================
def plot_failover(data: dict[str, Any], path: Path, footnote: str) -> Path:
    fig = plt.figure(figsize=(15, 6.2))
    grid = fig.add_gridspec(2, 2, width_ratios=[1.0, 1.25], hspace=0.55)
    rto_ax = fig.add_subplot(grid[:, 0])
    search_ax = fig.add_subplot(grid[0, 1])
    write_ax = fig.add_subplot(grid[1, 1], sharex=search_ax)
    groups = [(k, v) for k, v in data["rto_s"].items() if v]
    rng = random.Random(7)
    for index, (name, values) in enumerate(groups):
        xs = [index + rng.uniform(-0.1, 0.1) for _ in values]
        _marker(rto_ax, xs, values, BLUE, alpha=0.85)
        median = statistics.median(values)
        rto_ax.plot([index - 0.22, index + 0.22], [median, median], color=INK, linewidth=2, zorder=5)
        rto_ax.annotate(f"中位 {median:.2f} s\n(n={len(values)})", (index + 0.24, median), xytext=(2, 0),
                        textcoords="offset points", ha="left", va="center", fontsize=8.5, color=INK2)
    rto_ax.set_yscale("log")
    rto_ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0, 3.0)))
    rto_ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    rto_ax.yaxis.set_minor_formatter(NullFormatter())
    rto_ax.set_xticks(range(len(groups)), [name for name, _ in groups])
    rto_ax.set_xlim(-0.5, len(groups) - 0.2)
    rto_ax.grid(axis="x", visible=False)
    rto_ax.set(title="故障切换耗时（RTO）分布", ylabel="秒（对数轴，越低越好）")
    timeline = data["timeline"]
    for ax, key, color, name in ((search_ax, "search", BLUE, "检索成功率"), (write_ax, "write", ORANGE, "写入成功率")):
        rows = timeline[key]
        xs, ys = [r["t"] for r in rows], [r["success_rate"] * 100 for r in rows]
        ax.plot(xs, ys, color=color, zorder=3)
        _marker(ax, [xs[-1]], [ys[-1]], color)
        for t, text in timeline["events"]:
            ax.axvline(t, color=INK2, linewidth=1, zorder=1)
            if ax is search_ax:
                ax.annotate(text, (t, 50), xytext=(4, 0), textcoords="offset points", fontsize=8.5, color=INK2,
                            va="center", bbox={"boxstyle": "square,pad=0.15", "facecolor": SURFACE, "edgecolor": "none"})
        ax.set_ylim(-6, 106)
        ax.set_yticks([0, 50, 100])
        ax.set_ylabel("%")
        ax.set_title(f"{name}（每 0.5 s）", fontsize=10.5)
    search_ax.tick_params(labelbottom=False)
    write_ax.set_xlabel("相对注入故障的时间（秒）")
    return _finish(fig, path, "图 4  容错恢复耗时（RTO）与故障注入期间成功率", data["subtitle"], footnote)
