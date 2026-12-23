"""Cluster power per minute as the stream computed it, with the cap and alerts."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import psycopg


def plot(pg_url: str, out: Path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    with psycopg.connect(pg_url) as con:
        power = pd.DataFrame(con.execute(
            "select minute, mean_w from cluster_power_1m order by minute").fetchall(),
            columns=["minute", "mean_w"])
        alerts = pd.DataFrame(con.execute(
            "select minute, mean_w, cap_w from power_alerts order by minute").fetchall(),
            columns=["minute", "mean_w", "cap_w"])

    text, text2, grid = "#191919", "#666666", "#e6e6e6"
    plt.rcParams.update({"font.size": 10, "axes.edgecolor": text2, "xtick.color": text2,
                         "ytick.color": text2, "axes.labelcolor": text})
    fig, ax = plt.subplots(figsize=(11, 3.8), constrained_layout=True)
    ax.plot(power.minute, power.mean_w / 1e3, color="#257de0", lw=0.8, label="cluster power")
    if len(alerts):
        cap = alerts.cap_w.iloc[0] / 1e3
        ax.axhline(cap, color=text2, lw=1, ls=(0, (4, 3)), label=f"cap ({cap:.0f} kW)")
        ax.scatter(alerts.minute, alerts.mean_w / 1e3, s=8, color="#e0402f", zorder=3,
                   label=f"alerts ({len(alerts)} minutes)")
    ax.set_ylabel("mean power per minute (kW)")
    ax.set_title("Computed by the stream, one point per minute", loc="left", color=text)
    ax.grid(axis="y", color=grid)
    ax.set_axisbelow(True)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.legend(frameon=False, loc="lower right", bbox_to_anchor=(1, 1), ncols=3)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=130)
