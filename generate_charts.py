import json
import os
import html
import csv

import matplotlib.pyplot as plt
import numpy as np


SOURCE = os.path.join("results", "experiment_summary.json")
OUTPUT_DIR = os.path.join("results", "graphs")
CHART_OUTPUT_DIR = os.path.join("results", "charts")
RESULTS_SOURCE = os.path.join("results", "experiment_results.csv")
SUMMARY_SOURCE = os.path.join("results", "experiment_summary.csv")

MODE_NAMES = {"baseline": "Sabit", "dynamic": "Dinamik"}
SCENARIO_NAMES = {
    "senaryo_orta": "Orta",
    "senaryo_ana_cadde_yogunluk_artisi": "Ana Cadde",
    "senaryo_yanyol_yogunluk": "Yan Yol",
}


def read_csv(path):
    with open(path, "r", encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def set_chart_style():
    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "axes.titlesize": 16,
        "axes.labelsize": 12,
        "xtick.labelsize": 11,
        "ytick.labelsize": 10,
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "axes.edgecolor": "#697386",
        "axes.grid": True,
        "axes.axisbelow": True,
        "grid.color": "#DDE3EA",
        "grid.linewidth": 0.8,
    })


def annotate_bars(ax, fmt="{:.2f}", offset=0.0, text_color="#17243A"):
    for patch in ax.patches:
        height = patch.get_height()
        ax.annotate(
            fmt.format(height),
            xy=(patch.get_x() + patch.get_width() / 2, height),
            xytext=(0, 6 if height >= 0 else -12),
            textcoords="offset points",
            ha="center",
            va="bottom" if height >= 0 else "top",
            fontsize=10,
            fontweight="bold",
            color=text_color,
        )


def mean_by_mode_metric(summary, mean_column):
    values = {}
    for row in summary:
        values.setdefault(row["mode"], []).append(float(row[mean_column]))
    return {
        mode: sum(mode_values) / len(mode_values)
        for mode, mode_values in values.items()
    }


def plot_overall_comparison(summary, metric, title, ylabel, output_path, decimal=2):
    values = mean_by_mode_metric(summary, metric)
    modes = ["baseline", "dynamic"]
    labels = [MODE_NAMES[mode] for mode in modes]
    bar_values = [values[mode] for mode in modes]

    fig, ax = plt.subplots(figsize=(8.5, 5.5), constrained_layout=True)
    colors = ["#4C78A8", "#F28E2B"]
    bars = ax.bar(labels, bar_values, width=0.58, color=colors, edgecolor="white", linewidth=1)
    ax.set_title(title, pad=14, fontweight="bold")
    ax.set_ylabel(ylabel)
    ax.set_ylim(bottom=0)

    for bar, value in zip(bars, bar_values):
        ax.annotate(
            f"{value:.{decimal}f}",
            xy=(bar.get_x() + bar.get_width() / 2, bar.get_height()),
            xytext=(0, 7),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=11,
            fontweight="bold",
            color="#17243A",
        )

    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="x")
    fig.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close(fig)


def plot_corridor_waiting(results, output_path):
    scenarios = [
        "senaryo_orta",
        "senaryo_ana_cadde_yogunluk_artisi",
        "senaryo_yanyol_yogunluk",
    ]
    scenario_labels = [SCENARIO_NAMES[scenario] for scenario in scenarios]
    seed_values = {}
    for row in results:
        if row["corridor_id"] != "gebze_cd":
            continue
        key = (row["scenario"], row["mode"], row["seed"])
        seed_values.setdefault(key, []).append(float(row["avg_waiting_sec"]))

    seed_means = {
        key: sum(values) / len(values)
        for key, values in seed_values.items()
    }
    values = {}
    for mode in ("baseline", "dynamic"):
        values[mode] = [
            sum(
                seed_means[key]
                for key in seed_means
                if key[0] == scenario and key[1] == mode
            ) / len([
                key
                for key in seed_means
                if key[0] == scenario and key[1] == mode
            ])
            for scenario in scenarios
        ]

    x = np.arange(len(scenarios))
    width = 0.34
    fig, ax = plt.subplots(figsize=(9.5, 5.8), constrained_layout=True)
    bars_fixed = ax.bar(
        x - width / 2,
        values["baseline"],
        width,
        label="Sabit",
        color="#4C78A8",
        edgecolor="white",
    )
    bars_dynamic = ax.bar(
        x + width / 2,
        values["dynamic"],
        width,
        label="Dinamik",
        color="#F28E2B",
        edgecolor="white",
    )

    ax.set_title("gebze_cd Koridorunda Ortalama Bekleme Süresi", pad=14, fontweight="bold")
    ax.set_ylabel("Bekleme Süresi (sn)")
    ax.set_xticks(x, scenario_labels)
    ax.set_ylim(bottom=0)
    ax.spines[["top", "right"]].set_visible(False)
    fig.legend(
        handles=[bars_fixed, bars_dynamic],
        labels=["Sabit", "Dinamik"],
        frameon=False,
        ncol=2,
        loc="lower center",
        bbox_to_anchor=(0.5, -0.02),
    )

    for bars in (bars_fixed, bars_dynamic):
        for bar in bars:
            ax.annotate(
                f"{bar.get_height():.2f}",
                xy=(bar.get_x() + bar.get_width() / 2, bar.get_height()),
                xytext=(0, 6),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=10,
                fontweight="bold",
                color="#17243A",
            )

    fig.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close(fig)


def plot_scenario_improvement(summary, output_path):
    scenarios = [
        "senaryo_orta",
        "senaryo_ana_cadde_yogunluk_artisi",
        "senaryo_yanyol_yogunluk",
    ]

    improvements = []
    labels = []
    for scenario in scenarios:
        by_mode = {
            row["mode"]: float(row["avg_waiting_sec_mean"])
            for row in summary
            if row["scenario"] == scenario
        }
        fixed = by_mode["baseline"]
        dynamic = by_mode["dynamic"]
        improvements.append((fixed - dynamic) / fixed * 100 if fixed else 0)
        labels.append(SCENARIO_NAMES[scenario])

    fig, ax = plt.subplots(figsize=(9.5, 5.8), constrained_layout=True)
    colors = ["#2A9D8F" if value >= 0 else "#D1495B" for value in improvements]
    bars = ax.bar(labels, improvements, width=0.58, color=colors, edgecolor="white")
    ax.axhline(0, color="#697386", linewidth=1)
    ax.set_title("Senaryo Bazlı Bekleme Süresi İyileşmesi", pad=14, fontweight="bold")
    ax.set_ylabel("İyileşme (%)")
    ax.spines[["top", "right"]].set_visible(False)

    for bar, value in zip(bars, improvements):
        ax.annotate(
            f"{value:+.1f}%",
            xy=(bar.get_x() + bar.get_width() / 2, bar.get_height()),
            xytext=(0, 6 if value >= 0 else -12),
            textcoords="offset points",
            ha="center",
            va="bottom" if value >= 0 else "top",
            fontsize=11,
            fontweight="bold",
            color="#17243A",
        )

    fig.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close(fig)


def escape_text(value):
    return html.escape(str(value))


def draw_bar_chart(title, metric, summary, output_path):
    comparisons = {}
    for row in summary:
        comparisons.setdefault(row["scenario"], {})[row["mode"]] = row[f"{metric}_mean"]

    labels = {
        "senaryo_orta": "Orta",
        "senaryo_ana_cadde_yogunluk_artisi": "Ana Cadde",
        "senaryo_yanyol_yogunluk": "Yan Yol",
    }
    metric_labels = {
        "weighted_waiting_sec": "Agirlikli Bekleme (sn)",
        "avg_travel_time_sec": "Ortalama Seyahat Suresi (sn)",
        "avg_queue_vehicles": "Ortalama Kuyruk (arac)",
        "avg_queue_length_m": "Ortalama Kuyruk Uzunlugu (m)",
        "avg_stop_count": "Ortalama Durus",
        "throughput_vph": "Throughput (arac/saat)",
    }

    width, height = 900, 520
    left, right, top, bottom = 110, 40, 70, 110
    chart_width = width - left - right
    chart_height = height - top - bottom
    scenarios = [key for key in comparisons]
    values = [
        mode_values
        for mode_values in comparisons.values()
        for _mode in mode_values
    ]
    all_values = [
        value
        for mode_values in comparisons.values()
        for value in mode_values.values()
    ]
    max_value = max(all_values) if all_values else 1.0
    chart_max = max_value * 1.15

    def y_pos(value):
        return top + chart_height - (value / chart_max * chart_height)

    parts = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="#ffffff"/>',
        f'<text x="{width // 2}" y="38" text-anchor="middle" font-family="Segoe UI, Arial" font-size="20" font-weight="700" fill="#17243a">{escape_text(title)}</text>',
    ]

    for tick in range(6):
        value = chart_max * tick / 5
        y = y_pos(value)
        parts.append(
            f'<line x1="{left}" y1="{y:.1f}" x2="{width - right}" y2="{y:.1f}" stroke="#d8dee8" stroke-width="1"/>'
        )
        parts.append(
            f'<text x="{left - 12}" y="{y + 5:.1f}" text-anchor="end" font-family="Segoe UI, Arial" font-size="12" fill="#4b5563">{value:.1f}</text>'
        )

    group_width = chart_width / max(len(scenarios), 1)
    bar_width = min(70, group_width * 0.28)
    colors = {"baseline": "#4c78a8", "dynamic": "#f28e2b"}
    names = {"baseline": "Sabit", "dynamic": "Adaptif"}

    for index, scenario in enumerate(scenarios):
        center = left + group_width * (index + 0.5)
        mode_values = comparisons[scenario]
        for mode_index, mode in enumerate(("baseline", "dynamic")):
            value = mode_values.get(mode)
            if value is None:
                continue
            x = center + (mode_index - 0.5) * (bar_width + 8) - bar_width / 2
            y = y_pos(value)
            bar_height = top + chart_height - y
            parts.append(
                f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_width:.1f}" height="{bar_height:.1f}" rx="3" fill="{colors[mode]}"/>'
            )
            parts.append(
                f'<text x="{x + bar_width / 2:.1f}" y="{y - 8:.1f}" text-anchor="middle" font-family="Segoe UI, Arial" font-size="11" font-weight="700" fill="#17243a">{value:.3f}</text>'
            )
        label = labels.get(scenario, scenario)
        parts.append(
            f'<text x="{center:.1f}" y="{height - bottom + 34}" text-anchor="middle" font-family="Segoe UI, Arial" font-size="13" fill="#17243a">{escape_text(label)}</text>'
        )

    legend_x = width - 230
    for mode_index, mode in enumerate(("baseline", "dynamic")):
        x = legend_x + mode_index * 105
        parts.append(f'<rect x="{x}" y="54" width="14" height="14" rx="2" fill="{colors[mode]}"/>')
        parts.append(
            f'<text x="{x + 20}" y="66" font-family="Segoe UI, Arial" font-size="12" fill="#17243a">{names[mode]}</text>'
        )

    parts.append(
        f'<text x="{width // 2}" y="{height - 16}" text-anchor="middle" font-family="Segoe UI, Arial" font-size="13" fill="#4b5563">{escape_text(metric_labels.get(metric, metric))}</text>'
    )
    parts.append("</svg>")

    with open(output_path, "w", encoding="utf-8") as output:
        output.write("\n".join(parts))


def main():
    if not os.path.exists(SOURCE):
        raise SystemExit(f"Eksik özet dosyası: {SOURCE}")

    with open(SOURCE, "r", encoding="utf-8") as source:
        data = json.load(source)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    summary = data["summary"]
    charts = [
        ("weighted_waiting_sec", "Sabit ve Adaptif Agirlikli Bekleme"),
        ("avg_travel_time_sec", "Sabit ve Adaptif Seyahat Suresi"),
        ("avg_queue_vehicles", "Sabit ve Adaptif Kuyruk Arac Sayisi"),
        ("avg_queue_length_m", "Sabit ve Adaptif Kuyruk Uzunlugu"),
        ("avg_stop_count", "Sabit ve Adaptif Ortalama Durus"),
        ("throughput_vph", "Sabit ve Adaptif Throughput"),
    ]
    for metric, title in charts:
        draw_bar_chart(
            title,
            metric,
            summary,
            os.path.join(OUTPUT_DIR, f"{metric}.svg"),
        )

    print(f"[GRAFIK] {len(charts)} SVG grafik üretildi: {OUTPUT_DIR}")

    os.makedirs(CHART_OUTPUT_DIR, exist_ok=True)
    set_chart_style()
    summary_rows = read_csv(SUMMARY_SOURCE)
    results_rows = read_csv(RESULTS_SOURCE)

    plot_overall_comparison(
        summary_rows,
        "avg_waiting_sec_mean",
        "Sabit ve Dinamik Ortalama Bekleme Süresi",
        "Bekleme Süresi (sn)",
        os.path.join(CHART_OUTPUT_DIR, "01_sabit_vs_dinamik_ortalama_bekleme.png"),
    )
    plot_overall_comparison(
        summary_rows,
        "avg_queue_length_m_mean",
        "Sabit ve Dinamik Ortalama Kuyruk Uzunluğu",
        "Kuyruk Uzunluğu (m)",
        os.path.join(CHART_OUTPUT_DIR, "02_sabit_vs_dinamik_ortalama_kuyruk_uzunlugu.png"),
    )
    plot_corridor_waiting(
        results_rows,
        os.path.join(CHART_OUTPUT_DIR, "03_gebze_cd_koridor_bazli_bekleme.png"),
    )
    plot_scenario_improvement(
        summary_rows,
        os.path.join(CHART_OUTPUT_DIR, "04_senaryo_bazli_yuzde_iyilesme.png"),
    )
    print(f"[GRAFIK] 4 rapor PNG grafiği üretildi: {CHART_OUTPUT_DIR}")


if __name__ == "__main__":
    main()
