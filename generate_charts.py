import json
import os
import html


SOURCE = os.path.join("results", "experiment_summary.json")
OUTPUT_DIR = os.path.join("results", "graphs")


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


if __name__ == "__main__":
    main()
