#!/usr/bin/env python3
"""Validate project outputs with direct Python counts."""

import argparse
import csv
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = ROOT / "Comp3006J MiniProject 2 Dataset.csv"
DEFAULT_OUTPUT_DIR = ROOT / "outputs"
DEFAULT_EVIDENCE = ROOT / "evidence" / "validation.txt"


def read_dataset(input_path: Path) -> list[dict[str, str]]:
    with input_path.open(newline="", encoding="utf-8") as input_file:
        return list(csv.DictReader(input_file))


def read_tsv_counts(path: Path) -> dict[str, int]:
    counts = {}
    with path.open(encoding="utf-8") as input_file:
        for line in input_file:
            line = line.strip()
            if not line:
                continue
            key, value = line.split("\t", 1)
            counts[key] = int(value)
    return counts


def compute_abnormal(rows: list[dict[str, str]]) -> dict[str, list[str]]:
    stats = defaultdict(
        lambda: {"low_battery": False, "error_count": 0, "high_temperature_count": 0}
    )
    for row in rows:
        device_id = row["device_id"]
        try:
            battery_level = int(row["battery_level"])
        except ValueError:
            battery_level = None
        if battery_level is not None and battery_level < 20:
            stats[device_id]["low_battery"] = True
        if row["status"] == "ERROR":
            stats[device_id]["error_count"] += 1
        try:
            value = float(row["value"])
        except ValueError:
            value = None
        if row["sensor_type"] == "temperature" and value is not None and value > 32:
            stats[device_id]["high_temperature_count"] += 1

    abnormal = {}
    for device_id, values in stats.items():
        reasons = []
        if values["low_battery"]:
            reasons.append("low battery")
        if values["error_count"] >= 3:
            reasons.append("repeated errors")
        if values["high_temperature_count"] >= 3:
            reasons.append("repeated high temperature")
        if reasons:
            abnormal[device_id] = reasons
    return abnormal


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--evidence", type=Path, default=DEFAULT_EVIDENCE)
    args = parser.parse_args()

    rows = read_dataset(args.input)

    direct_sensor_counts = Counter(row["sensor_type"] for row in rows)
    output_sensor_counts = read_tsv_counts(args.output_dir / "sensor_type_counts.txt")
    sensor_ok = dict(direct_sensor_counts) == output_sensor_counts

    direct_building_counts = Counter(
        row["building"] for row in rows if row["status"] in {"WARNING", "ERROR"}
    )
    output_building_counts = read_tsv_counts(args.output_dir / "building_warning_error_counts.txt")
    building_ok = dict(direct_building_counts) == output_building_counts

    direct_device_counts = Counter(row["device_id"] for row in rows)
    expected_top10 = dict(sorted(direct_device_counts.items(), key=lambda item: (-item[1], item[0]))[:10])
    output_top10 = read_tsv_counts(args.output_dir / "top10_devices.txt")
    top10_ok = expected_top10 == output_top10

    lines = [
        "Validation evidence",
        f"dataset_rows={len(rows)}",
        "",
        "Check 1: event count by sensor type",
        f"direct_python_temperature={direct_sensor_counts['temperature']}",
        f"mapreduce_temperature={output_sensor_counts.get('temperature')}",
        f"all_sensor_type_counts_match={sensor_ok}",
        "",
        "Check 2: warning/error count by building",
        f"direct_python_Library={direct_building_counts['Library']}",
        f"mapreduce_Library={output_building_counts.get('Library')}",
        f"all_building_counts_match={building_ok}",
        "",
        "Check 3: top 10 most active devices",
        f"direct_python_top_device={next(iter(expected_top10.items()))}",
        f"mapreduce_top_device={next(iter(output_top10.items()))}",
        f"top10_devices_match={top10_ok}",
    ]

    abnormal_path = args.output_dir / "abnormal_devices.csv"
    if abnormal_path.exists():
        direct_abnormal = compute_abnormal(rows)
        with abnormal_path.open(newline="", encoding="utf-8") as input_file:
            ray_rows = list(csv.DictReader(input_file))
        ray_abnormal = {
            row["device_id"]: [reason.strip() for reason in row["reason"].split(";")]
            for row in ray_rows
        }
        ray_ok = direct_abnormal == ray_abnormal
        first_ray = ray_rows[0] if ray_rows else {}
        first_device = first_ray.get("device_id", "")
        lines.extend(
            [
                "",
                "Check 4: Ray abnormal-device output",
                f"direct_python_abnormal_count={len(direct_abnormal)}",
                f"ray_output_abnormal_count={len(ray_rows)}",
                f"all_ray_abnormal_reasons_match={ray_ok}",
                f"first_ray_device={first_device}",
                f"first_ray_device_direct_reasons={direct_abnormal.get(first_device)}",
            ]
        )

    args.evidence.parent.mkdir(parents=True, exist_ok=True)
    args.evidence.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"validation evidence: {args.evidence}")
    print(f"sensor counts match: {sensor_ok}")
    print(f"building counts match: {building_ok}")
    print(f"top10 match: {top10_ok}")


if __name__ == "__main__":
    main()
