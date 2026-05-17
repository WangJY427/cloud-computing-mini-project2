#!/usr/bin/env python3
"""Ray abnormal-device detection for the smart-campus IoT dataset."""

import argparse
import csv
import sys
import time
from collections import defaultdict
from pathlib import Path

import ray

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = ROOT / "Comp3006J MiniProject 2 Dataset.csv"
DEFAULT_OUTPUT = ROOT / "outputs" / "abnormal_devices.csv"
DEFAULT_EVIDENCE = ROOT / "evidence" / "ray_runtime.txt"

FIELDNAMES = [
    "timestamp",
    "device_id",
    "building",
    "floor",
    "room",
    "sensor_type",
    "event_type",
    "value",
    "status",
    "battery_level",
]


def parse_int(value: str) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def parse_float(value: str) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def blank_stats() -> dict[str, object]:
    return {
        "building": "",
        "low_battery": False,
        "error_count": 0,
        "high_temperature_count": 0,
    }


@ray.remote
def process_chunk(rows: list[dict[str, str]]) -> dict[str, dict[str, object]]:
    partial: dict[str, dict[str, object]] = defaultdict(blank_stats)

    for row in rows:
        device_id = row.get("device_id", "").strip()
        if not device_id:
            continue

        stats = partial[device_id]
        building = row.get("building", "").strip()
        if building and not stats["building"]:
            stats["building"] = building

        battery_level = parse_int(row.get("battery_level", ""))
        if battery_level is not None and battery_level < 20:
            stats["low_battery"] = True

        if row.get("status", "").strip().upper() == "ERROR":
            stats["error_count"] = int(stats["error_count"]) + 1

        sensor_type = row.get("sensor_type", "").strip().lower()
        value = parse_float(row.get("value", ""))
        if sensor_type == "temperature" and value is not None and value > 32:
            stats["high_temperature_count"] = int(stats["high_temperature_count"]) + 1

    return dict(partial)


def read_rows(input_path: Path) -> list[dict[str, str]]:
    with input_path.open(newline="", encoding="utf-8") as input_file:
        reader = csv.DictReader(input_file, fieldnames=FIELDNAMES)
        rows = []
        for row in reader:
            if row.get("timestamp") == "timestamp":
                continue
            rows.append(row)
        return rows


def chunk_rows(rows: list[dict[str, str]], chunk_count: int) -> list[list[dict[str, str]]]:
    if chunk_count <= 0:
        raise ValueError("chunk_count must be positive")
    chunk_size = max(1, (len(rows) + chunk_count - 1) // chunk_count)
    return [rows[index : index + chunk_size] for index in range(0, len(rows), chunk_size)]


def merge_partials(partials: list[dict[str, dict[str, object]]]) -> dict[str, dict[str, object]]:
    merged: dict[str, dict[str, object]] = defaultdict(blank_stats)

    for partial in partials:
        for device_id, stats in partial.items():
            target = merged[device_id]
            if stats.get("building") and not target["building"]:
                target["building"] = stats["building"]
            target["low_battery"] = bool(target["low_battery"]) or bool(stats.get("low_battery"))
            target["error_count"] = int(target["error_count"]) + int(stats.get("error_count", 0))
            target["high_temperature_count"] = int(target["high_temperature_count"]) + int(
                stats.get("high_temperature_count", 0)
            )

    return dict(merged)


def abnormal_reasons(stats: dict[str, object]) -> list[str]:
    reasons = []
    if bool(stats.get("low_battery")):
        reasons.append("low battery")
    if int(stats.get("error_count", 0)) >= 3:
        reasons.append("repeated errors")
    if int(stats.get("high_temperature_count", 0)) >= 3:
        reasons.append("repeated high temperature")
    return reasons


def build_abnormal_rows(merged: dict[str, dict[str, object]]) -> list[dict[str, str]]:
    abnormal_rows = []
    for device_id, stats in merged.items():
        reasons = abnormal_reasons(stats)
        if not reasons:
            continue
        abnormal_rows.append(
            {
                "device_id": device_id,
                "building": str(stats.get("building", "")),
                "reason": "; ".join(reasons),
            }
        )
    return sorted(abnormal_rows, key=lambda row: row["device_id"])


def write_output(output_path: Path, abnormal_rows: list[dict[str, str]]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=["device_id", "building", "reason"])
        writer.writeheader()
        writer.writerows(abnormal_rows)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--evidence", type=Path, default=DEFAULT_EVIDENCE)
    parser.add_argument("--chunks", type=int, default=8)
    parser.add_argument("--ray-address", default=None, help="Optional Ray cluster address.")
    args = parser.parse_args()

    rows = read_rows(args.input)
    chunks = chunk_rows(rows, args.chunks)

    start = time.perf_counter()
    ray.init(address=args.ray_address, ignore_reinit_error=True)
    try:
        futures = [process_chunk.remote(chunk) for chunk in chunks]
        partials = ray.get(futures)
    finally:
        ray.shutdown()
    elapsed = time.perf_counter() - start

    merged = merge_partials(partials)
    abnormal_rows = build_abnormal_rows(merged)
    write_output(args.output, abnormal_rows)

    args.evidence.parent.mkdir(parents=True, exist_ok=True)
    evidence = [
        "Ray abnormal-device detection evidence",
        f"input={args.input}",
        f"output={args.output}",
        f"python={sys.version.split()[0]}",
        f"ray={ray.__version__}",
        f"rows={len(rows)}",
        f"chunks={len(chunks)}",
        f"abnormal_devices={len(abnormal_rows)}",
        f"runtime_seconds={elapsed:.4f}",
        "mode=Ray local mode" if args.ray_address is None else f"mode=Ray cluster address {args.ray_address}",
    ]
    args.evidence.write_text("\n".join(evidence) + "\n", encoding="utf-8")

    print(f"wrote {args.output}")
    print(f"abnormal devices: {len(abnormal_rows)}")
    print(f"runtime evidence: {args.evidence}")


if __name__ == "__main__":
    main()
