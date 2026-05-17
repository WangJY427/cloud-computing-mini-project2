#!/usr/bin/env python3
"""Run the MapReduce streaming scripts locally for testing and evidence.

The local runner executes mapper scripts, sorts their key-value output, then
feeds the sorted lines into the reducer scripts. This mirrors the key behaviour
needed for Hadoop Streaming while keeping local testing simple.
"""

import argparse
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = ROOT / "Comp3006J MiniProject 2 Dataset.csv"
DEFAULT_OUTPUT_DIR = ROOT / "outputs"
DEFAULT_EVIDENCE_DIR = ROOT / "evidence"

JOBS = {
    "sensor_type_counts": {
        "mapper": ROOT / "mapreduce" / "sensor_type_mapper.py",
        "reducer": ROOT / "mapreduce" / "sensor_type_reducer.py",
        "output": "sensor_type_counts.txt",
    },
    "building_warning_error_counts": {
        "mapper": ROOT / "mapreduce" / "building_status_mapper.py",
        "reducer": ROOT / "mapreduce" / "building_status_reducer.py",
        "output": "building_warning_error_counts.txt",
    },
    "top10_devices": {
        "mapper": ROOT / "mapreduce" / "device_activity_mapper.py",
        "reducer": ROOT / "mapreduce" / "device_activity_reducer.py",
        "output": "top10_devices.txt",
    },
}


def run_job(name: str, input_path: Path, output_dir: Path) -> tuple[Path, float, int]:
    job = JOBS[name]
    mapper_path = job["mapper"]
    reducer_path = job["reducer"]
    output_path = output_dir / job["output"]

    start = time.perf_counter()
    with input_path.open("rb") as input_file:
        mapper = subprocess.run(
            [sys.executable, str(mapper_path)],
            stdin=input_file,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True,
        )

    mapped_lines = mapper.stdout.decode("utf-8").splitlines()
    mapped_lines.sort()
    sorted_mapper_output = ("\n".join(mapped_lines) + "\n").encode("utf-8")

    reducer = subprocess.run(
        [sys.executable, str(reducer_path)],
        input=sorted_mapper_output,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    )
    elapsed = time.perf_counter() - start

    output_path.write_bytes(reducer.stdout)
    return output_path, elapsed, len(mapped_lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--evidence-dir", type=Path, default=DEFAULT_EVIDENCE_DIR)
    parser.add_argument(
        "--job",
        choices=sorted(JOBS) + ["all"],
        default="all",
        help="MapReduce job to run locally.",
    )
    args = parser.parse_args()

    args.output_dir.mkdir(parents=True, exist_ok=True)
    args.evidence_dir.mkdir(parents=True, exist_ok=True)

    selected_jobs = sorted(JOBS) if args.job == "all" else [args.job]
    evidence_lines = [
        "Local MapReduce evidence",
        f"input={args.input}",
        f"python={sys.version.split()[0]}",
        f"platform={sys.platform}",
        "",
    ]

    for name in selected_jobs:
        output_path, elapsed, mapped_count = run_job(name, args.input, args.output_dir)
        evidence_lines.append(
            f"{name}: output={output_path.name}, mapped_records={mapped_count}, runtime_seconds={elapsed:.4f}"
        )
        print(f"{name}: wrote {output_path} in {elapsed:.4f}s")

    evidence_path = args.evidence_dir / "mapreduce_runtime.txt"
    evidence_path.write_text("\n".join(evidence_lines) + "\n", encoding="utf-8")
    print(f"runtime evidence: {evidence_path}")


if __name__ == "__main__":
    main()
