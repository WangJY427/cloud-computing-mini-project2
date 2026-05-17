#!/usr/bin/env python3
"""Mapper for warning/error count by building."""

import csv
import sys

BUILDING_INDEX = 2
STATUS_INDEX = 8
ABNORMAL_STATUSES = {"WARNING", "ERROR"}


def main() -> None:
    reader = csv.reader(sys.stdin)
    for row in reader:
        if not row or row[0] == "timestamp":
            continue
        if len(row) <= STATUS_INDEX:
            continue

        building = row[BUILDING_INDEX].strip()
        status = row[STATUS_INDEX].strip().upper()
        if building and status in ABNORMAL_STATUSES:
            print(f"{building}\t1")


if __name__ == "__main__":
    main()
