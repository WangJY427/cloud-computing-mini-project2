#!/usr/bin/env python3
"""Reducer for top 10 most active devices.

This reducer is intended to run with one reducer task so it can produce a
global top-10 list.
"""

import sys
from collections import defaultdict

TOP_N = 10


def main() -> None:
    counts = defaultdict(int)

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            key, value = line.split("\t", 1)
            counts[key] += int(value)
        except ValueError:
            continue

    top_devices = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:TOP_N]
    for device_id, count in top_devices:
        print(f"{device_id}\t{count}")


if __name__ == "__main__":
    main()
