#!/usr/bin/env python3
"""Hadoop-streaming reducer (also usable as combiner): sums crash / injury / KSI counts per cell.

Input lines are sorted by key, as Hadoop guarantees after the shuffle.  Output:
"cell_id <TAB> crashes <TAB> injury_crashes <TAB> ksi_crashes".
"""
import sys


def main():
    key, acc = None, [0, 0, 0]
    for line in sys.stdin:
        parts = line.rstrip("\n").split("\t")
        if len(parts) != 4:
            continue
        k, vals = parts[0], list(map(int, parts[1:]))
        if k != key:
            if key is not None:
                sys.stdout.write(f"{key}\t{acc[0]}\t{acc[1]}\t{acc[2]}\n")
            key, acc = k, [0, 0, 0]
        acc = [a + v for a, v in zip(acc, vals)]
    if key is not None:
        sys.stdout.write(f"{key}\t{acc[0]}\t{acc[1]}\t{acc[2]}\n")


if __name__ == "__main__":
    main()
