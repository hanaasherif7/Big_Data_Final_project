#!/usr/bin/env python3
"""Emit (Borough, Complaint Type) keys with a count of one."""

import csv
import io
import sys


def utf8_stdin():
    return io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8-sig", errors="replace", newline="")


def utf8_stdout():
    return io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace", newline="")


def main():
    source = utf8_stdin()
    output = utf8_stdout()
    for line in source:
        try:
            row = next(csv.reader([line]))
        except (csv.Error, StopIteration):
            continue

        # The cleaned CSV has 16 columns; these are the verified column indexes.
        if not row or row[0].strip().lstrip("\ufeff") == "Unique Key":
            continue
        if len(row) <= 7:
            continue

        complaint_type = row[3].strip()
        borough = row[7].strip()
        if not complaint_type or not borough:
            continue

        # Keep the composite key inside the Hadoop key field (before the tab).
        key = f"{borough}\x1f{complaint_type}"
        output.write(f"{key}\t1\n")


if __name__ == "__main__":
    main()
