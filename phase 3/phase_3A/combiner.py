#!/usr/bin/env python3
"""Locally sum counts while preserving the internal composite key format."""

import io
import sys


def stream(buffer, encoding, errors="strict"):
    return io.TextIOWrapper(buffer, encoding=encoding, errors=errors, newline="")


def main():
    source = stream(sys.stdin.buffer, "utf-8", "replace")
    output = stream(sys.stdout.buffer, "utf-8", "replace")
    current_key = None
    current_total = 0

    for line in source:
        line = line.rstrip("\r\n")
        if "\t" not in line:
            continue
        key, raw_count = line.split("\t", 1)
        try:
            count = int(raw_count)
        except ValueError:
            continue

        if key == current_key:
            current_total += count
        else:
            if current_key is not None:
                output.write(f"{current_key}\t{current_total}\n")
            current_key = key
            current_total = count

    if current_key is not None:
        output.write(f"{current_key}\t{current_total}\n")


if __name__ == "__main__":
    main()
