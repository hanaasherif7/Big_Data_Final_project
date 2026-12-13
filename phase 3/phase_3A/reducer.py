#!/usr/bin/env python3
"""Sum counts per composite key and print a human-readable TSV result."""

import io
import sys


def stream(buffer, encoding, errors="strict"):
    return io.TextIOWrapper(buffer, encoding=encoding, errors=errors, newline="")


def main():
    source = stream(sys.stdin.buffer, "utf-8", "replace")
    output = stream(sys.stdout.buffer, "utf-8", "replace")
    current_key = None
    current_total = 0

    def emit(key, total):
        if key is None:
            return
        borough, separator, complaint_type = key.partition("\x1f")
        if not separator:
            return
        output.write(f"{borough}\t{complaint_type}\t{total}\n")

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
            emit(current_key, current_total)
            current_key = key
            current_total = count

    emit(current_key, current_total)


if __name__ == "__main__":
    main()
