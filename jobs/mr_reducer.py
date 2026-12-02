#!/usr/bin/env python3
"""Reducer (sekaligus combiner) Hadoop Streaming: menjumlahkan hitungan per kunci."""
import sys

current, total = None, 0
for line in sys.stdin:
    key, _, val = line.rstrip("\r\n").partition("\t")
    if not key:
        continue
    try:
        count = int(val)
    except ValueError:
        continue
    if key == current:
        total += count
    else:
        if current is not None:
            print(f"{current}\t{total}")
        current, total = key, count

if current is not None:
    print(f"{current}\t{total}")
