#!/usr/bin/env python3
"""Mapper Hadoop Streaming: menghitung jumlah event per event_type.

Kolom CSV: event_time, event_type, product_id, category_id, category_code,
brand, price, user_id, user_session
Keluaran: <event_type>\t1
"""
import csv
import sys

for row in csv.reader(sys.stdin):
    # lewati baris rusak dan baris header
    if len(row) < 9 or row[1] == "event_type":
        continue
    print(f"{row[1]}\t1")
