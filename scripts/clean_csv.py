#!/usr/bin/env python3
"""
Strip comma-formatted numbers and filter non-submitted rows from the raw CSV.
Produces data/Chicago_Energy_Benchmarking_clean.csv
Usage: python3 scripts/clean_csv.py
"""
import csv
import os

INPUT  = "data/Chicago_Energy_Benchmarking_20260507.csv"
OUTPUT = "data/Chicago_Energy_Benchmarking_clean.csv"

VALID = {"Submitted", "Submitted Data"}

# These columns contain numbers like "65,250" which break numeric parsing
NUMERIC_COLS = [
    "Gross Floor Area - Buildings (sq ft)",
    "ENERGY STAR Score",
    "Electricity Use (kBtu)", "Natural Gas Use (kBtu)", "District Steam Use (kBtu)",
    "Site EUI (kBtu/sq ft)", "Source EUI (kBtu/sq ft)",
    "Weather Normalized Site EUI (kBtu/sq ft)",
    "Total GHG Emissions (Metric Tons CO2e)", "GHG Intensity (kg CO2e/sq ft)",
]

total = kept = skipped = 0

with open(INPUT, encoding="utf-8", newline="") as fin, \
     open(OUTPUT, "w", encoding="utf-8", newline="") as fout:

    reader = csv.DictReader(fin)
    writer = csv.DictWriter(fout, fieldnames=reader.fieldnames)
    writer.writeheader()

    for row in reader:
        total += 1
        if row.get("Reporting Status", "").strip() not in VALID:
            skipped += 1
            continue
        for col in NUMERIC_COLS:
            if col in row:
                row[col] = row[col].replace(",", "").strip()
        row["Community Area"] = row.get("Community Area", "").upper().strip()
        writer.writerow(row)
        kept += 1

size_kb = os.path.getsize(OUTPUT) // 1024
print(f"Done — {kept:,} rows written, {skipped:,} skipped  ({size_kb} KB)")
print(f"Output: {OUTPUT}")
