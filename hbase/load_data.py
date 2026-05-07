#!/usr/bin/env python3
"""
Load Chicago Energy Benchmarking CSV into HBase.
Requires: pip install happybase  |  hbase thrift start &
Usage   : python3 load_data.py
"""
import csv
import sys
import time
import os

try:
    import happybase
except ImportError:
    sys.exit("happybase not installed — run: pip install happybase")

CSV_PATH   = "/root/Chicago_Energy_Benchmarking.csv"
TABLE_NAME = "energy_benchmarking"
BATCH_SIZE = 500
VALID      = {"Submitted", "Submitted Data"}


def enc(v):
    return v.encode() if v else b""

def strip_commas(v):
    return v.replace(",", "").strip() if v else ""


print("Connecting to HBase (Thrift)...")
try:
    conn = happybase.Connection("localhost")
    conn.open()
except Exception as e:
    sys.exit(f"Cannot connect to HBase: {e}\nMake sure 'hbase thrift start &' is running.")

tables = [t.decode() for t in conn.tables()]
if TABLE_NAME not in tables:
    conn.create_table(TABLE_NAME, {"info": {}, "energy": {}, "emissions": {}, "location": {}})
    print(f"  Table '{TABLE_NAME}' created.")

if not os.path.exists(CSV_PATH):
    sys.exit(f"CSV not found: {CSV_PATH}")

table   = conn.table(TABLE_NAME)
total   = skipped = 0
start   = time.time()

with open(CSV_PATH, encoding="utf-8", newline="") as f:
    reader = csv.DictReader(f)
    with table.batch(batch_size=BATCH_SIZE) as batch:
        for row in reader:
            if row.get("Reporting Status", "").strip() not in VALID:
                skipped += 1
                continue

            year = row.get("Data Year", "").strip()
            bid  = row.get("ID", "").strip()
            if not year or not bid:
                continue

            data = {
                b"info:name":       enc(row.get("Property Name", "")),
                b"info:address":    enc(row.get("Address", "")),
                b"info:zip_code":   enc(row.get("ZIP Code", "")),
                b"info:community":  enc(row.get("Community Area", "").upper()),
                b"info:type":       enc(row.get("Primary Property Type", "")),
                b"info:floor_area": enc(strip_commas(row.get("Gross Floor Area - Buildings (sq ft)", ""))),
                b"info:year_built": enc(row.get("Year Built", "")),

                b"energy:star_score":    enc(row.get("ENERGY STAR Score", "")),
                b"energy:elec_kbtu":     enc(strip_commas(row.get("Electricity Use (kBtu)", ""))),
                b"energy:gas_kbtu":      enc(strip_commas(row.get("Natural Gas Use (kBtu)", ""))),
                b"energy:site_eui":      enc(strip_commas(row.get("Site EUI (kBtu/sq ft)", ""))),
                b"energy:source_eui":    enc(strip_commas(row.get("Source EUI (kBtu/sq ft)", ""))),
                b"energy:site_eui_norm": enc(strip_commas(
                    row.get("Weather Normalized Site EUI (kBtu/sq ft)", ""))),

                b"emissions:ghg_total":     enc(strip_commas(
                    row.get("Total GHG Emissions (Metric Tons CO2e)", ""))),
                b"emissions:ghg_intensity": enc(strip_commas(
                    row.get("GHG Intensity (kg CO2e/sq ft)", ""))),

                b"location:lat": enc(row.get("Latitude", "")),
                b"location:lon": enc(row.get("Longitude", "")),
            }

            batch.put(f"{year}_{bid}".encode(), {k: v for k, v in data.items() if v})
            total += 1

            if total % 1000 == 0:
                print(f"  {total:,} rows  ({total / (time.time() - start):.0f} rows/sec)")

elapsed = time.time() - start
print(f"\nDone — {total:,} inserted, {skipped:,} skipped in {elapsed:.1f}s")
conn.close()
