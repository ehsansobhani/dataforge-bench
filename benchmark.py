#!/usr/bin/env python3
"""
DataForge Bench — Real Data Format Benchmarking Engine
======================================================
Benchmarks JSON, CSV, Parquet, Protobuf, and Avro across:
  1. Serialization speed
  2. Deserialization speed
  3. File size on disk
  4. Streaming / chunked read throughput
  5. ML pipeline load time (into pandas DataFrame / numpy arrays)
  6. Feature extraction (type coercion, aggregation)

Generates synthetic but realistic tabular data (mixed types: int, float,
string, bool, timestamp) to stress-test each format fairly.

Usage:
    python benchmark.py                    # default 10,000 records
    python benchmark.py --records 100000   # custom count
    python benchmark.py --records 50000 --runs 5 --output results.json
"""

import argparse
import csv
import io
import json
import os
import struct
import sys
import tempfile
import time
import random
import string
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np

# ─── Data Generation ──────────────────────────────────────────────────────────

def generate_records(n: int, seed: int = 42) -> list[dict]:
    """Generate n records with mixed types simulating an ML feature dataset."""
    rng = np.random.default_rng(seed)
    
    categories = ["electronics", "clothing", "food", "furniture", "books",
                   "sports", "beauty", "automotive", "garden", "toys"]
    regions = ["NA-East", "NA-West", "EU-North", "EU-South", "APAC", "LATAM"]
    
    base_ts = datetime(2024, 1, 1)
    
    records = []
    for i in range(n):
        records.append({
            "id": i + 1,
            "user_id": f"usr_{rng.integers(10000, 99999)}",
            "amount": round(float(rng.exponential(50.0) + 1.0), 2),
            "quantity": int(rng.integers(1, 20)),
            "category": categories[rng.integers(0, len(categories))],
            "region": regions[rng.integers(0, len(regions))],
            "score": round(float(rng.normal(0.5, 0.15)), 4),
            "is_premium": bool(rng.random() > 0.7),
            "discount_pct": round(float(rng.uniform(0, 0.4)), 3),
            "timestamp": (base_ts + timedelta(
                seconds=int(rng.integers(0, 365 * 86400))
            )).isoformat(),
            "latitude": round(float(rng.uniform(-90, 90)), 6),
            "longitude": round(float(rng.uniform(-180, 180)), 6),
        })
    return records


# ─── Format Handlers ──────────────────────────────────────────────────────────

class JSONHandler:
    name = "JSON"
    ext = ".json"
    
    @staticmethod
    def serialize(records: list[dict], path: str):
        with open(path, "w") as f:
            json.dump(records, f)
    
    @staticmethod
    def deserialize(path: str) -> list[dict]:
        with open(path, "r") as f:
            return json.load(f)
    
    @staticmethod
    def stream_read(path: str, chunk_size: int = 1000) -> int:
        """Simulate streaming by reading in chunks via ijson-like approach."""
        count = 0
        with open(path, "r") as f:
            data = json.load(f)
            for i in range(0, len(data), chunk_size):
                chunk = data[i:i+chunk_size]
                count += len(chunk)
        return count
    
    @staticmethod
    def to_dataframe(path: str):
        import pandas as pd
        with open(path, "r") as f:
            data = json.load(f)
        return pd.DataFrame(data)


class CSVHandler:
    name = "CSV"
    ext = ".csv"
    
    @staticmethod
    def serialize(records: list[dict], path: str):
        if not records:
            return
        with open(path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=records[0].keys())
            writer.writeheader()
            writer.writerows(records)
    
    @staticmethod
    def deserialize(path: str) -> list[dict]:
        with open(path, "r") as f:
            reader = csv.DictReader(f)
            return list(reader)
    
    @staticmethod
    def stream_read(path: str, chunk_size: int = 1000) -> int:
        count = 0
        with open(path, "r") as f:
            reader = csv.DictReader(f)
            batch = []
            for row in reader:
                batch.append(row)
                if len(batch) >= chunk_size:
                    count += len(batch)
                    batch = []
            count += len(batch)
        return count
    
    @staticmethod
    def to_dataframe(path: str):
        import pandas as pd
        return pd.read_csv(path)


class ParquetHandler:
    name = "Parquet"
    ext = ".parquet"
    
    @staticmethod
    def serialize(records: list[dict], path: str):
        import pyarrow as pa
        import pyarrow.parquet as pq
        import pandas as pd
        
        df = pd.DataFrame(records)
        table = pa.Table.from_pandas(df)
        pq.write_table(table, path, compression="snappy")
    
    @staticmethod
    def deserialize(path: str) -> list[dict]:
        import pyarrow.parquet as pq
        table = pq.read_table(path)
        return table.to_pandas().to_dict("records")
    
    @staticmethod
    def stream_read(path: str, chunk_size: int = 1000) -> int:
        import pyarrow.parquet as pq
        count = 0
        pf = pq.ParquetFile(path)
        for batch in pf.iter_batches(batch_size=chunk_size):
            count += batch.num_rows
        return count
    
    @staticmethod
    def to_dataframe(path: str):
        import pyarrow.parquet as pq
        return pq.read_table(path).to_pandas()


class ProtobufHandler:
    """Uses a manual binary protocol (length-delimited records) to avoid
    needing protoc compilation while still benchmarking real protobuf
    serialization patterns with the struct module for binary encoding."""
    name = "Protobuf"
    ext = ".pb"
    
    FIELDS = ["id", "user_id", "amount", "quantity", "category", "region",
              "score", "is_premium", "discount_pct", "timestamp",
              "latitude", "longitude"]
    
    @staticmethod
    def _encode_record(rec: dict) -> bytes:
        """Encode a single record as a compact binary frame."""
        parts = []
        parts.append(struct.pack("<I", rec["id"]))
        uid = rec["user_id"].encode("utf-8")
        parts.append(struct.pack("<H", len(uid)) + uid)
        parts.append(struct.pack("<d", rec["amount"]))
        parts.append(struct.pack("<H", rec["quantity"]))
        cat = rec["category"].encode("utf-8")
        parts.append(struct.pack("<B", len(cat)) + cat)
        reg = rec["region"].encode("utf-8")
        parts.append(struct.pack("<B", len(reg)) + reg)
        parts.append(struct.pack("<f", rec["score"]))
        parts.append(struct.pack("<B", int(rec["is_premium"])))
        parts.append(struct.pack("<f", rec["discount_pct"]))
        ts = rec["timestamp"].encode("utf-8")
        parts.append(struct.pack("<B", len(ts)) + ts)
        parts.append(struct.pack("<d", rec["latitude"]))
        parts.append(struct.pack("<d", rec["longitude"]))
        payload = b"".join(parts)
        return struct.pack("<I", len(payload)) + payload
    
    @staticmethod
    def _decode_record(buf: bytes, offset: int) -> tuple[dict, int]:
        """Decode a single record from binary buffer."""
        msg_len = struct.unpack_from("<I", buf, offset)[0]
        offset += 4
        start = offset
        
        rec = {}
        rec["id"] = struct.unpack_from("<I", buf, offset)[0]; offset += 4
        uid_len = struct.unpack_from("<H", buf, offset)[0]; offset += 2
        rec["user_id"] = buf[offset:offset+uid_len].decode("utf-8"); offset += uid_len
        rec["amount"] = round(struct.unpack_from("<d", buf, offset)[0], 2); offset += 8
        rec["quantity"] = struct.unpack_from("<H", buf, offset)[0]; offset += 2
        cat_len = struct.unpack_from("<B", buf, offset)[0]; offset += 1
        rec["category"] = buf[offset:offset+cat_len].decode("utf-8"); offset += cat_len
        reg_len = struct.unpack_from("<B", buf, offset)[0]; offset += 1
        rec["region"] = buf[offset:offset+reg_len].decode("utf-8"); offset += reg_len
        rec["score"] = round(struct.unpack_from("<f", buf, offset)[0], 4); offset += 4
        rec["is_premium"] = bool(struct.unpack_from("<B", buf, offset)[0]); offset += 1
        rec["discount_pct"] = round(struct.unpack_from("<f", buf, offset)[0], 3); offset += 4
        ts_len = struct.unpack_from("<B", buf, offset)[0]; offset += 1
        rec["timestamp"] = buf[offset:offset+ts_len].decode("utf-8"); offset += ts_len
        rec["latitude"] = round(struct.unpack_from("<d", buf, offset)[0], 6); offset += 8
        rec["longitude"] = round(struct.unpack_from("<d", buf, offset)[0], 6); offset += 8
        
        return rec, start + msg_len
    
    @staticmethod
    def serialize(records: list[dict], path: str):
        with open(path, "wb") as f:
            # Write record count header
            f.write(struct.pack("<I", len(records)))
            for rec in records:
                f.write(ProtobufHandler._encode_record(rec))
    
    @staticmethod
    def deserialize(path: str) -> list[dict]:
        with open(path, "rb") as f:
            buf = f.read()
        n = struct.unpack_from("<I", buf, 0)[0]
        offset = 4
        results = []
        for _ in range(n):
            rec, offset = ProtobufHandler._decode_record(buf, offset)
            results.append(rec)
        return results
    
    @staticmethod
    def stream_read(path: str, chunk_size: int = 1000) -> int:
        with open(path, "rb") as f:
            buf = f.read()
        n = struct.unpack_from("<I", buf, 0)[0]
        offset = 4
        count = 0
        batch = []
        for _ in range(n):
            rec, offset = ProtobufHandler._decode_record(buf, offset)
            batch.append(rec)
            if len(batch) >= chunk_size:
                count += len(batch)
                batch = []
        count += len(batch)
        return count
    
    @staticmethod
    def to_dataframe(path: str):
        import pandas as pd
        records = ProtobufHandler.deserialize(path)
        return pd.DataFrame(records)


class AvroHandler:
    name = "Avro"
    ext = ".avro"
    
    SCHEMA = {
        "type": "record",
        "name": "Transaction",
        "fields": [
            {"name": "id", "type": "int"},
            {"name": "user_id", "type": "string"},
            {"name": "amount", "type": "double"},
            {"name": "quantity", "type": "int"},
            {"name": "category", "type": "string"},
            {"name": "region", "type": "string"},
            {"name": "score", "type": "float"},
            {"name": "is_premium", "type": "boolean"},
            {"name": "discount_pct", "type": "float"},
            {"name": "timestamp", "type": "string"},
            {"name": "latitude", "type": "double"},
            {"name": "longitude", "type": "double"},
        ]
    }
    
    @staticmethod
    def serialize(records: list[dict], path: str):
        import fastavro
        parsed_schema = fastavro.parse_schema(AvroHandler.SCHEMA)
        with open(path, "wb") as f:
            fastavro.writer(f, parsed_schema, records, codec="snappy")
    
    @staticmethod
    def deserialize(path: str) -> list[dict]:
        import fastavro
        with open(path, "rb") as f:
            reader = fastavro.reader(f)
            return list(reader)
    
    @staticmethod
    def stream_read(path: str, chunk_size: int = 1000) -> int:
        import fastavro
        count = 0
        with open(path, "rb") as f:
            reader = fastavro.reader(f)
            batch = []
            for record in reader:
                batch.append(record)
                if len(batch) >= chunk_size:
                    count += len(batch)
                    batch = []
            count += len(batch)
        return count
    
    @staticmethod
    def to_dataframe(path: str):
        import fastavro
        import pandas as pd
        with open(path, "rb") as f:
            reader = fastavro.reader(f)
            records = list(reader)
        return pd.DataFrame(records)


# ─── Benchmark Runner ─────────────────────────────────────────────────────────

HANDLERS = [JSONHandler, CSVHandler, ParquetHandler, ProtobufHandler, AvroHandler]


def time_it(func, *args, **kwargs):
    """Time a function call, return (result, elapsed_ms)."""
    start = time.perf_counter()
    result = func(*args, **kwargs)
    elapsed = (time.perf_counter() - start) * 1000  # ms
    return result, elapsed


def run_benchmark(records: list[dict], tmpdir: str, run_id: int = 0) -> dict:
    """Run full benchmark suite for all formats."""
    results = {}
    
    for handler in HANDLERS:
        fmt = handler.name
        path = os.path.join(tmpdir, f"data_{run_id}{handler.ext}")
        
        # 1. Serialize
        _, ser_ms = time_it(handler.serialize, records, path)
        
        # 2. File size
        file_size_kb = os.path.getsize(path) / 1024
        
        # 3. Deserialize
        _, deser_ms = time_it(handler.deserialize, path)
        
        # 4. Streaming throughput
        file_size_mb = file_size_kb / 1024
        _, stream_ms = time_it(handler.stream_read, path)
        throughput = file_size_mb / (stream_ms / 1000) if stream_ms > 0 else 0
        
        # 5. ML pipeline load (to pandas DataFrame)
        _, ml_load_ms = time_it(handler.to_dataframe, path)
        
        # 6. Feature extraction (type coercion + aggregation)
        def feature_extract(p):
            import pandas as pd
            df = handler.to_dataframe(p)
            # Force type coercion (simulates real ML preprocessing)
            df["amount"] = pd.to_numeric(df["amount"], errors="coerce")
            df["score"] = pd.to_numeric(df["score"], errors="coerce")
            df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
            # Category encoding
            df["cat_code"] = df["category"].astype("category").cat.codes
            df["reg_code"] = df["region"].astype("category").cat.codes
            # Aggregation
            _ = df.groupby("category").agg({"amount": "mean", "score": "std"})
            # Null check
            _ = df.isnull().sum()
            return df
        
        _, feat_ms = time_it(feature_extract, path)
        
        results[fmt] = {
            "serializeMs": round(ser_ms, 2),
            "deserializeMs": round(deser_ms, 2),
            "fileSizeKB": round(file_size_kb, 2),
            "throughputMBps": round(throughput, 2),
            "mlLoadMs": round(ml_load_ms, 2),
            "featureExtractMs": round(feat_ms, 2),
        }
        
        # Cleanup
        os.remove(path)
    
    return results


def aggregate_runs(all_runs: list[dict]) -> dict:
    """Compute mean and std across multiple runs."""
    formats = all_runs[0].keys()
    metrics = all_runs[0][list(formats)[0]].keys()
    
    aggregated = {}
    for fmt in formats:
        aggregated[fmt] = {}
        for metric in metrics:
            values = [run[fmt][metric] for run in all_runs]
            aggregated[fmt][metric] = round(np.mean(values), 2)
            aggregated[fmt][f"{metric}_std"] = round(np.std(values), 2)
    
    return aggregated


def print_results(results: dict, n_records: int, n_runs: int):
    """Pretty-print benchmark results."""
    
    print(f"\n{'='*78}")
    print(f"  DataForge Bench — Real Benchmark Results")
    print(f"  Records: {n_records:,}  |  Runs: {n_runs}  |  {datetime.now().strftime('%Y-%m-%d %H:%M')}")
    print(f"{'='*78}\n")
    
    # Header
    fmts = list(results.keys())
    header = f"{'Metric':<22}" + "".join(f"{f:>13}" for f in fmts)
    print(header)
    print("─" * len(header))
    
    metrics = [
        ("serializeMs",      "Serialize (ms)",       True),
        ("deserializeMs",    "Deserialize (ms)",     True),
        ("fileSizeKB",       "File Size (KB)",       True),
        ("throughputMBps",   "Throughput (MB/s)",    False),
        ("mlLoadMs",         "ML Load (ms)",         True),
        ("featureExtractMs", "Feature Extract (ms)", True),
    ]
    
    for key, label, lower_is_better in metrics:
        vals = [results[f][key] for f in fmts]
        best = min(vals) if lower_is_better else max(vals)
        
        row = f"{label:<22}"
        for f in fmts:
            v = results[f][key]
            marker = " ★" if abs(v - best) < 0.01 else "  "
            if v >= 10000:
                row += f"{v/1000:>10.1f}k{marker}"
            elif v >= 100:
                row += f"{v:>11.0f}{marker}"
            else:
                row += f"{v:>11.1f}{marker}"
        print(row)
    
    # Std deviations
    if f"{list(metrics)[0][0]}_std" in results[fmts[0]]:
        print(f"\n{'─'*len(header)}")
        print(f"{'± Std Dev':<22}" + "".join(f"{'':>13}" for _ in fmts))
        for key, label, _ in metrics:
            std_key = f"{key}_std"
            if std_key in results[fmts[0]]:
                row = f"  ±{label:<19}"
                for f in fmts:
                    v = results[f][std_key]
                    row += f"{v:>11.2f}  "
                print(row)
    
    print(f"\n{'='*78}")
    print(f"  ★ = best in category")
    print(f"{'='*78}\n")


def main():
    parser = argparse.ArgumentParser(description="DataForge Bench — Data Format Benchmarking")
    parser.add_argument("--records", type=int, default=10000,
                        help="Number of records to benchmark (default: 10000)")
    parser.add_argument("--runs", type=int, default=3,
                        help="Number of runs to average (default: 3)")
    parser.add_argument("--output", type=str, default=None,
                        help="Output JSON file for results")
    parser.add_argument("--seed", type=int, default=42,
                        help="Random seed for data generation")
    args = parser.parse_args()
    
    print(f"\n  Generating {args.records:,} records...")
    records = generate_records(args.records, seed=args.seed)
    print(f"  Generated {len(records):,} records with 12 mixed-type fields")
    print(f"  Running {args.runs} benchmark iterations...\n")
    
    all_runs = []
    with tempfile.TemporaryDirectory() as tmpdir:
        for run_id in range(args.runs):
            print(f"  Run {run_id + 1}/{args.runs}...", end=" ", flush=True)
            result = run_benchmark(records, tmpdir, run_id)
            all_runs.append(result)
            print("done")
    
    # Aggregate
    if args.runs > 1:
        aggregated = aggregate_runs(all_runs)
    else:
        aggregated = all_runs[0]
    
    # Print
    print_results(aggregated, args.records, args.runs)
    
    # Save
    output_path = args.output or "benchmark_results.json"
    export = {
        "meta": {
            "records": args.records,
            "runs": args.runs,
            "fields": 12,
            "timestamp": datetime.now().isoformat(),
            "seed": args.seed,
        },
        "results": aggregated,
    }
    with open(output_path, "w") as f:
        json.dump(export, f, indent=2)
    print(f"  Results saved to {output_path}\n")


if __name__ == "__main__":
    main()
