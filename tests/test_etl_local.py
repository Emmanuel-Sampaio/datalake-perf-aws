"""
Teste local do job ETL com dados sintéticos no formato da TLC.

Gera 2 meses de dados com variações de esquema reais (tipos e maiúsculas
diferentes entre meses), roda o job em todas as combinações de formato,
compressão, partição e tamanho de arquivo usadas no experimento e confere
se a saída pode ser relida com o mesmo número de linhas.

    python tests/test_etl_local.py
"""
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from experiment.config import OUT_COLUMNS  # noqa: E402

JOB = os.path.join(ROOT, "glue", "etl_job.py")


def make_month(path, year, month, n, variant):
    rnd = random.Random(year * 100 + month)
    start = datetime(year, month, 1)
    rows = []
    for _ in range(n):
        pu = start + timedelta(minutes=rnd.randint(0, 27 * 24 * 60))
        dur = rnd.choice([0.5, 3, 12, 25, 45, 400])  # inclui viagens inválidas
        rows.append({
            "VendorID": rnd.choice([1, 2]),
            "tpep_pickup_datetime": pu,
            "tpep_dropoff_datetime": pu + timedelta(minutes=dur),
            "passenger_count": float(rnd.choice([1, 2, 3])),
            "trip_distance": rnd.choice([0.0, 1.2, 3.4, 9.9]),
            "RatecodeID": 1.0,
            "store_and_fwd_flag": rnd.choice(["N", "Y"]),
            "PULocationID": rnd.randint(1, 265),
            "DOLocationID": rnd.randint(1, 265),
            "payment_type": rnd.choice([1, 2]),
            "fare_amount": rnd.choice([-5.0, 10.0, 22.5]),
            "extra": 1.0, "mta_tax": 0.5, "tip_amount": 2.0, "tolls_amount": 0.0,
            "improvement_surcharge": 1.0, "total_amount": 30.0, "congestion_surcharge": 2.5,
            ("Airport_fee" if variant else "airport_fee"): 0.0,
        })
    df = pd.DataFrame(rows)
    if variant:  # mês com tipos diferentes, como acontece nos arquivos reais
        df["VendorID"] = df["VendorID"].astype("int32")
        df["payment_type"] = df["payment_type"].astype("float64")
    df.to_parquet(path, index=False)


def make_zones(path):
    rows = [{"LocationID": i, "Borough": random.choice(["Manhattan", "Queens", "Brooklyn"]),
             "Zone": f"Zone {i}", "service_zone": "Yellow Zone"} for i in range(1, 266)]
    pd.DataFrame(rows).to_csv(path, index=False, quoting=1)


CASES = [
    ("csv", "none", "none", "auto"), ("csv", "gzip", "month", "medium"),
    ("json", "none", "none", "auto"), ("json", "gzip", "day", "small"),
    ("parquet", "none", "none", "auto"), ("parquet", "snappy", "zone", "large"),
    ("parquet", "gzip", "none", "small"), ("parquet", "zstd", "month", "large"),
    ("orc", "none", "none", "auto"), ("orc", "snappy", "day", "medium"),
    ("orc", "zlib", "none", "large"), ("orc", "zstd", "zone", "small"),
]


def main():
    tmp = tempfile.mkdtemp(prefix="etltest_")
    raw = os.path.join(tmp, "raw")
    os.makedirs(raw)
    make_month(os.path.join(raw, "yellow_tripdata_2023-01.parquet"), 2023, 1, 120_000, False)
    make_month(os.path.join(raw, "yellow_tripdata_2023-02.parquet"), 2023, 2, 120_000, True)
    zones = os.path.join(tmp, "zones.csv")
    make_zones(zones)

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    expected = None
    for fmt, codec, part, size in CASES:
        out = os.path.join(tmp, f"out_{fmt}_{codec}_{part}_{size}")
        met = out + ".json"
        cmd = [sys.executable, JOB, "--run_id", "t", "--raw_path", raw, "--zones_path", zones,
               "--months", "2023-01,2023-02", "--out_path", out, "--fmt", fmt, "--codec", codec,
               "--partition", part, "--size", size, "--metrics_path", met]
        r = subprocess.run(cmd, capture_output=True, text=True)
        if r.returncode != 0:
            print(r.stderr[-3000:])
            raise SystemExit(f"FALHOU: {fmt} {codec} {part} {size}")
        m = json.load(open(met))
        reader = spark.read
        if fmt == "csv":
            reader = reader.option("header", "true")
        back = reader.format(fmt).load(out)
        n = back.count()
        cols = set(c.lower() for c in back.columns)
        missing = [c for c in OUT_COLUMNS if c.lower() not in cols]
        assert not missing, f"colunas ausentes: {missing}"
        expected = expected or n
        assert n == expected and n > 0, f"linhas {n} != {expected}"
        print(f"OK {fmt:7s} {codec:6s} {part:5s} {size:6s} linhas={n} arquivos={m['out_files']:4d} "
              f"bytes={m['out_bytes']:>10,} proc={m['processing_s']}s")
    spark.stop()
    shutil.rmtree(tmp)
    print("Todos os casos passaram.")


if __name__ == "__main__":
    main()
