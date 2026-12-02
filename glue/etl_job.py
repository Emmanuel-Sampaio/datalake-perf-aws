"""
Job ETL parametrizado (AWS Glue / PySpark).

Lê os arquivos mensais do NYC Yellow Taxi (Parquet), limpa, enriquece com a
tabela de zonas e grava o resultado no data lake com o layout pedido:
formato, compressão, particionamento e tamanho de arquivo.

Ao final grava um JSON de métricas (tempos internos, bytes de entrada,
arquivos e bytes de saída) em --metrics_path.

Roda no Glue (usa getResolvedOptions) ou localmente para teste:
    python glue/etl_job.py --run_id t --raw_path ./raw --zones_path ./zones.csv \
        --months 2023-01 --out_path ./out --fmt parquet --codec snappy \
        --partition none --size auto --metrics_path ./m.json
"""
import json
import os
import sys
import time
from datetime import date
from functools import reduce

T0 = time.time()

from pyspark.sql import SparkSession, functions as F  # noqa: E402

ARGS = ["run_id", "raw_path", "zones_path", "months", "out_path", "fmt", "codec",
        "partition", "size", "metrics_path"]

# Esquema canônico dos dados brutos (os arquivos da TLC variam de tipo e de
# maiúsculas/minúsculas entre meses; cada arquivo é lido e convertido para cá).
RAW_SCHEMA = [
    ("VendorID", "int"), ("tpep_pickup_datetime", "timestamp"),
    ("tpep_dropoff_datetime", "timestamp"), ("passenger_count", "int"),
    ("trip_distance", "double"), ("RatecodeID", "int"), ("store_and_fwd_flag", "string"),
    ("PULocationID", "int"), ("DOLocationID", "int"), ("payment_type", "int"),
    ("fare_amount", "double"), ("extra", "double"), ("mta_tax", "double"),
    ("tip_amount", "double"), ("tolls_amount", "double"),
    ("improvement_surcharge", "double"), ("total_amount", "double"),
    ("congestion_surcharge", "double"), ("airport_fee", "double"),
]

# Colunas de saída, na ordem gravada. Deve ser idêntica a OUT_COLUMNS em
# experiment/config.py (usada para gerar o DDL do Athena).
OUT_COLUMNS = [c for c, _ in RAW_SCHEMA] + [
    "trip_duration_min", "avg_speed_mph", "pickup_date", "pickup_month", "pickup_hour",
    "pu_borough", "pu_zone", "do_borough", "do_zone",
]

# Nomes de coluna em minúsculas na saída: o MSCK REPAIR do Athena ignora
# pastas de partição com maiúsculas (ex.: PULocationID=10).
PARTITION_COL = {"none": None, "month": "pickup_month", "day": "pickup_date", "zone": "pulocationid"}
# Limite de linhas por arquivo (0 = sem limite) para cada nível de tamanho de arquivo.
ROWS_PER_FILE = {"auto": 0, "small": 50_000, "medium": 500_000, "large": 0}
CODEC = {
    "csv": {"none": "none", "gzip": "gzip"},
    "json": {"none": "none", "gzip": "gzip"},
    "parquet": {"none": "none", "snappy": "snappy", "gzip": "gzip", "zstd": "zstd"},
    "orc": {"none": "none", "snappy": "snappy", "zlib": "zlib", "zstd": "zstd"},
}


def get_args():
    try:
        from awsglue.utils import getResolvedOptions
        return getResolvedOptions(sys.argv, ARGS)
    except ImportError:
        import argparse
        p = argparse.ArgumentParser()
        for a in ARGS:
            p.add_argument("--" + a, required=True)
        return vars(p.parse_args())


def month_range(months):
    first = min(months)
    last = max(months)
    y, m = map(int, last.split("-"))
    nxt = date(y + (m == 12), 1 if m == 12 else m + 1, 1)
    return f"{first}-01", nxt.isoformat()


def split_s3(path):
    rest = path[len("s3://"):]
    bucket, _, key = rest.partition("/")
    return bucket, key


def input_bytes(paths):
    total = 0
    if paths[0].startswith("s3://"):
        import boto3
        s3 = boto3.client("s3")
        for p in paths:
            b, k = split_s3(p)
            total += s3.head_object(Bucket=b, Key=k)["ContentLength"]
    else:
        total = sum(os.path.getsize(p) for p in paths)
    return total


def output_stats(out_path):
    """Conta arquivos de dados e bytes gravados (ignora marcadores do Spark)."""
    files, size, dirs = 0, 0, set()

    def keep(name):
        base = name.rsplit("/", 1)[-1]
        return not (base.startswith("_") or base.startswith(".") or base.endswith("$folder$"))

    if out_path.startswith("s3://"):
        import boto3
        s3 = boto3.client("s3")
        b, prefix = split_s3(out_path.rstrip("/") + "/")
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=b, Prefix=prefix):
            for o in page.get("Contents", []):
                if keep(o["Key"]):
                    files += 1
                    size += o["Size"]
                    dirs.add(o["Key"].rsplit("/", 1)[0])
    else:
        for root, _, names in os.walk(out_path):
            for n in names:
                if keep(n):
                    files += 1
                    size += os.path.getsize(os.path.join(root, n))
                    dirs.add(root)
    return files, size, len(dirs)


def put_json(path, obj):
    body = json.dumps(obj, indent=2)
    if path.startswith("s3://"):
        import boto3
        b, k = split_s3(path)
        boto3.client("s3").put_object(Bucket=b, Key=k, Body=body.encode(), ContentType="application/json")
    else:
        with open(path, "w") as f:
            f.write(body)


def read_raw(spark, paths):
    frames = []
    for p in paths:
        df = spark.read.parquet(p)
        lower = {c.lower(): c for c in df.columns}
        cols = []
        for name, typ in RAW_SCHEMA:
            src = lower.get(name.lower())
            col = F.col(f"`{src}`") if src else F.lit(None)
            cols.append(col.cast(typ).alias(name))
        frames.append(df.select(*cols))
    return reduce(lambda a, b: a.unionByName(b), frames)


def transform(raw, zones, start, end):
    pu = F.col("tpep_pickup_datetime")
    do = F.col("tpep_dropoff_datetime")
    dur = (F.unix_timestamp(do) - F.unix_timestamp(pu)) / 60.0
    df = (raw
          .filter((pu >= F.lit(start).cast("timestamp")) & (pu < F.lit(end).cast("timestamp")))
          .filter((F.col("trip_distance") > 0) & (F.col("trip_distance") < 200))
          .filter((F.col("fare_amount") >= 0) & (F.col("total_amount") >= 0))
          .withColumn("trip_duration_min", dur)
          .filter((F.col("trip_duration_min") >= 1) & (F.col("trip_duration_min") <= 300))
          .withColumn("avg_speed_mph", F.col("trip_distance") / (F.col("trip_duration_min") / 60.0))
          .withColumn("pickup_date", F.date_format(pu, "yyyy-MM-dd"))
          .withColumn("pickup_month", F.date_format(pu, "yyyy-MM"))
          .withColumn("pickup_hour", F.hour(pu)))
    z = F.broadcast(zones)
    df = (df
          .join(z.select(F.col("LocationID").alias("PULocationID"),
                         F.col("Borough").alias("pu_borough"), F.col("Zone").alias("pu_zone")),
                "PULocationID", "left")
          .join(z.select(F.col("LocationID").alias("DOLocationID"),
                         F.col("Borough").alias("do_borough"), F.col("Zone").alias("do_zone")),
                "DOLocationID", "left"))
    return df.select(*[F.col(c).alias(c.lower()) for c in OUT_COLUMNS])


def write(df, out_path, fmt, codec, partition, size):
    pcol = PARTITION_COL[partition]
    if size != "auto":
        df = df.repartition(F.col(pcol)) if pcol else df.repartition(4)
    w = df.write.mode("overwrite").format(fmt).option("compression", CODEC[fmt][codec])
    if ROWS_PER_FILE[size]:
        w = w.option("maxRecordsPerFile", ROWS_PER_FILE[size])
    if fmt in ("csv", "json"):
        w = w.option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    if fmt == "csv":
        w = w.option("header", "true").option("emptyValue", "")
    if pcol:
        w = w.partitionBy(pcol)
    w.save(out_path)


def main():
    a = get_args()
    fmt, codec, partition, size = a["fmt"], a["codec"], a["partition"], a["size"]
    if codec not in CODEC[fmt]:
        raise ValueError(f"codec {codec} inválido para {fmt}")
    months = a["months"].split(",")
    paths = [f"{a['raw_path'].rstrip('/')}/yellow_tripdata_{m}.parquet" for m in months]

    spark = (SparkSession.builder.appName(f"datalake-perf-{a['run_id']}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    t_spark = time.time()

    zones = (spark.read.option("header", "true")
             .schema("LocationID int, Borough string, Zone string, service_zone string")
             .csv(a["zones_path"]))
    # vírgulas em nomes de zona quebrariam o CSV lido pelo Athena (LazySimpleSerDe)
    for c in ("Borough", "Zone"):
        zones = zones.withColumn(c, F.regexp_replace(F.col(c), ",", ";"))
    start, end = month_range(months)
    df = transform(read_raw(spark, paths), zones, start, end)
    write(df, a["out_path"], fmt, codec, partition, size)
    t_end = time.time()

    files, out_bytes, dirs = output_stats(a["out_path"])
    in_bytes = input_bytes(paths)
    metrics = {
        "run_id": a["run_id"], "fmt": fmt, "codec": codec, "partition": partition, "size": size,
        "months": months, "spark_init_s": round(t_spark - T0, 3),
        "processing_s": round(t_end - t_spark, 3), "script_total_s": round(t_end - T0, 3),
        "input_bytes": in_bytes, "out_files": files, "out_bytes": out_bytes, "out_dirs": dirs,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "spark_version": spark.version,
    }
    put_json(a["metrics_path"], metrics)
    print(json.dumps(metrics))
    spark.stop()


if __name__ == "__main__":
    main()
