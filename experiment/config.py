"""Experiment configuration: prices, data volumes, plans and output schema."""
import random

# ---------------------------------------------------------------- prices (us-east-1)
# Source: https://aws.amazon.com/glue/pricing/ and https://aws.amazon.com/athena/pricing/
GLUE_USD_PER_DPU_HOUR = 0.44      # standard Spark job
GLUE_MIN_BILLED_S = 60            # Glue 2.0+: per-second billing, 1-minute minimum
DPU_PER_WORKER = {"G.1X": 1}      # 1 G.1X worker = 1 DPU (4 vCPU, 16 GB)
ATHENA_USD_PER_TB = 5.0           # SQL over S3
ATHENA_MIN_BYTES = 10 * 1024**2   # minimum billed per query

WORKER_TYPE = "G.1X"
DEFAULT_BUDGET_USD = 45.0         # the runner stops before measured spend exceeds this


# ---------------------------------------------------------------- data
def _months(y0, m0, n):
    out, y, m = [], y0, m0
    for _ in range(n):
        out.append(f"{y}-{m:02d}")
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


VOLUMES = {
    "1m": _months(2023, 1, 1),    # smoke test only
    "3m": _months(2023, 1, 3),
    "12m": _months(2023, 1, 12),
    "24m": _months(2023, 1, 24),
}
ALL_MONTHS = VOLUMES["24m"]

# ETL output schema (same order as glue/etl_job.py) with Athena types.
OUT_SCHEMA = [
    ("VendorID", "int"), ("tpep_pickup_datetime", "timestamp"),
    ("tpep_dropoff_datetime", "timestamp"), ("passenger_count", "int"),
    ("trip_distance", "double"), ("RatecodeID", "int"), ("store_and_fwd_flag", "string"),
    ("PULocationID", "int"), ("DOLocationID", "int"), ("payment_type", "int"),
    ("fare_amount", "double"), ("extra", "double"), ("mta_tax", "double"),
    ("tip_amount", "double"), ("tolls_amount", "double"),
    ("improvement_surcharge", "double"), ("total_amount", "double"),
    ("congestion_surcharge", "double"), ("airport_fee", "double"),
    ("trip_duration_min", "double"), ("avg_speed_mph", "double"),
    ("pickup_date", "string"), ("pickup_month", "string"), ("pickup_hour", "int"),
    ("pu_borough", "string"), ("pu_zone", "string"), ("do_borough", "string"),
    ("do_zone", "string"),
]
OUT_COLUMNS = [c for c, _ in OUT_SCHEMA]
PARTITION_COL = {"none": None, "month": "pickup_month", "day": "pickup_date", "zone": "pulocationid"}

# ---------------------------------------------------------------- Athena queries
# {t} = run table, {zones} = zone lookup table, {m0} = first month,
# {d0}/{d1} = first week. Filtering on month + day enables partition pruning for
# both the month and the day layouts (the result is identical in every layout).
QUERIES = {
    "q1_date_filter": """
        SELECT COUNT(*) AS trips, AVG(total_amount) AS avg_ticket
        FROM {t} WHERE pickup_month = '{m0}' AND pickup_date BETWEEN '{d0}' AND '{d1}'""",
    "q2_zone_agg": """
        SELECT pu_borough, pu_zone, COUNT(*) AS trips, AVG(fare_amount) AS avg_fare,
               AVG(trip_distance) AS avg_distance
        FROM {t} GROUP BY pu_borough, pu_zone ORDER BY trips DESC""",
    "q3_top_n": """
        SELECT PULocationID, DOLocationID, COUNT(*) AS trips
        FROM {t} GROUP BY PULocationID, DOLocationID ORDER BY trips DESC LIMIT 20""",
    "q4_join": """
        SELECT z.Borough, t.pickup_hour, AVG(t.tip_amount) AS avg_tip, COUNT(*) AS trips
        FROM {t} t JOIN {zones} z ON t.DOLocationID = CAST(z.LocationID AS integer)
        WHERE t.payment_type = 1 GROUP BY z.Borough, t.pickup_hour""",
    "q5_wide_agg": """
        SELECT pu_borough, COUNT(*) AS trips, SUM(total_amount) AS revenue,
               AVG(fare_amount) AS avg_fare, AVG(tip_amount) AS avg_tip,
               AVG(tolls_amount) AS avg_tolls, AVG(congestion_surcharge) AS avg_congestion,
               AVG(trip_duration_min) AS avg_duration, AVG(avg_speed_mph) AS avg_speed,
               MAX(trip_distance) AS max_distance, AVG(passenger_count) AS avg_passengers
        FROM {t} GROUP BY pu_borough""",
}

# ---------------------------------------------------------------- plans
BASE = dict(fmt="parquet", codec="snappy", partition="none", size="auto",
            volume="12m", workers=2, queries=True)

FORMAT_CODECS = [
    ("csv", "none"), ("csv", "gzip"),
    ("json", "none"), ("json", "gzip"),
    ("parquet", "none"), ("parquet", "snappy"), ("parquet", "gzip"), ("parquet", "zstd"),
    ("orc", "none"), ("orc", "snappy"), ("orc", "zlib"), ("orc", "zstd"),
]


def experiment_configs(exp):
    """Configurations (without repetitions) of each experiment."""
    if exp == "smoke":
        base = dict(BASE, volume="1m")
        return [dict(base, exp=exp, **c) for c in (
            dict(fmt="csv", codec="gzip", partition="none", size="auto"),
            dict(fmt="json", codec="none", partition="month", size="medium"),
            dict(fmt="orc", codec="zstd", partition="zone", size="small"),
            dict(fmt="parquet", codec="snappy", partition="day", size="large"),
        )]
    if exp == "e1":  # format x compression
        return [dict(BASE, exp=exp, fmt=f, codec=c) for f, c in FORMAT_CODECS]
    if exp == "e2":  # partitioning x file size (Parquet + Snappy)
        return [dict(BASE, exp=exp, partition=p, size=s)
                for p in ("none", "month", "day", "zone") for s in ("small", "medium", "large")]
    if exp == "e3":  # scalability: workers x volume (no queries)
        return [dict(BASE, exp=exp, workers=w, volume=v, queries=False)
                for w in (2, 5, 10) for v in ("3m", "12m", "24m")]
    raise ValueError(f"unknown experiment: {exp}")


DEFAULT_REPS = {"smoke": 1, "e1": 5, "e2": 5, "e3": 5}
EXPERIMENTS = ["e1", "e2", "e3"]


def config_id(c):
    return f"{c['fmt']}-{c['codec']}-{c['partition']}-{c['size']}-{c['volume']}-w{c['workers']}"


def run_key(c, rep):
    return f"{c['exp']}_{config_id(c)}_r{rep}"


def build_plan(exps, reps=None, seed=42):
    """List of runs (config + repetition), randomly ordered within each experiment."""
    plan = []
    for exp in exps:
        n = reps or DEFAULT_REPS[exp]
        items = [dict(c, rep=r, key=run_key(c, r)) for c in experiment_configs(exp)
                 for r in range(1, n + 1)]
        random.Random(f"{seed}-{exp}").shuffle(items)
        plan.extend(items)
    return plan


# ---------------------------------------------------------------- cost estimate
# Processing seconds per month of data with 1 executor (2 x G.1X = 1 executor).
# Conservative (pessimistic) values, used only to estimate spend before running.
_SEC_PER_MONTH = {"csv": 40, "json": 70, "parquet": 25, "orc": 28}
_CODEC_FACTOR = {"none": 1.0, "snappy": 1.05, "gzip": 1.5, "zlib": 1.4, "zstd": 1.2}
_STARTUP_S = 60
# Approximate output bytes per month, used to estimate the Athena cost.
_OUT_MB_PER_MONTH = {"csv": 750, "json": 2000, "parquet": 120, "orc": 110}
_COMPRESS = {"none": 1.0, "snappy": 0.6, "gzip": 0.2, "zlib": 0.25, "zstd": 0.25}


def estimate_run(c):
    months = len(VOLUMES[c["volume"]])
    executors = max(1, c["workers"] - 1)
    proc = _SEC_PER_MONTH[c["fmt"]] * _CODEC_FACTOR[c["codec"]] * months / (executors ** 0.8)
    if c["size"] == "small" or c["partition"] in ("day", "zone"):
        proc *= 1.5
    billed = max(GLUE_MIN_BILLED_S, proc + _STARTUP_S)
    glue = billed / 3600 * c["workers"] * DPU_PER_WORKER[WORKER_TYPE] * GLUE_USD_PER_DPU_HOUR
    athena = 0.0
    if c["queries"]:
        comp = 1.0 if c["fmt"] in ("parquet", "orc") and c["codec"] == "none" else _COMPRESS[c["codec"]]
        if c["fmt"] in ("csv", "json"):
            comp = 1.0 if c["codec"] == "none" else 0.2
        out_bytes = _OUT_MB_PER_MONTH[c["fmt"]] * comp * months * 1024**2
        # row formats read everything; columnar formats read ~30% of the columns
        frac = 1.0 if c["fmt"] in ("csv", "json") else 0.3
        scanned = max(ATHENA_MIN_BYTES, out_bytes * frac) * len(QUERIES)
        athena = scanned / 1024**4 * ATHENA_USD_PER_TB
    return dict(seconds=billed, glue_usd=glue, athena_usd=athena, total_usd=glue + athena)
