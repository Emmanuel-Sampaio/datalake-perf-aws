"""
Execução de uma rodada do experimento na AWS:

1. dispara o job Glue com o layout da configuração;
2. lê as métricas internas gravadas pelo job;
3. (se a configuração pedir) cria a tabela no Athena e roda as 5 consultas;
4. calcula o custo, apaga a saída do S3 e grava o registro em results/runs/<key>.json.

Cada rodada é idempotente: se o registro já existe no S3, ela é pulada. Assim,
dá para interromper e retomar a execução sem refazer (nem pagar de novo) nada.
"""
import json
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone

import boto3
from botocore.exceptions import ClientError

from . import config as C

RESULTS_PREFIX = "results/runs/"


class BudgetExceeded(RuntimeError):
    pass


@dataclass
class Env:
    region: str
    bucket: str
    job_name: str
    database: str
    workgroup: str

    @property
    def session(self):
        return boto3.session.Session(region_name=self.region)


def load_env(stack_name="datalake-perf", region="us-east-1"):
    cfn = boto3.session.Session(region_name=region).client("cloudformation")
    outs = {o["OutputKey"]: o["OutputValue"]
            for o in cfn.describe_stacks(StackName=stack_name)["Stacks"][0]["Outputs"]}
    return Env(region, outs["BucketName"], outs["GlueJobName"],
               outs["GlueDatabaseName"], outs["AthenaWorkGroupName"])


# ------------------------------------------------------------------ S3
def _get_json(s3, bucket, key):
    try:
        return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    except ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return None
        raise


def load_records(env):
    s3 = env.session.client("s3")
    recs = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=env.bucket, Prefix=RESULTS_PREFIX):
        for o in page.get("Contents", []):
            if o["Key"].endswith(".json"):
                recs.append(_get_json(s3, env.bucket, o["Key"]))
    return [r for r in recs if r]


def spent_usd(env):
    return sum(r.get("cost_total_usd", 0.0) for r in load_records(env))


def delete_prefix(s3, bucket, prefix):
    batch = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            batch.append({"Key": o["Key"]})
            if len(batch) == 1000:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
                batch = []
    if batch:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})


# ------------------------------------------------------------------ Glue
def run_glue(env, item, log):
    glue = env.session.client("glue")
    months = C.VOLUMES[item["volume"]]
    b = env.bucket
    args = {
        "--run_id": item["key"],
        "--raw_path": f"s3://{b}/raw/yellow",
        "--zones_path": f"s3://{b}/raw/zones/taxi_zone_lookup.csv",
        "--months": ",".join(months),
        "--out_path": f"s3://{b}/lake/{item['key']}",
        "--fmt": item["fmt"], "--codec": item["codec"],
        "--partition": item["partition"], "--size": item["size"],
        "--metrics_path": f"s3://{b}/metrics/{item['key']}.json",
    }
    for attempt in range(40):
        try:
            run_id = glue.start_job_run(JobName=env.job_name, Arguments=args,
                                        WorkerType=C.WORKER_TYPE,
                                        NumberOfWorkers=item["workers"])["JobRunId"]
            break
        except ClientError as e:
            if e.response["Error"]["Code"] in ("ConcurrentRunsExceededException", "ThrottlingException",
                                               "ResourceNumberLimitExceededException"):
                time.sleep(30)
                continue
            raise
    else:
        raise RuntimeError("não foi possível iniciar o job (limite de execuções simultâneas)")
    log(f"  glue {run_id} iniciado")
    while True:
        jr = glue.get_job_run(JobName=env.job_name, RunId=run_id)["JobRun"]
        if jr["JobRunState"] in ("SUCCEEDED", "FAILED", "TIMEOUT", "STOPPED", "ERROR"):
            return jr
        time.sleep(15)


# ------------------------------------------------------------------ Athena
def athena(env, sql, timeout_s=1800):
    ath = env.session.client("athena")
    qid = ath.start_query_execution(QueryString=sql, WorkGroup=env.workgroup,
                                    QueryExecutionContext={"Database": env.database})["QueryExecutionId"]
    t0 = time.time()
    while True:
        qe = ath.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = qe["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        if time.time() - t0 > timeout_s:
            ath.stop_query_execution(QueryExecutionId=qid)
            raise RuntimeError(f"consulta excedeu {timeout_s}s: {sql[:80]}")
        time.sleep(1)
    st = qe.get("Statistics", {})
    if state != "SUCCEEDED":
        raise RuntimeError(f"Athena {state}: {qe['Status'].get('StateChangeReason')} | {sql[:200]}")
    return {
        "engine_ms": st.get("EngineExecutionTimeInMillis"),
        "total_ms": st.get("TotalExecutionTimeInMillis"),
        "queue_ms": st.get("QueryQueueTimeInMillis"),
        "planning_ms": st.get("QueryPlanningTimeInMillis"),
        "scanned_bytes": st.get("DataScannedInBytes", 0),
    }


def ensure_zones_table(env):
    athena(env, f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS zones (
          LocationID string, Borough string, Zone string, service_zone string)
        ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
        LOCATION 's3://{env.bucket}/raw/zones/'
        TBLPROPERTIES ('skip.header.line.count'='1')""")


def table_ddl(env, table, item):
    pcol = C.PARTITION_COL[item["partition"]]
    types = {c.lower(): t for c, t in C.OUT_SCHEMA}
    cols = ",\n  ".join(f"`{c.lower()}` {t}" for c, t in C.OUT_SCHEMA if c.lower() != pcol)
    part = f"PARTITIONED BY (`{pcol}` {types[pcol]})" if pcol else ""
    loc = f"LOCATION 's3://{env.bucket}/lake/{item['key']}/'"
    fmt = item["fmt"]
    if fmt == "csv":
        store = ("ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE")
        props = "TBLPROPERTIES ('skip.header.line.count'='1', 'serialization.null.format'='')"
    elif fmt == "json":
        store = "ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'"
        props = ""
    else:
        store = f"STORED AS {fmt.upper()}"
        props = ""
    return f"CREATE EXTERNAL TABLE `{table}` (\n  {cols})\n{part}\n{store}\n{loc}\n{props}"


def run_queries(env, item):
    table = "t_" + item["key"].lower().replace("-", "_")
    athena(env, f"DROP TABLE IF EXISTS `{table}`")
    athena(env, table_ddl(env, table, item))
    try:
        if item["partition"] != "none":
            athena(env, f"MSCK REPAIR TABLE `{table}`")
        first = C.VOLUMES[item["volume"]][0]
        d0 = date.fromisoformat(first + "-01")
        params = dict(t=table, zones="zones", m0=first, d0=d0.isoformat(),
                      d1=d0.replace(day=7).isoformat())
        res = {}
        for name, sql in C.QUERIES.items():
            res[name] = athena(env, sql.format(**params))
        return res
    finally:
        athena(env, f"DROP TABLE IF EXISTS `{table}`")


def athena_cost(scanned):
    billed = max(C.ATHENA_MIN_BYTES, scanned or 0)
    return billed / 1024**4 * C.ATHENA_USD_PER_TB


# ------------------------------------------------------------------ uma rodada
def run_one(env, item, budget_usd=C.DEFAULT_BUDGET_USD, keep_output=False, log=print):
    s3 = env.session.client("s3")
    rec_key = f"{RESULTS_PREFIX}{item['key']}.json"
    done = _get_json(s3, env.bucket, rec_key)
    if done and done.get("status") == "ok":
        log(f"[pula] {item['key']} já executado")
        return done

    spent = spent_usd(env)
    est = C.estimate_run(item)["total_usd"]
    if spent + est > budget_usd:
        raise BudgetExceeded(f"gasto acumulado US$ {spent:.2f} + estimativa US$ {est:.2f} "
                             f"passaria do limite de US$ {budget_usd:.2f}")

    log(f"[roda] {item['key']} (gasto até agora US$ {spent:.2f})")
    rec = {k: item[k] for k in ("key", "exp", "fmt", "codec", "partition", "size",
                                "volume", "workers", "rep", "queries")}
    rec.update(config_id=C.config_id(item), months_n=len(C.VOLUMES[item["volume"]]),
               started_at=datetime.now(timezone.utc).isoformat(), status="failed", error=None)
    cost_glue = cost_athena = 0.0
    try:
        jr = run_glue(env, item, log)
        exec_s = jr.get("ExecutionTime", 0)
        billed_s = max(C.GLUE_MIN_BILLED_S, exec_s)
        dpu = item["workers"] * C.DPU_PER_WORKER[C.WORKER_TYPE]
        cost_glue = billed_s / 3600 * dpu * C.GLUE_USD_PER_DPU_HOUR
        wall = (jr["CompletedOn"] - jr["StartedOn"]).total_seconds() if jr.get("CompletedOn") else None
        rec.update(glue_run_id=jr["Id"], glue_state=jr["JobRunState"], glue_execution_s=exec_s,
                   glue_wall_s=wall, glue_version=jr.get("GlueVersion"), dpu=dpu)
        if jr["JobRunState"] != "SUCCEEDED":
            raise RuntimeError(f"Glue {jr['JobRunState']}: {jr.get('ErrorMessage')}")

        m = _get_json(s3, env.bucket, f"metrics/{item['key']}.json") or {}
        for k in ("spark_init_s", "processing_s", "script_total_s", "input_bytes",
                  "out_files", "out_bytes", "out_dirs", "default_parallelism", "spark_version"):
            rec[k] = m.get(k)
        if wall and m.get("script_total_s") is not None:
            rec["startup_overhead_s"] = round(wall - m["script_total_s"], 3)

        if item["queries"]:
            q = run_queries(env, item)
            for name, st in q.items():
                for k, v in st.items():
                    rec[f"{name}_{k}"] = v
                cost_athena += athena_cost(st["scanned_bytes"])
        rec["status"] = "ok"
    except Exception as e:  # registra a falha (e o custo) e repassa o erro
        rec["error"] = f"{type(e).__name__}: {e}"
        raise
    finally:
        rec.update(cost_glue_usd=round(cost_glue, 5), cost_athena_usd=round(cost_athena, 5),
                   cost_total_usd=round(cost_glue + cost_athena, 5),
                   finished_at=datetime.now(timezone.utc).isoformat())
        if not keep_output:
            delete_prefix(s3, env.bucket, f"lake/{item['key']}/")
        s3.put_object(Bucket=env.bucket, Key=rec_key, Body=json.dumps(rec, default=str).encode(),
                      ContentType="application/json")
        log(f"  -> {rec['status']} | glue {rec.get('glue_execution_s')}s | "
            f"US$ {rec['cost_total_usd']:.4f}" + (f" | {rec['error']}" if rec["error"] else ""))
    return rec
