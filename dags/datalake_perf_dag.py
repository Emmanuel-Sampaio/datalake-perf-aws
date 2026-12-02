"""
DAG do experimento (Airflow 2.10, rodando localmente no Docker).

Cada rodada do plano vira uma task mapeada que dispara o job Glue, roda as
consultas no Athena e grava o registro no S3. O mesmo código do CLI
(experiment/core.py) é usado aqui, então as duas formas de rodar são
equivalentes e retomáveis.

Disparo pela UI com "Trigger DAG w/ config", por exemplo:
    {"experiments": ["e1"], "reps": 5}
"""
import os
import sys
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from experiment import config as C  # noqa: E402

STACK = os.environ.get("DATALAKE_STACK", "datalake-perf")
REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
BUDGET = float(os.environ.get("DATALAKE_BUDGET", C.DEFAULT_BUDGET_USD))


@dag(
    dag_id="datalake_perf",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "experiments": Param(["smoke"], type="array", description="smoke, e1, e2, e3"),
        "reps": Param(None, type=["null", "integer"], description="vazio = padrão (5; smoke 1)"),
    },
    tags=["avaliacao-desempenho"],
)
def datalake_perf():

    @task
    def preparar(**ctx):
        from experiment.core import ensure_zones_table, load_env
        ensure_zones_table(load_env(STACK, REGION))
        p = ctx["params"]
        return C.build_plan(p["experiments"], p["reps"])

    @task(retries=1, retry_delay=timedelta(minutes=2), max_active_tis_per_dag=1,
          execution_timeout=timedelta(minutes=90))
    def rodada(item):
        from experiment.core import load_env, run_one
        rec = run_one(load_env(STACK, REGION), item, budget_usd=BUDGET)
        return {"key": rec["key"], "status": rec["status"], "custo": rec["cost_total_usd"]}

    @task(trigger_rule="all_done")
    def consolidar():
        import io

        import pandas as pd

        from experiment.core import load_env, load_records
        env = load_env(STACK, REGION)
        df = pd.DataFrame(load_records(env))
        buf = io.StringIO()
        df.to_csv(buf, index=False)
        env.session.client("s3").put_object(Bucket=env.bucket, Key="results/results.csv",
                                            Body=buf.getvalue().encode())
        return f"{len(df)} registros em s3://{env.bucket}/results/results.csv"

    rodadas = rodada.expand(item=preparar())
    rodadas >> consolidar()


datalake_perf()
