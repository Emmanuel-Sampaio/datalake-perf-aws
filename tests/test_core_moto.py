"""
Tests the runner flow against a mocked AWS (moto): starts the "job", reads
metrics, runs the queries, computes cost, deletes the output, writes the
record, and honours idempotency and the budget limit.

    python tests/test_core_moto.py
"""
import json
import os
import sys

os.environ.update(AWS_ACCESS_KEY_ID="x", AWS_SECRET_ACCESS_KEY="x", AWS_DEFAULT_REGION="us-east-1")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import boto3  # noqa: E402
from moto import mock_aws  # noqa: E402

from experiment import config as C  # noqa: E402
from experiment import core  # noqa: E402


@mock_aws
def main():
    env = core.Env("us-east-1", "bkt", "datalake-perf-etl", "datalake_perf", "primary")
    s3 = boto3.client("s3")
    s3.create_bucket(Bucket="bkt")
    boto3.client("glue").create_job(Name=env.job_name, Role="r",
                                    Command={"Name": "glueetl", "ScriptLocation": "s3://bkt/x.py"})
    core.time.sleep = lambda s: None  # no waiting in tests

    plan = C.build_plan(["smoke"])
    for it in plan:
        s3.put_object(Bucket="bkt", Key=f"metrics/{it['key']}.json", Body=json.dumps(
            {"spark_init_s": 5, "processing_s": 40, "script_total_s": 45, "input_bytes": 1,
             "out_files": 3, "out_bytes": 100}))
        s3.put_object(Bucket="bkt", Key=f"lake/{it['key']}/part-0", Body=b"x")
        print("DDL:", core.table_ddl(env, "t", it).splitlines()[-3:])
        rec = core.run_one(env, it, budget_usd=10)
        assert rec["status"] == "ok", rec
        assert "q5_wide_agg_scanned_bytes" in rec
        assert not s3.list_objects_v2(Bucket="bkt", Prefix=f"lake/{it['key']}/").get("Contents")
    again = core.run_one(env, plan[0], budget_usd=10)  # idempotent
    assert again["key"] == plan[0]["key"]
    assert len(core.load_records(env)) == len(plan)
    try:
        core.run_one(env, dict(C.build_plan(["e1"])[0]), budget_usd=0.0)
        raise AssertionError("should have stopped on the budget")
    except core.BudgetExceeded as e:
        print("budget ok:", e)
    print("recorded spend:", round(core.spent_usd(env), 4))
    print("Runner test passed.")


if __name__ == "__main__":
    main()
