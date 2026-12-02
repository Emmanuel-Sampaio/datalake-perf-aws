"""
Experiment command line.

  python -m experiment.run plan     --exp e1 e2 e3        # list the runs
  python -m experiment.run estimate --exp e1 e2 e3        # cost and time estimate
  python -m experiment.run run      --exp smoke           # execute (resumable)
  python -m experiment.run status                         # progress and spend
  python -m experiment.run collect  --out results/results.csv
"""
import argparse
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

from . import config as C


def parse():
    p = argparse.ArgumentParser(prog="python -m experiment.run")
    p.add_argument("cmd", choices=["plan", "estimate", "run", "status", "collect"])
    p.add_argument("--exp", nargs="+", default=["e1", "e2", "e3"],
                   help="smoke, e1, e2, e3 (default: e1 e2 e3)")
    p.add_argument("--reps", type=int, default=None, help="repetitions (default: 5; smoke: 1)")
    p.add_argument("--parallel", type=int, default=2, help="concurrent runs (max. 6, the job's MaxConcurrentRuns)")
    p.add_argument("--budget", type=float, default=C.DEFAULT_BUDGET_USD,
                   help="stop before measured spend exceeds this (USD)")
    p.add_argument("--stack", default="datalake-perf")
    p.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-1"))
    p.add_argument("--keep-output", action="store_true", help="do not delete the lake outputs")
    p.add_argument("--out", default="results/results.csv")
    return p.parse_args()


def cmd_plan(a):
    plan = C.build_plan(a.exp, a.reps)
    for i, it in enumerate(plan, 1):
        print(f"{i:4d} {it['key']}")
    print(f"\n{len(plan)} runs")


def cmd_estimate(a):
    plan = C.build_plan(a.exp, a.reps)
    tot = {"glue": 0.0, "athena": 0.0, "sec": 0.0}
    print(f"{'exp':6s} {'runs':>8s} {'Glue US$':>10s} {'Athena US$':>11s} {'hours*':>8s}")
    for exp in a.exp:
        items = [i for i in plan if i["exp"] == exp]
        e = [C.estimate_run(i) for i in items]
        g = sum(x["glue_usd"] for x in e)
        at = sum(x["athena_usd"] for x in e)
        s = sum(x["seconds"] for x in e) + 60 * len(items)  # + queries and waits
        tot["glue"] += g
        tot["athena"] += at
        tot["sec"] += s
        print(f"{exp:6s} {len(items):8d} {g:10.2f} {at:11.2f} {s / 3600:8.1f}")
    print(f"{'total':6s} {len(plan):8d} {tot['glue']:10.2f} {tot['athena']:11.2f} {tot['sec'] / 3600:8.1f}")
    print("\n* hours with one run at a time; --parallel 2 halves the time.")
    print("  Conservative estimate. Actual spend is capped by --budget.")


def cmd_run(a):
    from .core import BudgetExceeded, ensure_zones_table, load_env, run_one
    env = load_env(a.stack, a.region)
    ensure_zones_table(env)
    plan = C.build_plan(a.exp, a.reps)
    print(f"{len(plan)} runs | bucket {env.bucket} | limit US$ {a.budget:.2f}")
    lock = threading.Lock()
    stop = threading.Event()
    failures = []

    def log(msg):
        with lock:
            print(msg, flush=True)

    def work(it):
        if stop.is_set():
            return
        try:
            run_one(env, it, budget_usd=a.budget, keep_output=a.keep_output, log=log)
        except BudgetExceeded as e:
            stop.set()
            log(f"[STOPPED] {e}")
        except Exception as e:  # move on to the next run
            failures.append(it["key"])
            log(f"[ERROR] {it['key']}: {e}")

    with ThreadPoolExecutor(max_workers=max(1, min(6, a.parallel))) as ex:
        for f in as_completed([ex.submit(work, it) for it in plan]):
            f.result()
    print(f"\nDone. Failures: {len(failures)}" + (f" -> {failures}" if failures else ""))
    if failures:
        print("Run the same command again to retry only the missing runs.")
    if failures or stop.is_set():
        sys.exit(1)


def cmd_status(a):
    from .core import load_env, load_records
    env = load_env(a.stack, a.region)
    recs = load_records(env)
    ok = {r["key"] for r in recs if r.get("status") == "ok"}
    spent = sum(r.get("cost_total_usd", 0) for r in recs)
    for exp in ("smoke", "e1", "e2", "e3"):
        keys = {i["key"] for i in C.build_plan([exp])}
        print(f"{exp:6s} {len(keys & ok):4d}/{len(keys):<4d} done")
    fails = [r["key"] for r in recs if r.get("status") != "ok"]
    print(f"recorded failures: {len(fails)}")
    print(f"measured spend (Glue + Athena): US$ {spent:.2f}")


def cmd_collect(a):
    import pandas as pd
    from .core import load_env, load_records
    env = load_env(a.stack, a.region)
    df = pd.DataFrame(load_records(env))
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    df.to_csv(a.out, index=False)
    print(f"{len(df)} records -> {a.out}")


def main():
    a = parse()
    {"plan": cmd_plan, "estimate": cmd_estimate, "run": cmd_run,
     "status": cmd_status, "collect": cmd_collect}[a.cmd](a)


if __name__ == "__main__":
    main()
