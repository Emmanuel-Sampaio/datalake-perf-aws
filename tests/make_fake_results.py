"""
Gera um results.csv FICTÍCIO só para testar analysis/analyze.py.
Os números NÃO são resultados do experimento e não devem ir para o relatório.

    python tests/make_fake_results.py /tmp/fake.csv
"""
import os
import random
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from experiment import config as C  # noqa: E402

rnd = random.Random(0)
rows = []
for it in C.build_plan(C.EXPERIMENTS):
    months = len(C.VOLUMES[it["volume"]])
    ex = it["workers"] - 1
    base = {"csv": 40, "json": 70, "parquet": 25, "orc": 27}[it["fmt"]] * months
    proc = base * (0.15 + 0.85 / ex) * rnd.uniform(0.9, 1.1)
    size = {"csv": 750, "json": 2000, "parquet": 120, "orc": 110}[it["fmt"]] * months * 1e6
    size *= 1 if it["codec"] == "none" else 0.25
    files = {"small": 700, "medium": 70, "large": 12, "auto": 20}[it["size"]]
    r = dict(it, status="ok", config_id=C.config_id(it), processing_s=proc,
             glue_execution_s=proc + 40, startup_overhead_s=rnd.uniform(20, 40),
             input_bytes=55e6 * months, out_bytes=size, out_files=files, cost_total_usd=0.05)
    if it["queries"]:
        for q in C.QUERIES:
            frac = 1 if it["fmt"] in ("csv", "json") else 0.3
            r[f"{q}_engine_ms"] = (size * frac / 2e7 + files * 2) * rnd.uniform(0.9, 1.1)
            r[f"{q}_scanned_bytes"] = size * frac
    rows.append(r)
out = sys.argv[1] if len(sys.argv) > 1 else "fake_results.csv"
pd.DataFrame(rows).to_csv(out, index=False)
print(f"{len(rows)} linhas FICTÍCIAS -> {out}")
