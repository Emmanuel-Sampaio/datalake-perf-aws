# Data lake performance on AWS: file format, compression, partitioning and parallelism

Final project for a *Performance Evaluation of Computer Systems* course.
It measures how data-layout decisions in an S3 data lake affect the run time,
the data scanned and the cost of a typical pipeline: **AWS Glue (Spark) ETL →
S3 data lake → Amazon Athena queries**, orchestrated by **Apache Airflow** or a
Python runner, with the infrastructure defined as code (**CloudFormation**).

The repository creates the infrastructure, runs the experiments with repetitions
and cost guards, and produces the summary tables, ANOVAs and charts.

**Estimated cost:** about US$ 26 for the full design with 5 repetitions
(Glue ≈ US$ 21, Athena ≈ US$ 5, S3 cents).
**Cost guards:** the runner stops itself before the measured spend exceeds
**US$ 45**; Athena refuses any query that would scan more than 60 GB; each run's
lake output is deleted right after it is measured (and expires after 2 days as a
safety net); and an AWS Budgets alert e-mails you at US$ 25, US$ 40, or when the
monthly forecast exceeds US$ 50.

---

## Experiments

| Experiment | Factors (levels) | Fixed | Runs |
|---|---|---|---|
| **E1** format × compression | CSV/JSON (none, gzip); Parquet (none, snappy, gzip, zstd); ORC (none, snappy, zlib, zstd) | 12 months, no partitioning, 2 workers | 12 × reps |
| **E2** partitioning × file size | partitioning (none, month, day, pickup zone) × files (small = ≤50k rows, medium = ≤500k, large = no limit) | Parquet+Snappy, 12 months, 2 workers | 12 × reps |
| **E3** scalability | G.1X workers (2, 5, 10) × volume (3, 12, 24 months) | Parquet+Snappy, no queries | 9 × reps |

**Workload:** NYC TLC Yellow Taxi trip records, Jan/2023–Dec/2024 (~1.2 GB of
Parquet, ~80 million trips). The ETL normalizes the monthly schemas, removes
invalid trips, derives duration, speed, date, month and hour, and joins the taxi
zone lookup for pickup and drop-off. Five Athena queries run on each output:
date filter (month + first week), aggregation by zone, top-20 origin–destination
pairs, a JOIN with the zone table, and a wide multi-column aggregation.

**Measured per run:** processing time inside the job, Glue billed time and
startup overhead, input and output bytes, number of files, and, for E1 and E2,
engine time, queue and planning time and bytes scanned for each Athena query,
plus the cost in US$. Runs are randomly ordered (fixed seed) within each experiment.

**Hypotheses:**
- **H1** columnar formats (Parquet/ORC) with compression greatly reduce data scanned and query cost compared with row formats (CSV/JSON);
- **H2** many small files hurt query performance more than the choice of codec;
- **H3** adding workers yields diminishing returns, bounded by the serial fraction of the job (Amdahl's law);
- **H4** partitioning reduces data scanned for queries that filter on the partition key, but over-partitioning (high cardinality) hurts overall performance.

## Repository layout

```
infra/template.yaml        CloudFormation: S3, IAM, Glue job, Glue database, Athena workgroup, budget
glue/etl_job.py            parameterized PySpark job (runs on Glue and locally)
experiment/config.py       prices, volumes, experiment plans, queries, cost estimate
experiment/core.py         one run: Glue → metrics → Athena → cost → cleanup → record
experiment/run.py          command line: plan, estimate, run, status, collect
dags/datalake_perf_dag.py  Airflow DAG with one mapped task per run
analysis/analyze.py        95% CIs, ANOVA, Tukey HSD, speedup, Amdahl fit, charts
scripts/                   setup, data download, local Airflow, teardown
tests/                     ETL test (local Spark), runner test (mocked AWS), fake data for the analysis
```

---

## How to run

### 0. Prerequisites

- An AWS account; everything runs in `us-east-1`.
- Python 3.10+ and [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html).
  Docker is only needed for the optional Airflow UI.
- An IAM user with `AdministratorAccess` (the stack creates an IAM role and a budget) and an access key:

```bash
aws configure                 # region: us-east-1, output: json
aws sts get-caller-identity
python -m venv .venv
source .venv/bin/activate     # Windows cmd: .venv\Scripts\activate.bat
pip install -r requirements.txt
```

### 1. Infrastructure (~3 min, free)

```bash
bash scripts/01_setup.sh you@example.com
```

### 2. Dataset (~5–15 min, free)

```bash
bash scripts/02_download_data.sh     # copies 24 monthly files + zone lookup from the TLC site to S3
```

### 3. Smoke test (~15 min, < US$ 0.20)

```bash
python -m experiment.run run --exp smoke
python -m experiment.run status
```

Four combinations with one month of data, covering CSV, JSON, Parquet, ORC and the three partitioning schemes.

### 4. Experiments

```bash
python -m experiment.run estimate --exp e1 e2 e3
python -m experiment.run run --exp e1 --parallel 2
python -m experiment.run run --exp e2 --parallel 2
python -m experiment.run run --exp e3 --parallel 2
python -m experiment.run status          # progress and measured spend at any time
```

Every run is idempotent: interrupt at any time and re-run the same command to
resume; completed runs are skipped and failed ones are retried.

**Faster schedule (~2–3 h).** The job accepts up to 6 concurrent runs
(`MaxConcurrentRuns: 6`), so the three experiments can run at the same time, one
per terminal. `--reps 3` finishes the full design sooner; running the same
commands later without `--reps` adds repetitions 4 and 5 only.

```bash
python -m experiment.run run --exp e1 --parallel 2 --reps 3    # terminal 1
python -m experiment.run run --exp e2 --parallel 2 --reps 3    # terminal 2
python -m experiment.run run --exp e3 --parallel 2 --reps 3    # terminal 3
```

**With Airflow.** `bash scripts/03_airflow.sh` starts Airflow 2.10.5 locally
(UI at http://localhost:8080). Trigger the `datalake_perf` DAG with a config such
as `{"experiments": ["e1"]}`. It runs one experiment run at a time and writes the
same records as the CLI, so both can be mixed.

### 5. Results and analysis

```bash
python -m experiment.run collect --out results/results.csv
python analysis/analyze.py
```

`analysis/out/` receives the summaries with 95% CIs, the ANOVA tables (with the
percentage of variation explained by each factor), the Amdahl fit, the charts
and `results.md`.

### 6. Teardown

```bash
bash scripts/99_teardown.sh
```

Then remove the access key (and `AdministratorAccess`, if it was added only for this project).

### Windows notes

- Run the `python` and `aws` commands in **cmd**; activate the environment with `.venv\Scripts\activate.bat`.
- Run the `.sh` scripts in **AWS CloudShell**, which already has AWS credentials:
  *Actions → Upload file* with a zip of the repository, then
  `unzip -o <file>.zip && cd <folder> && export AWS_REGION=us-east-1`.
- On Windows, **Ctrl+C does not interrupt the runner** while it waits for Glue.
  Close the terminal window to stop it and run the same command in a new one to resume.
- If you change a `.py` file while an experiment is running, restart that terminal:
  the code is loaded only when the command starts.

## Testing without AWS

```bash
pip install pyspark pyarrow "moto[s3,glue,athena]"
python tests/test_etl_local.py       # ETL on synthetic data, all layouts
python tests/test_core_moto.py       # runner flow against mocked AWS
python tests/make_fake_results.py /tmp/fake.csv && python analysis/analyze.py --csv /tmp/fake.csv --out /tmp/out
```

## Design notes

- **Glue 4.0** (Spark 3.3) with **G.1X** workers; with 2 workers there is 1 Spark executor.
- File size is controlled by rows per file (`maxRecordsPerFile`); the actual size in MB is measured.
- Output column names are lowercase so that Athena's `MSCK REPAIR TABLE` discovers the partitions.
- Athena query result reuse is off; tables are created per run and dropped after the queries.
- Prices used (us-east-1): Glue US$ 0.44 per DPU-hour, per-second billing with a 1-minute minimum;
  Athena US$ 5 per TB scanned, 10 MB minimum per query.

## Sources

- [AWS Glue pricing](https://aws.amazon.com/glue/pricing/)
- [Amazon Athena pricing](https://aws.amazon.com/athena/pricing/)
- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
