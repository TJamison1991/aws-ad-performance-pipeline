# AWS Ad Performance Pipeline

Serverless data pipeline on AWS that ingests advertising data from **Meta, Google Ads and TikTok**, standardizes three different API formats into one schema, and validates it before it reaches client reporting.

Built for a fictional marketing agency with four clients, using production patterns: infrastructure as code, a partitioned S3 data lake, idempotent ingestion, PySpark on AWS Glue and automated data quality checks.

> **Status: in active development.** See [Roadmap](#roadmap) for what's built and what's next.
>
> *All companies, campaigns and figures in this project are fictional.*

---

## Architecture

```mermaid
flowchart LR
    EB[EventBridge Scheduler<br/>daily trigger]:::planned --> SF

    subgraph SF[Step Functions: daily run]
        direction LR
        L[Lambda: ingest<br/>pull raw ad data] --> GN[Glue: normalize<br/>PySpark → Parquet]
        GN --> GV[Glue: validate<br/>data quality checks]:::planned
    end

    L --> RAW[(S3 raw zone<br/>JSON by platform/date)]
    GN --> PROC[(S3 processed zone<br/>partitioned Parquet)]
    GV --> REP[(S3 reports zone<br/>results + quarantine)]

    PROC --> ATH[Athena + Glue Data Catalog]
    ATH --> TAB[Tableau dashboard]:::planned
    GV --> SNS[SNS alert on failure]:::planned

    classDef wip stroke-dasharray: 6 3
    classDef planned stroke-dasharray: 2 3
```

*Solid border = built · dashed = in progress · dotted = planned.* All infrastructure is defined in **AWS CDK (Python)**.

---

## Roadmap

| Phase | Component | Status |
|---|---|---|
| 1 | CDK stack: three-zone S3 data lake with encryption, SSL-only access, blocked public access, one-command teardown | ✅ Done |
| 2 | Ingest Lambda writing Hive-partitioned raw JSON; idempotent reruns; 13-week historical backfill (1,092 files) | ✅ Done |
| 3 | Normalization: prototyped in pandas, ported to PySpark, verified in the official AWS Glue 5.0 Docker image, deployed as a Glue 5.0 job via CDK. Cloud and local output reconciled to the row (4,049 rows) | ✅ Done |
| 4 | Query layer: Glue Data Catalog table with partition projection, Athena workgroup with a per-query cost cap. Athena totals reconciled with local Spark output to the cent | ✅ Done |
| 5 | Data quality checks: built and verified locally in pandas | 🔄 Porting to Glue |
| 6 | Step Functions orchestration, EventBridge schedule, SNS alerts | ⏳ Planned |
| 7 | Athena views and Tableau dashboard | ⏳ Planned |
| 8 | CI with GitHub Actions (unit tests + `cdk synth`) | ⏳ Planned |

---

## The problem

Every ad platform reports performance differently. Agencies running ads across several platforms for many clients have to stitch these together before they can report to a client, and small data problems (a duplicate pull, a broken conversion tag) silently distort the numbers clients see.

| | Meta | Google Ads | TikTok |
|---|---|---|---|
| Numbers | Strings | Mixed strings and numbers | Strings |
| Cost | Dollars | **Micros** (1,000,000 = $1) | Dollars |
| Purchases | Nested in an `actions` list | `metrics.conversions` | `metrics.complete_payment` |
| Date | `date_start` | `segments.date` | Timestamp (`2026-08-17 00:00:00`) |
| Rows live under | `data` | `results` | `data.list` |

This pipeline turns all three into one trusted, unified table.

---

## Data lake layout

```
s3://<raw-bucket>/
├── meta/dt=2026-08-17/larkspur_coffee.json
├── google/dt=2026-08-17/larkspur_coffee.json
└── tiktok/dt=2026-08-17/larkspur_coffee.json
```

- **Hive-style partitions (`dt=`)** let Glue and Athena treat the date as a column and skip partitions a query doesn't need, which keeps queries fast and cheap.
- **Idempotent keys**: each file's path is built from platform + date + client, so re-ingesting a day overwrites the same files instead of creating duplicates.

The Glue job writes the unified table to the processed zone as Parquet, partitioned by platform and date:

```
s3://<processed-bucket>/ad_performance/
├── platform=meta/report_date=2026-08-17/part-....snappy.parquet
├── platform=google/report_date=2026-08-17/part-....snappy.parquet
└── platform=tiktok/report_date=2026-08-17/part-....snappy.parquet
```

Each table gets its own folder (`ad_performance/`) rather than the bucket root, which leaves room for more tables and gives Athena a clean table location.

---

## Querying with Athena

The processed Parquet is registered in the Glue Data Catalog as `ad_pipeline.ad_performance` and queried in the `ad-pipeline` Athena workgroup:

```sql
SELECT platform,
       COUNT(*)                   AS row_count,
       ROUND(SUM(spend_usd), 2)   AS spend,
       ROUND(SUM(conversions), 2) AS conversions,
       ROUND(SUM(revenue_usd), 2) AS revenue
FROM ad_performance
GROUP BY platform
ORDER BY platform;
```

| platform | row_count | spend | conversions | revenue |
|---|---|---|---|---|
| google | 1,472 | 89,070.93 | 9,076 | 622,886.17 |
| meta | 1,476 | 117,868.82 | 4,716 | 308,490.38 |
| tiktok | 1,101 | 116,245.36 | 2,608 | 170,088.34 |

These totals match the local Spark run exactly, and the 4,049 rows match the Glue job's output count.

- **Partition projection:** Athena works out partition paths from rules in the table definition (`platform` is one of three values, `report_date` is a daily range from the first day of data to `NOW`). New days are queryable as soon as Glue writes them, with no crawler and no `MSCK REPAIR TABLE`.
- **Cost guardrails:** the workgroup enforces its own settings, writes results to `s3://<reports-bucket>/athena-results/`, and cancels any query that scans more than 10 MB.

---

## Unified schema

**Grain:** one row = one ad group, on one platform, on one day.

| Column | Type | Description |
|---|---|---|
| report_date | date | Day the performance data is for |
| platform | string | Ad platform (meta, google, tiktok) |
| account | string | Client account name |
| campaign | string | Campaign name |
| ad_group | string | Ad set / ad group name |
| impressions | integer | Times the ad was shown |
| clicks | integer | Clicks on the ad |
| spend_usd | double | Amount spent, in USD |
| conversions | double | Purchases (double: Google can report fractional conversions) |
| revenue_usd | double | Purchase value, in USD |

Raw counts are stored, not rates. Click-through rate, cost per purchase and ROAS are calculated downstream so they aggregate correctly across days.

## Source mapping

| Column | Meta | Google Ads | TikTok | Notes |
|---|---|---|---|---|
| report_date | `date_start` | `segments.date` | `dimensions.stat_time_day` | TikTok: time portion dropped |
| platform | folder name | folder name | folder name | Not in the data |
| account | `account_name` | `customer.descriptiveName` | `dimensions.advertiser_name` | |
| campaign | `campaign_name` | `campaign.name` | `metrics.campaign_name` | |
| ad_group | `adset_name` | `adGroup.name` | `metrics.adgroup_name` | |
| impressions | `impressions` | `metrics.impressions` | `metrics.impressions` | Text → integer |
| clicks | `inline_link_clicks` | `metrics.clicks` | `metrics.clicks` | Text → integer |
| spend_usd | `spend` | `metrics.costMicros` ÷ 1,000,000 | `metrics.spend` | Text → double |
| conversions | `actions` item where `action_type` = "purchase" | `metrics.conversions` | `metrics.complete_payment` | |
| revenue_usd | `action_values` item where `action_type` = "purchase" | `metrics.conversionsValue` | `metrics.total_complete_payment_value` | |

---

## Data quality

Six automated checks plus a reconciliation step. Errors must be fixed before data is used; warnings need a person to review, since they may reflect real activity.

| Check | Type | Rule |
|---|---|---|
| Duplicates | Error | Each grain (date + platform + account + campaign + ad group) appears once |
| Missing days | Error | Every account + platform has data for every day in range |
| Negative values | Error | No metric below zero |
| Clicks > impressions | Error | Clicks can never exceed impressions |
| Silent spend | Warning | Spend > 0 with zero conversions for an account-day, a sign of broken tracking |
| Spend spike | Warning | Daily spend above 1.5× the prior 14-day average |
| Reconciliation | Check | Daily rollup totals equal source totals minus exact duplicates |

### Findings in the sample data

The sample data contains realistic problems. The checks found all of them:

| Finding | Detail | Impact |
|---|---|---|
| Duplicate file pull | Meta, Larkspur Coffee, 2026-09-16 loaded twice | Spend overstated by **$343.54**, revenue by **$578.13** |
| Missing day | TikTok, Brindle & Bone Pet Supply, 2026-09-26 | A full day of spend and conversions absent |
| Impossible values | Google, Brindle & Bone, 2026-10-16: 1,228 clicks on 978 impressions | Corrupted row; CTR of 126% would distort averages |
| Missing campaign name | TikTok, Hollowpine Outfitters, 2026-09-08 | Ad group "Interest Stack" maps to only one campaign, so a likely fix exists |
| Broken conversion tracking | Google, Mesa Glow Skincare, Nov 13–15: $751 spent, 1,384 clicks, 0 conversions | Clients would see "Google stopped working" when a tag broke |
| Spend spike | Meta, Hollowpine Outfitters, Nov 11–15 at 1.6–1.8× normal | Budget increase without matching conversions |

---

## Tech stack

**AWS:** S3 · Lambda · Glue 5.0 (PySpark) · Glue Data Catalog · Athena · CloudFormation via CDK · IAM · CloudWatch · *planned:* Step Functions, EventBridge, SNS
**Languages and libraries:** Python 3.13 · PySpark 3.5 · pandas · boto3
**Tooling:** AWS CDK (Python) · Docker (official AWS Glue 5.0 image) · Git

---

## Repository structure

```
├── infra/                     AWS CDK app
│   └── infra/infra_stack.py   Buckets, Lambda, Glue job, Data Catalog, Athena, IAM roles, outputs
├── lambdas/ingest/            Ingest Lambda
│   ├── handler.py             Date handling, S3 keys, uploads
│   └── ad_data.py             Generates one day of API-shaped sample data
├── glue_jobs/
│   └── normalize.py           PySpark job: raw JSON → unified, partitioned Parquet
├── pipeline/                  Local pandas prototype
│   ├── generate_sample_data.py
│   ├── normalize.py
│   └── validate.py
└── scripts/
    └── spark-shell.ps1        Starts a local PySpark shell in the Glue 5.0 container
```

---

## Running it

### Local prototype (pandas)
```bash
python -m venv .venv && .venv\Scripts\activate      # Windows
pip install -r requirements.txt
python pipeline/generate_sample_data.py              # writes data/raw/
python pipeline/validate.py                          # runs normalization + all checks
```

### Local Spark development (official AWS Glue 5.0 image)
```bash
docker pull public.ecr.aws/glue/aws-glue-libs:5
.\scripts\spark-shell.ps1                            # PySpark shell with the repo mounted
```

Run the normalize job locally, exactly as Glue runs it:
```bash
docker run -it --rm -v "${PWD}:/home/hadoop/workspace" --workdir /home/hadoop/workspace \
  public.ecr.aws/glue/aws-glue-libs:5 \
  spark-submit glue_jobs/normalize.py --RAW_PATH data/raw --OUTPUT_PATH data/processed
```

### Deploy to AWS
```bash
cd infra
python -m venv .venv && .venv\Scripts\activate
pip install -r requirements.txt
cdk bootstrap        # once per account/region
cdk deploy           # prints bucket, function and Glue job names as stack outputs
```

Backfill history and test ingestion:
```bash
aws s3 sync data/raw s3://<RawBucketOutput>/
aws lambda invoke --function-name <IngestFunctionName> --payload fileb://event.json out.json
```

Run the normalize job in AWS and check its status:
```bash
aws glue start-job-run --job-name <NormalizeJobName>
aws glue get-job-runs --job-name <NormalizeJobName> --max-items 1 --query "JobRuns[0].JobRunState"
```

Query the results: open the Athena query editor, select the `ad-pipeline` workgroup and the `ad_pipeline` database, and run the query in [Querying with Athena](#querying-with-athena).

Tear everything down (buckets are emptied automatically):
```bash
cdk destroy
```

---

## Design decisions

- **Grain first.** The table's grain was defined before any code, which makes the duplicate check a one-line rule.
- **Validate before modeling.** Data quality checks run before data reaches reporting, so problems are caught upstream, not by clients.
- **Least privilege.** The ingest Lambda can only write to the raw bucket. The Glue job's role can read raw, read and write processed, and read its own script, with no access to the reports bucket.
- **Idempotent ingestion.** Deterministic S3 keys mean any day can be safely re-run.
- **PySpark on Glue 5.0.** The sample data is small, and pandas would handle it, but the pipeline is built so it scales without a rewrite. Compute is kept to Glue's smallest worker configuration to control cost. Glue Python shell was considered and set aside because AWS is steering users away from it.
- **Prototype, then productionize.** Logic was proven in pandas, then ported to PySpark, and the Spark version was verified to match the prototype's totals to the cent.
- **Reconcile every environment.** The first cloud run returned 4,049 rows against 4,005 locally. A size-only comparison of the raw bucket against the local copy traced the 44 extra rows to one day ingested by the Lambda in AWS only. After syncing, both environments produce identical output, and Athena's totals over the cloud output match the local Spark totals to the cent.
- **Partition projection over a crawler.** A crawler would add cost and runs, infer types on its own, and leave new days invisible until its next run. Projection keeps the schema explicit in code and makes new partitions available immediately.
- **Disposable infrastructure.** Buckets are set to delete with the stack, so the full environment can be torn down and rebuilt with one command. In production, data buckets would be retained.