# lakehouse-reference

[![ci](https://github.com/andrew-myers-collab/lakehouse-reference/actions/workflows/ci.yml/badge.svg)](https://github.com/andrew-myers-collab/lakehouse-reference/actions/workflows/ci.yml)

A small team often wants a lakehouse on Azure Databricks with Unity Catalog,
but most examples are either a click-through tutorial or a large enterprise
landing zone. This repository is a reference design between those two: one
storage account, one access connector, one workspace, one catalog with
bronze, silver and gold schemas, a serverless pipeline deployed with a
Databricks Asset Bundle, and grants for two groups. The business rules live
in plain Python functions, so you can test them on a laptop without Spark.

**Not deployed.** The GitHub Actions workflow runs `terraform init -backend=false` and
`terraform validate` on each push, so the Terraform is checked for syntax and provider schema. It has
not run `plan` or `apply`. The bundle has not run `databricks bundle validate` or `deploy`. No live
Azure subscription or Databricks workspace was used. Treat the infrastructure code as a reviewed
starting point, not as deployed code.

All data in this repository is synthetic. Every customer, SKU and order ID is fake.

## Quick start (30 seconds)

Needs Python 3.10 or later. No packages to install.

```
py -3 demo.py                                  # generate data, run both parts, write out/
py -3 -m unittest discover -s tests -v         # 138 tests
```

On macOS or Linux, use `python3` in place of `py -3`.

## Sample output

Part 1, the single-batch run:

```
bronze    514 records  (written to sample_data\orders.jsonl)
rejects    15 records
            4  bad order_ts
            2  bad unit_price
            1  missing order_id
            5  quantity not positive
            3  unknown status
dupes      14 records collapsed (latest ingest wins)
silver    485 orders

gold.daily_revenue (CANCELLED and RETURNED excluded)
  order_date   orders  units     revenue
  2026-01-01       22    262    6,160.00
  2026-01-02       32    363   10,263.75
  ...
  2026-01-14       28    290    8,041.25
  TOTAL           367   3855  104,486.25

gold.customer_summary (top 3)
  CUST-ACME-DIST           52 orders    15,458.75
  CUST-DEMO-WEST           49 orders    15,280.00
  CUST-SAMPLE-LAB          50 orders    13,427.50
```

Part 2, the same data through the contract, expectations, incremental merge,
customer dimension and run summary (abridged):

```
contract orders.v1 on bronze after batch2: 559 checked, 21 invalid (3.8%), breached at 10%: no
     1  $.promo_code additionalProperties
     7  $.status enum
  ...
quality expectations, batch2 (batch1 had 0 quarantined)
  expectation             action  failed  pass rate
  amount_not_negative     fail         0    100.00%
  amount_matches_price    fail         0    100.00%
  order_not_after_ingest  drop         1     97.73%
  quantity_within_limit   drop         1     97.73%
  quantity_typical        warn         2     95.45%
  input 44, kept 42, quarantined 2
  SQL form run in sqlite on 44 batch2 rows: agrees with the Python form

incremental merge (late = order_ts more than 3 days behind the newest order_ts in silver)
  batch1         ingest watermark 2026-01-15T00:00:00Z  new 514  ins 485  upd   0  stale   0  late  0
  batch2         ingest watermark 2026-01-20T00:00:00Z  new  45  ins  22  upd  20  stale   0  late 25
  replay batch2  ingest watermark 2026-01-20T00:00:00Z  new   0  ins   0  upd   0  stale   0  late  0
  full replay    ingest watermark 2026-01-20T00:00:00Z  new 559  ins   0  upd   0  stale  21  late  0

gold.dim_customer (type 2): 11 rows, 9 current
  sk  2  CUST-DEMO-EAST  EAST  2026-01-01 .. 2026-01-20
  sk 10  CUST-DEMO-EAST  NORTH 2026-01-20 .. open

run summary (row counts per layer)
  batch            bronze    new reject   quar  merge    ins    upd  stale   late silver
  batch1              514    514     15      0    499    485      0      0      0    485
  batch2              559     45      1      2     42     22     20      0     25    507
  replay batch2       559      0      0      0      0      0      0      0      0    507
  full replay         559    559     16      2    541      0      0     21      0    507
  reconciliation: 40/40 checks ok

reports written to out\: run_summary.json, quality_report.json, quarantine.jsonl, dim_customer.json, lineage.mmd
reopened days written to out
eopened_days.json: batch1 0, batch2 10, replay batch2 0, full replay 0
freshness at 2026-01-21T12:00:00Z (limit 48 h): bronze 36.0 h ok, silver 36.0 h ok
freshness at 2026-01-25T00:00:00Z (limit 48 h): bronze 120.0 h STALE, silver 120.0 h STALE
schema drift, orders.jsonl -> orders_batch2.jsonl: added    promo_code; changed  order_ts: string -> timestamp
```

## Layout

| Path | What it is |
|------|------------|
| `src/lakehouse/transforms.py` | Pure Python rules for bronze, silver and gold |
| `src/lakehouse/generate_orders.py` | Seeded generator for synthetic orders, a second late batch, and customer snapshots |
| `src/lakehouse/contract.py` | JSON Schema subset validator for the producer contract |
| `src/lakehouse/quality.py` | Expectations (warn, drop, fail), quarantine and quality report |
| `src/lakehouse/incremental.py` | Watermark, idempotent merge, stale and late-arrival rules |
| `src/lakehouse/scd2.py` | Type 2 customer dimension |
| `src/lakehouse/lineage.py` | Dataset definitions and the Mermaid lineage generator |
| `src/lakehouse/run_summary.py` | Per-layer row counts and reconciliation checks |
| `src/lakehouse/schema_drift.py` | Schema drift report between two JSON Lines files |
| `src/lakehouse/freshness.py` | Freshness check: lag of the newest row against a limit |
| `src/lakehouse/contract_diff.py` | Compare two contract versions and flag breaking changes |
| `contracts/orders.schema.json` | The order data contract, version 1 |
| `contracts/orders.v2.schema.json` | Version 2: adds an optional `promo_code` |
| `docs/lineage.md` | Generated lineage diagram |
| `src/pipelines/orders_pipeline.py` | Lakeflow Declarative Pipeline that calls the same rules |
| `databricks.yml`, `resources/` | Asset Bundle: serverless pipeline plus a paused daily job |
| `terraform/` | Resource group, ADLS Gen2, access connector, workspace, Unity Catalog objects, grants, optional NCC |
| `docs/architecture.md` | Mermaid diagram, table list and grant matrix |
| `docs/serverless-firewalled-storage.md` | Why serverless gets a 403 on firewalled storage, and the NCC fix |
| `tests/` | `unittest` tests for every module and the pipeline file |
| `tests/stubs/` | Fake `dlt` and `pyspark` modules for the pipeline wiring test |
| `demo.py` | One-command local run with row reconciliation; part 2 writes reports to `out/` |

## Features

All features use the pure Python rules in `src/lakehouse` and run in `py -3 demo.py` (part 2)
where the demo applies. The pipeline in `src/pipelines/orders_pipeline.py` calls the same
rules. Only the pure Python is tested; Spark changes are marked "not tested".

### Data contract

`contracts/orders.schema.json` is a JSON Schema (draft 2020-12 subset) for
the raw order payload. `contract.load` refuses any keyword it does not
support, so a contract never passes by accident. `contract.check_batch`
returns counts per rule and a `breached` flag against a violation-rate
limit; the caller decides to stop. The demo runs it in report mode with a
10% limit. In the pipeline, `bronze.orders_contract_violations` reads the
raw JSON lines (bronze keeps every value as a string, so it cannot check
JSON types) and stores the errors per line.

### Quality expectations, quarantine and report

`quality.EXPECTATIONS` holds each rule twice: SQL for the pipeline
decorators and a Python predicate for local runs. `warn` keeps the row,
`drop` sends it to the quarantine list with the names it broke, and `fail`
raises `ExpectationFailed` with the report attached. The report gives
failures and pass rate per rule. The demo writes `out/quality_report.json`
and `out/quarantine.jsonl`. The pipeline uses `expect_all`,
`expect_all_or_drop` and `expect_all_or_fail` on the `orders_clean` view and
fills `silver.orders_quarantine` with `quality.failed_expectations`.

### Incremental merge with watermark and late arrivals

`incremental.select_new` takes only bronze rows ingested after the stored
watermark. `incremental.merge` upserts by `order_id`. A row with an older
`ingested_at` than the stored row is skipped as stale, so a replay cannot
move data back. Late rows (order_ts more than 3 days behind the newest
order_ts already in silver) are merged, not dropped, and their dates are
reported as reopened gold days. The demo runs four passes: batch 1, batch 2,
a replay of batch 2 (nothing new), and a full replay with the watermark reset
(nothing changes, 21 stale rows skipped). A first load into an empty target
gives exactly the `transforms.to_silver` result. In the pipeline,
`silver.orders` is an auto CDC flow on the same key and sequence column, and
`silver.orders_late` uses `incremental.is_late`.

### Type 2 customer dimension

`scd2.apply_snapshot` compares a customer snapshot with the current rows.
New keys insert. A change to `name`, `region` or `tier` closes the old row
and opens a new one. Equal rows do nothing, so a replay is a no-op. A
snapshot older than the latest change raises. Keys missing from a snapshot
stay open unless `close_missing=True`. `scd2.as_of` returns the row valid on
a date. The pipeline builds `gold.dim_customer` one customer at a time with
`scd2.build_history`; a test shows this gives the same rows as the
whole-table build.

### Lineage diagram

`lineage.TRANSFORMS` lists each pipeline dataset with its inputs, rule and
comment. The pipeline takes names and comments from `lineage.table_args`.
One test parses the pipeline file and fails if its reads differ from the
definitions. Another fails if [docs/lineage.md](docs/lineage.md) is stale.
Regenerate it with `cd src && py -3 -m lakehouse.lineage --out ../docs/lineage.md`.

### Run summary with reconciliation

`run_summary.layer_counts` collects counts for one batch, and
`run_summary.reconcile` turns them into ten checks, for example
`new = rejects + quality input`, `silver after = before + inserted` and
`gold daily revenue = silver revenue`. The demo prints one line per pass,
stops if any check fails, and writes `out/run_summary.json`.

### Deterministic dedupe tie-break

`transforms.dedupe_latest(rows, key, order_by, tie_break=("source_file",))`
sorts by `order_by`, then by the tie-break fields, and the last row wins. A
missing field counts as empty. With no ties the result is the same as
before. `to_silver` passes the bronze `_source_file` for the tie-break and
removes it from the silver row. In the pipeline, the auto CDC flow in
`silver.orders` sequences by the struct `(ingested_at, source_file)` and
drops `source_file` from the target. The Spark change is not tested; the
Python function is.

### More contract keywords

`contract.load` now accepts `$defs`, local `$ref` (only `#/$defs/name`),
`items`, `minItems`, `maxItems`, nested `properties` and `required`, and
`oneOf` (exactly one branch must match). Error paths look like
`$.a.b[2].n`. A `$ref` cycle, an unknown `$ref`, or a schema nested deeper
than 16 levels raises `ContractError` at load. Unknown keywords still raise.
`orders.schema.json` gives the same demo counts as before.

### SQL form of each expectation, run in sqlite

`quality.sql_failures(rows, action)` runs `quality.sql_rules(action)` in an
in-memory `sqlite3` database and returns the failed rule names per row. Tests
compare it with the Python predicates for every demo row (batch 1 and batch
2) and for boundary values. A small dictionary, `SQLITE_FUNCTIONS`, maps
Spark function names to sqlite names; a rule that calls an unlisted function
raises. Money is stored as integer cents. A NULL result counts as a pass, as
in the Python form; Spark counts it as a failure, but the pipeline never has
a NULL `ingested_at`. sqlite is not Spark, so this checks the logic of each
rule, not Spark SQL syntax.

### Gold aggregation spec

`transforms.gold_spec()` returns the group keys and aggregates of
`gold.daily_revenue` and `gold.customer_summary` as data. The pipeline builds
its `groupBy(...).agg(...)` from it. Tests evaluate the same spec in plain
Python and compare the result with `daily_revenue` and `customer_summary`,
and parse the pipeline file to check that it reads the spec. The Spark
execution is not tested.

### Schema drift report

From `src`, run `py -3 -m lakehouse.schema_drift OLD.jsonl NEW.jsonl`. It prints
`added`, `removed` and `changed` fields. The exit code is 1 for a removed or
type-changed field, 2 for an unreadable file, and 0 otherwise. The type of a
field comes from its values: `int`, `decimal`, `string`, `timestamp` or `null`.
A string like `"25.00"` is a decimal, and an ISO 8601 string is a timestamp. A
string of digits only stays a string. Nulls are ignored, so a field that is
only null never counts as a change. `int` with `decimal` is `decimal`; any
other mix is `string`. On the demo data, `orders.jsonl` to `orders_batch2.jsonl`
shows `added promo_code` and `changed order_ts: string -> timestamp`. The
second line appears because batch 1 holds four unparseable `order_ts` values,
so its type is `string`. The demo prints this result. Local only; the pipeline
does not call it.

### Freshness check

`freshness.check(rows, now, max_lag_hours, field="_ingested_at")` returns the
newest timestamp, the lag in hours and `ok`. A lag equal to the limit is ok. A
table with no usable timestamp is not ok. A timestamp in the future gives a
lag of zero. `run_summary.layer_counts(..., now=...)` adds a `freshness` entry,
and `reconcile` then adds the checks `freshness bronze` and `freshness silver`.
Without `now`, the ten checks stay and the output has no new keys. The demo
does not pass `now` to the run summary, so its count stays at 40 checks. It
prints two separate freshness lines instead, one fresh and one stale.

### Reopened days report

`incremental.reopened_days(merge_stats)` returns the sorted, unique order dates
that gold must rebuild because late rows changed them. Demo part 2 writes
`out/reopened_days.json` with one list per run. Batch 2 reopens 10 days. The
first load and both replays reopen none. This is the same list the demo
already prints, as a file that a downstream job can read.

### Static infrastructure checks

`tests/test_infra_static.py` reads the `.tf` and `.yml` files as text and
checks six things: the storage firewall default is `Deny`, shared keys are
off, every schema has a `databricks_grants` block, the bundle job is paused,
no file holds a secret-like string, and the secret scanner catches planted
samples. These are regular expressions on text, not a parser. They do not
replace `terraform validate`, which runs only in CI. No `plan` or `apply` ran.

### Contract versions

`contracts/orders.v2.schema.json` adds one optional property, `promo_code`.
`cd src && py -3 -m lakehouse.contract_diff ../contracts/orders.schema.json ../contracts/orders.v2.schema.json`
lists each change as `compatible` or `breaking` and exits 1 when any change
is breaking. Compatible: add an optional property, widen an enum, make a
property optional. Breaking: remove a property, add a required property,
make an optional property required, narrow an enum (including adding an enum
where there was none), or change a type. Nested properties, `items` and
local `$ref` are compared by path, for example `$.address.zip`. Exit 2 means
a file cannot be read or is not a usable contract. The demo prints the
v1 to v2 result.

### SCD2 checks and reopen

`scd2.check(dim)` returns `(key, rule, message)` problems: `overlap` (a row
starts before the previous row ends, or follows an open row), `gap` (a
row starts after the previous row ends) and `open` (more than one open row
for a key, or `is_current` disagrees with `valid_to`). The demo asserts that
`gold.dim_customer` has none.
`apply_snapshot(..., reopen=True)` handles a key that returns after
`close_missing=True` closed it. If its tracked values are unchanged, its last
row opens again (stat `reopened`) and no gap appears. If they changed, the key
gets a new row at the snapshot date and `check` reports the gap. The default
`reopen=False` keeps the old behavior, including the stats keys.

### Pipeline wiring test with stubs

`tests/stubs/` holds fake `dlt` and `pyspark` modules.
`tests/test_pipeline_wiring.py` imports `src/pipelines/orders_pipeline.py`
against them and records what it declares: every `lineage.TRANSFORMS`
dataset once, with the name and comment from `lineage.table_args`; the warn,
drop and fail expectations on `orders_clean`; and the auto CDC flow from
`orders_clean` to `silver.orders` on `incremental.KEYS`. The stubs run no
dataset function. This is not tested: execution on Databricks, and that the
real `dlt` API accepts these calls.

### Terraform variable validation

`location` accepts only a list of Azure regions. A new `storage_account_name`
variable (default empty, which keeps the name `st<prefix>lake`) accepts 3 to 24
lowercase letters or digits. Four outputs name the grant targets:
`grant_target_external_location`, `grant_target_catalog`,
`grant_target_schemas` and `grant_target_landing_volume`. Three static tests
read the text. `terraform validate` in GitHub Actions is the only real check.
Not verified: `plan` and `apply`, and `terraform validate` on this machine
(Terraform is not installed).

## Deploy outline (not tested)

1. `cd terraform`, copy `terraform.tfvars.example` to `terraform.tfvars`, fill in real values.
2. `terraform init`, then `terraform apply -target=azurerm_databricks_workspace.this`, then `terraform apply`.
3. Upload the generated files: `databricks fs cp sample_data/orders.jsonl dbfs:/Volumes/demo_lakehouse/bronze/landing/orders/`, and the `customers_*.jsonl` files to `.../landing/customers/`.
4. Set the workspace host in `databricks.yml`, then `databricks bundle deploy -t dev` and `databricks bundle run orders_pipeline -t dev`.

## Design notes

- **Rules in pure Python.** `clean_order`, `reject_reason`, `dedupe_latest`,
  `daily_revenue` and `customer_summary` use only the standard library. The
  pipeline wraps the row rules in Spark UDFs. The gold aggregations are
  repeated in Spark `groupBy` code. The tests cover the Python versions only.
- **Bronze keeps everything.** Auto Loader reads all fields as strings. Bad
  rows go to `bronze.orders_rejects` with a reason instead of being dropped silently.
- **Money is `Decimal`.** Prices round half up to cents. Revenue totals
  reconcile across both gold tables, and the demo asserts this.
- **One pipeline, three schemas.** Tables use `schema.table` names, which
  needs the default publishing mode for Unity Catalog pipelines.
- **Storage is closed by default.** The firewall is `Deny`, shared keys are
  off, and the access connector passes through a resource instance rule.
  Serverless needs an NCC; see the note in `docs/`.
- **Grants are authoritative.** `databricks_grants` replaces all grants on
  each object. Analysts see only `gold`.

## Limits

- Terraform and the bundle are not validated against a live workspace. Resource
  arguments follow the public provider documentation and can drift between versions.
- The design assumes the workspace is auto-assigned to a regional Unity Catalog metastore.
- No VNet injection, private link for the workspace front end, or customer-managed keys.
- The NCC private endpoint connections need manual approval on the storage account.
- Ties on `ingested_at` in the pipeline are broken by `source_file` in the auto CDC sequence. This is not tested in Spark. Rows with the same ingest time and the same file still tie.
- The Spark gold code runs from the tested spec, but the Spark execution itself is not tested.
- The SQL form of each expectation runs in sqlite, not Spark. It checks rule logic, not Spark SQL syntax.
- The contract validator supports a subset of JSON Schema: local `$ref` to `$defs` only, no `anyOf`, `allOf`, `not`, `patternProperties` or tuple `items`.
- `silver.orders` in the pipeline now uses `dlt.create_auto_cdc_flow`. The local merge models it; it does not test it.
- `silver.orders_late` uses a window with no partition, which runs on one task. Partitioning it by order date would change the result: a row would then see only the newest `order_ts` of its own day, so no row would ever be late. A correct fix needs a different design.
- `gold.dim_customer` needs pandas on the cluster (`applyInPandas`). Databricks runtimes include it.
- The demo keeps the silver target and the watermarks in memory. A real run keeps them in the table and the checkpoint.

- Schema drift reads the whole file into memory and infers the type from values, not from a declared schema. A field whose values mix types is `string`.
- The freshness check needs the caller to pass `now`. It does not read a clock.
- The static infrastructure checks match text patterns. A change in formatting can make them fail without a real problem.
- Contract diff compares properties, types, enums and required lists only. It ignores patterns, ranges, `additionalProperties` and `oneOf`.
- `reopen=True` does not backdate a returning key whose values changed, so `scd2.check` reports that gap.
- The pipeline wiring test checks declarations against fake modules. A real `dlt` version can still reject them.
- The new Terraform validation blocks and outputs are checked as text locally and by `terraform validate` in CI only.

## License

MIT. See `LICENSE`.
