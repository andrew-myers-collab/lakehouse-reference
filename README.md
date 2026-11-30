# lakehouse-reference

A small team often wants a lakehouse on Azure Databricks with Unity Catalog,
but most examples are either a click-through tutorial or a large enterprise
landing zone. This repository is a reference design between those two: one
storage account, one access connector, one workspace, one catalog with
bronze, silver and gold schemas, a serverless pipeline deployed with a
Databricks Asset Bundle, and grants for two groups. The business rules live
in plain Python functions, so you can test them on a laptop without Spark.

**Not deployed. Not validated.** The Terraform has not run `init`, `validate`
or `plan`, and the bundle has not run `databricks bundle validate` or
`deploy`. No live Azure subscription or Databricks workspace was used. Treat
the infrastructure code as a reviewed starting point, not as tested code.

All data in this repository is synthetic. Every customer, SKU and order ID is fake.

## Quick start (30 seconds)

Needs Python 3.10 or later. No packages to install.

```
py -3 demo.py                                  # generate data, run bronze -> silver -> gold
py -3 -m unittest discover -s tests -v         # 19 tests
```

On macOS or Linux, use `python3` in place of `py -3`.

## Sample output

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

## Layout

| Path | What it is |
|------|------------|
| `src/lakehouse/transforms.py` | Pure Python rules for bronze, silver and gold |
| `src/lakehouse/generate_orders.py` | Seeded generator for synthetic orders, with dirty rows and duplicates |
| `src/pipelines/orders_pipeline.py` | Lakeflow Declarative Pipeline that calls the same rules |
| `databricks.yml`, `resources/` | Asset Bundle: serverless pipeline plus a paused daily job |
| `terraform/` | Resource group, ADLS Gen2, access connector, workspace, Unity Catalog objects, grants, optional NCC |
| `docs/architecture.md` | Mermaid diagram, table list and grant matrix |
| `docs/serverless-firewalled-storage.md` | Why serverless gets a 403 on firewalled storage, and the NCC fix |
| `tests/` | `unittest` tests for the transforms and the generator |
| `demo.py` | One-command local run with row reconciliation |

## Deploy outline (not tested)

1. `cd terraform`, copy `terraform.tfvars.example` to `terraform.tfvars`, fill in real values.
2. `terraform init`, then `terraform apply -target=azurerm_databricks_workspace.this`, then `terraform apply`.
3. Upload the generated files: `databricks fs cp sample_data/orders.jsonl dbfs:/Volumes/demo_lakehouse/bronze/landing/orders/`.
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
- In Spark, ties on `_ingested_at` during dedupe are not ordered. The local function keeps the last row.
- The Spark gold code is not tested. Only the pure Python rules are.

## License

MIT. See `LICENSE`.
