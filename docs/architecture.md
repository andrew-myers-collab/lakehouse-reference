# Architecture

```mermaid
flowchart LR
    subgraph Local["Local machine"]
        GEN["generate_orders.py<br/>synthetic JSONL"]
        TESTS["unittest<br/>pure Python transforms"]
    end

    subgraph Azure["Azure subscription (Terraform: main.tf)"]
        AC["Access connector<br/>system-assigned identity"]
        subgraph ST["ADLS Gen2 account (firewall: Deny)"]
            CONT[("container: lake<br/>catalog storage root")]
        end
        WS["Databricks workspace<br/>premium SKU"]
    end

    subgraph UC["Unity Catalog (Terraform: unity_catalog.tf)"]
        CRED["Storage credential"] --> EXT["External location<br/>abfss://lake@..."]
        EXT --> CAT["Catalog demo_lakehouse"]
        CAT --> VOL["bronze.landing volume"]
        CAT --> B["bronze schema"]
        CAT --> S["silver schema"]
        CAT --> G["gold schema"]
    end

    subgraph DAB["Asset Bundle (databricks.yml)"]
        JOB["Job: daily refresh"] --> PIPE["Serverless pipeline<br/>orders_pipeline.py"]
    end

    subgraph SL["Databricks serverless plane"]
        NCC["Network connectivity config<br/>private endpoint rules"]
    end

    GEN -- "upload files" --> VOL
    AC -- "Storage Blob Data Contributor" --> CONT
    AC -. "resource instance rule" .-> ST
    CRED -- "uses" --> AC
    PIPE -- "Auto Loader" --> VOL
    PIPE -- "bronze.orders<br/>bronze.orders_rejects" --> B
    PIPE -- "silver.orders" --> S
    PIPE -- "gold.daily_revenue<br/>gold.customer_summary" --> G
    PIPE -. "runs on" .-> SL
    NCC -. "private endpoint (dfs, blob)" .-> ST
    WS --- UC
    TESTS -. "same rules as" .-> PIPE
```

## Layers

| Layer  | Table                       | Rule                                                     |
|--------|-----------------------------|----------------------------------------------------------|
| bronze | `bronze.orders`             | Raw JSON as strings, plus `_source_file`, `_ingested_at` |
| bronze | `bronze.orders_rejects`     | Rows that fail `transforms.reject_reason`, with reason   |
| silver | `silver.orders`             | `transforms.clean_order`, one row per `order_id`, latest ingest wins |
| gold   | `gold.daily_revenue`        | `transforms.daily_revenue`; CANCELLED and RETURNED excluded |
| gold   | `gold.customer_summary`     | `transforms.customer_summary`                           |

## Grants

| Principal            | Catalog                    | bronze / silver                     | gold                | Landing volume   |
|----------------------|----------------------------|-------------------------------------|---------------------|------------------|
| `demo-data-engineers` | USE_CATALOG, CREATE_SCHEMA | USE_SCHEMA, CREATE_*, SELECT, MODIFY | same                | READ/WRITE_VOLUME |
| `demo-data-analysts`  | USE_CATALOG                | none                                | USE_SCHEMA, SELECT  | none             |
