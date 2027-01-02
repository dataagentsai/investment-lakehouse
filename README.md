# investment-lakehouse

A small, metadata-driven medallion pipeline for investment data on Databricks Free Edition with Unity Catalog. All data is made up.

```mermaid
flowchart LR
  S[Sources] --> D[Drop point<br/>volume] --> B[Bronze<br/>as received] --> V[Silver<br/>checked] --> G[Gold<br/>golden copy + star schema] --> O[SQL and files]
  V --> X[Exceptions]
  M[config/feeds.json] -.drives.-> B & V
```

| Folder | What is in it |
|---|---|
| `config/feeds.json` | One entry per feed: keys, rules, owner |
| `src/` | Sample data and the silver and gold logic |
| `notebooks/` | Six steps, run in order by one job |
| `sql/` | Queries, materialized views, governance, Postgres metadata store (not run) |
| `adf/` | Data Factory ingestion pipelines and schedule triggers per dataset group (design, not deployed) |
| `tests/` | Table-driven tests, no cluster needed |

## File formats

The drop point can receive CSV, JSON, Excel, Parquet and PDF (on Azure: an ADLS Gen2 container behind a Unity Catalog external volume). From bronze onwards everything is Delta in Unity Catalog managed tables. **This code runs CSV only**, from a managed volume.

## Run on Databricks

```bash
databricks auth login --profile free
databricks bundle deploy -p free
databricks bundle run daily -p free
databricks bundle run daily -p free --params day=2   # corrections arrive
```

## Test on a laptop

Needs Java, `pyspark==3.5.1` and `pytest`.

```bash
pytest -q
```

Yield and duration are textbook shortcuts for learning, not for trading.
