# ELT — AdventureWorks Sales Star Schema with dbt, Snowflake, and Airflow

AdventureWorks sales data loaded raw into Snowflake, then transformed in SQL with dbt. Staging cleans and dedupes. Snapshots keep product history with SCD Type 2. Marts rebuild the same star schema as week 5. Airflow runs the extract/load, the dbt jobs, and the tests.

Week 5 was ETL: Python cleaned the data, then wrote the star. This project is ELT: Python only extracts and loads raw tables. Cleaning, keys, SCD2, and tests happen inside the warehouse.

## Architecture

```mermaid
flowchart LR
  src["AdventureWorks<br/>production.product<br/>sales.customer<br/>sales.salesorderheader<br/>sales.salesorderdetail"]
  load["main.py<br/>extract and load raw"]
  raw["Snowflake ELT.RAW<br/>products, customers<br/>orders_headers, orders_details"]
  stg["dbt staging<br/>stg_products<br/>stg_customers<br/>stg_orders"]
  snap["dbt snapshot<br/>products_snapshot"]
  marts["dbt marts<br/>dim_product, dim_customer<br/>dim_date, fact_sales"]
  af["Airflow"]

  src --> load --> raw --> stg
  stg --> snap --> marts
  stg --> marts
  af -->|"extract_load_dag"| load
  af -->|"transform_dag"| stg
  af -->|"full_elt_dag"| load
```

Snowflake schemas in database `ELT`:

| Schema | Who writes it | Contents |
|---|---|---|
| `RAW` | `main.py` | Source-shaped copies of the four AdventureWorks tables |
| `STAGING` | dbt | Cleaned `stg_*` tables. Default schema from `profiles.yml` |
| `SNAPSHOTS` | dbt snapshot | `products_snapshot` history |
| `MARTS` | dbt | `dim_product`, `dim_customer`, `dim_date`, `fact_sales` |

`generate_schema_name` uses the custom schema name as-is, so `+schema: marts` builds `MARTS`, not `STAGING_MARTS`.

## Model

**Grain of `fact_sales`:** one row per sales order line (`sales_order_id` + `sales_order_detail_id`).

| Table | Role |
|---|---|
| `RAW.PRODUCTS` | Raw products (`productid`, `name`, `productnumber`, `color`, `modifieddate`) |
| `RAW.CUSTOMERS` | Raw customers (`customerid`, `personid`, `storeid`, `territoryid`) |
| `RAW.ORDERS_HEADERS` | Raw order headers (`salesorderid`, `orderdate`, `customerid`) |
| `RAW.ORDERS_DETAILS` | Raw order lines (`salesorderid`, `salesorderdetailid`, `productid`, `orderqty`, `unitprice`) |
| `stg_products` | Renamed product columns. Required `product_id` and `product_number`. Null `name` / `color` filled with `Unknown`. Deduped on `product_id` |
| `stg_customers` | Renamed customer columns. Required `customer_id`. `person_id` and `store_id` may be null. Deduped on `customer_id` |
| `stg_orders` | Header joined to detail. Required keys and measures. Deduped on `sales_order_id` + `sales_order_detail_id` |
| `products_snapshot` | SCD2 history for products. Check strategy on `name`, `product_number`, `color` |
| `dim_product` | One row per product version. `product_key` surrogate, `product_id` natural, `valid_from` / `valid_to` from the snapshot |
| `dim_customer` | Current customers. `customer_key` surrogate, `customer_id` natural |
| `dim_date` | Distinct order dates (`date_key`, `full_date`, `day`, `month`, `year`) |
| `fact_sales` | Measures plus FKs to the three dimensions. Order ids stay on the fact as degenerate keys |

**Key strategy:** warehouse surrogate keys from `row_number()`. The fact stores `product_key`, `customer_key`, and `date_key`, not AdventureWorks ids as foreign keys. `fact_sales` joins `dim_product` on `product_id` and on the order date falling inside `[valid_from, valid_to)`.

**Why SCD2 is only on product:** name, product number, and color change, and a later question ("what was this product called when the order was placed?") needs the version that was valid on the order date. Customers and dates are rebuilt from the latest staging tables.

The first product version starts at `1900-01-01`, so orders placed before the first snapshot run still match a product row.

## Pipelines

1. **Extract and load** (`main.py`) — read the four AdventureWorks tables from local PostgreSQL → write them to Snowflake `RAW` with `pandas.to_sql(..., if_exists="replace")`. No cleaning, renaming, or joins on this step.
2. **Staging** (`dbt run --select staging`) — rename columns, drop rows missing required fields, fill optional product fields, dedupe.
3. **Snapshot** (`dbt snapshot`) — compare current `stg_products` to `products_snapshot`. Unchanged products stay. Changed `name`, `product_number`, or `color` close the old row (`dbt_valid_to`) and insert a new current row.
4. **Marts** (`dbt run --select marts`) — rebuild `dim_customer`, `dim_date`, `dim_product`, and `fact_sales`.
5. **Tests** (`dbt test`) — `unique` and `not_null` checks on staging and mart columns listed in the YAML files.

SCD Type 1 overwrites a row in place and drops history. SCD Type 2 keeps every version. This project uses Type 2 for products, via `dbt snapshot` instead of the week 5 Python CDC job.

A raw reload replaces `RAW` tables. It does not by itself close snapshot rows. Run staging, then snapshot, then marts after each load so history and the star stay in sync.

### Staging quality

Same rules as week 5, written as SQL instead of `helpers.py`.

| Model | Rules |
|---|---|
| `stg_products` | Required `product_id`, `product_number`. Fill null `name` and `color` with `Unknown`. Dedupe on `product_id` |
| `stg_customers` | Required `customer_id`. `person_id` and `store_id` may be null. Dedupe on `customer_id` |
| `stg_orders` | Required `sales_order_id`, `sales_order_detail_id`, `customer_id`, `order_date`, `product_id`, `order_qty`, `unit_price`. Dedupe on `sales_order_id` + `sales_order_detail_id`, keep the latest `order_date` |

## Validation

`dbt test` is the post-pipeline check. A failed test fails the Airflow `run_tests` task.

Staging (`elt/models/staging/models.yml`):

- `stg_customers.customer_id` unique and not null
- `stg_products.product_id` unique and not null; `name`, `product_number`, `color` not null
- `stg_orders.sales_order_detail_id` unique and not null; other keys, measures, and `order_date` not null

Marts (`elt/models/marts/models.yml`):

- Surrogate keys unique and not null
- `dim_customer.customer_id` unique and not null
- `dim_date.full_date` unique and not null
- Fact measures and dimension foreign keys not null

```bash
cd elt
dbt test
```

## DAGs

| DAG | Schedule | Tasks |
|---|---|---|
| `extract_load_dag` | Manual (`schedule=None`) | `run_extract_load` |
| `transform_dag` | Manual (`schedule=None`) | `run_staging_transformation` → `run_products_snapshot` → `run_marts_transformation` → `run_tests` |
| `full_elt_dag` | Manual (`schedule=None`) | extract/load → staging → snapshot → marts → tests |

All three DAGs use `catchup=False`, `retries=2`, and `start_date` of 2026-12-21. Each task is a `BashOperator` that calls this project's virtualenv.

The bash commands `cd` to an absolute path on this machine (`/Users/dayyanahmad/ELT`). Change that path in `dags/extract_load_dag.py`, `dags/transform_dag.py`, and `dags/full_elt_dag.py` if the project lives somewhere else. Each task is its own shell, so every command includes its own `cd`.

Airflow on this machine reads DAGs from `/Users/dayyanahmad/ELT/dags` (`dags_folder` in `~/airflow/airflow.cfg`).

## Design decisions

- **Load raw first.** `RAW` keeps AdventureWorks names and nulls. Staging is the first place that renames or fills values. That is the ELT split: Python lands data, SQL transforms it.
- **Header and detail stay separate in raw.** `stg_orders` is the first join. Raw stays a copy of the source.
- **Star schema, one fact.** Same question as week 5: sales by product, customer, and date. One fact at order-line grain is enough.
- **Surrogate keys from `row_number()`.** dbt builds tables with `CREATE TABLE AS SELECT`, so week 5 `IDENTITY` columns are not the default here. `order by` the natural key keeps the numbers stable when the input set is unchanged.
- **Snapshots instead of a watermark CDC script.** Week 5 used `modifieddate > watermark` and Python SCD2. Here `dbt snapshot` with `strategy: check` watches `name`, `product_number`, and `color`. A change that does not touch those columns does not create a new version.
- **Fact looks up the product version valid on the order date.** Week 5 CDC left old fact rows pointing at the `product_key` that was current when they were loaded. This fact is rebuilt in full and joins `dim_product` on the validity window, so each line gets the version that covers `order_date`.
- **Date dimension from the facts.** `dim_date` is the distinct `order_date` values on staged orders, not a pre-built calendar.
- **Tests instead of `check_*.py`.** Week 5 asserted non-empty tables and a watermark row. dbt tests assert uniqueness and non-null keys on staging and marts.
- **Airflow still orchestrates.** Same idea as week 5: a DAG runs the load, then the transform, then the checks. The transform steps are dbt commands instead of Python scripts.

## Setup

Python 3.13. Local PostgreSQL with the AdventureWorks sample database already loaded (`production` and `sales` schemas). A Snowflake account with warehouse `elt_wh` and database `elt`.

```bash
cd /Users/dayyanahmad/ELT
python3.13 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
cp .env.example .env   # edit Snowflake credentials
```

`.env.example` expects:

```text
DB_HOST=localhost
DB_PORT=5432
DB_USER=postgres
DB_PASSWORD=postgres
SOURCE_DB=Adventureworks
TARGET_DB=elt

SNOWFLAKE_ACCOUNT=your_account_identifier
SNOWFLAKE_USER=your_snowflake_user
SNOWFLAKE_PASSWORD=your_snowflake_password
SNOWFLAKE_ROLE=ACCOUNTADMIN
SNOWFLAKE_WAREHOUSE=elt_wh
SNOWFLAKE_DATABASE=elt
SNOWFLAKE_SCHEMA=RAW
```

`main.py` reads `.env`. dbt does **not**. dbt reads `~/.dbt/profiles.yml`. The profile name is `elt`, matching `profile: 'elt'` in `elt/dbt_project.yml`.

```yaml
elt:
  outputs:
    snowflake:
      type: snowflake
      account: your_account_identifier
      user: your_snowflake_user
      password: your_snowflake_password
      role: ACCOUNTADMIN
      warehouse: elt_wh
      database: elt
      schema: staging
      threads: 4
  target: snowflake
```

Create the Snowflake database, warehouse, and `RAW` schema once:

```sql
CREATE WAREHOUSE IF NOT EXISTS elt_wh;
CREATE DATABASE IF NOT EXISTS elt;
CREATE SCHEMA IF NOT EXISTS elt.raw;
```

Check both connections before the first run:

```bash
cd /Users/dayyanahmad/ELT/elt
dbt debug --target snowflake
```

Point Airflow at this project's `dags/` folder. On this machine that is already `/Users/dayyanahmad/ELT/dags`.

## Run

Load raw data before the first dbt run. Staging sources read `RAW`, so an empty schema fails the transform.

### Scripts directly

```bash
cd /Users/dayyanahmad/ELT
source .venv/bin/activate

python main.py

cd elt
dbt run --select staging
dbt snapshot
dbt run --select marts
dbt test
```

### Via Airflow

From a shell where Airflow is installed and `AIRFLOW_HOME` points at the Airflow directory:

```bash
airflow standalone
```

Open the UI, then trigger `full_elt_dag`. Use `extract_load_dag` or `transform_dag` when only one half of the pipeline needs to run. Load first, then transform.

## Test SCD Type 2

In `Adventureworks`, change a product attribute:

```sql
UPDATE production.product
SET name = name || ' (v2)',
    modifieddate = NOW()
WHERE productid = 1;
```

Reload and rebuild:

```bash
python main.py
cd elt
dbt run --select staging
dbt snapshot
dbt run --select marts
dbt test
```

In Snowflake, expect two `dim_product` rows for that product. The older row has a `valid_to`. The newer row has `valid_to` null.

```sql
SELECT product_key, product_id, name, product_number, color, valid_from, valid_to
FROM elt.marts.dim_product
WHERE product_id = 1
ORDER BY valid_from;
```

Fact rows keep the `product_key` whose validity window covers `order_date`.

## Project layout

```text
main.py                      Extract from AdventureWorks, load Snowflake RAW
db.py                        Env vars and extract helper
dags/
  extract_load_dag.py        Manual DAG: raw load only
  transform_dag.py           Manual DAG: staging, snapshot, marts, tests
  full_elt_dag.py            Manual DAG: full ELT path
elt/
  dbt_project.yml            dbt project, schema, and materialization config
  models/staging/            Sources, staging models, staging tests
  models/marts/              Dimensions, fact, mart tests
  snapshots/products_snapshot.sql
  macros/generate_schema_name.sql
requirements.txt             Runtime dependencies
.env                         Local secrets (not committed)
.env.example                 Template for env vars
```

## Limits

- The raw load is a full replace. There is no incremental extract from AdventureWorks.
- Snapshots detect changes in `name`, `product_number`, and `color` only. A change to `modifieddate` alone does not create a new version.
- Source deletes are not detected. A product that disappears from AdventureWorks stays in the snapshot until the snapshot table is rebuilt.
- `dim_date` only contains dates that appear on staged orders.
- `dbt test` covers uniqueness and non-null keys. It does not check measure ranges or whether each `product_id` has exactly one current version.
- DAG bash commands are pinned to `/Users/dayyanahmad/ELT`. Another machine needs those paths updated.
- `.env` and `~/.dbt/profiles.yml` both hold credentials. Neither file belongs in git.
