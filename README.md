# Olist Data Platform — Brazilian E-Commerce Sales Analytics

**What this demonstrates:** designing and building a data warehouse from *raw* data on Microsoft Fabric — end to end — with a focus on correct dimensional modeling and data-quality validation. 👉 See **[Key Design Decisions](#key-design-decisions)** for the reasoning behind each modeling choice.

An end-to-end data analytics platform built on Microsoft Fabric, implementing a **Fact Constellation (Galaxy Schema)** from Brazilian e-commerce data (Olist) using a Medallion architecture (Bronze / Silver / Gold).

> The focus of this project is not the analysis itself, but **designing and implementing my own data model (a Fact Constellation) from scratch**. While my previous three portfolio projects (OECD / World Bank / European Tourism) built facts and dimensions on top of data already structured by country-year, this project **reads the structure of raw data and models multiple facts of differing granularity from the ground up**.

---

## Architecture

```
[Bronze]  Raw CSV (placed in the Files area)
   │  PySpark: type casting & cleansing
[Silver]  Generically cleansed Delta tables (normalized)
   │  PySpark: joins, aggregation & denormalization for analytics
[Gold]    Fact Constellation (star schemas built for analysis)
   │  Direct Lake
[Power BI] Semantic model + dashboard
```

- **Bronze**: The Olist dataset (9 CSVs) from Kaggle, placed in `Files/Bronze/` of a Fabric Lakehouse
- **Silver**: "Clean, general-purpose data usable anytime." Strictly typed and stored as Delta tables
- **Gold**: "Structures assembled for a specific analytical purpose." Intentionally denormalized where appropriate
- Automated via a pipeline (`NB_Bronze_to_Silver` → `NB_Silver_to_Gold`)

![Pipeline](assets/pipeline.png)

---

## Data Model (Fact Constellation)

Four facts of differing granularity are loosely coupled in a star schema centered on the `dim_order` hub.

### Facts (4 tables)

| Table | Granularity | Key measures |
|---|---|---|
| `fact_order_items` | Order item (the analytical centerpiece) | price, freight_value, total_value |
| `fact_orders` | Order | various dates, order status |
| `fact_payments` | Payment | payment_value, payment method |
| `fact_reviews` | Review (0-to-1 with orders) | review_score |

### Dimensions / Hub / Bridge

- `dim_order` … a **central hub** holding only order_id (binds all facts together)
- `dim_seller`, `dim_product`, `dim_product_category`
- `dim_customer` … a customer master with customer_unique_id only
- `bridge_customer` … a mapping table for customer_id ⇄ customer_unique_id
- `dim_geolocation_customer` / `dim_geolocation_seller` … role-playing dimensions
- `dim_date_order` / `dim_date_delivery` … role-playing dimensions

![Semantic Model](assets/semantic_model.png)

---

## Key Design Decisions

### 1. Introducing the `dim_order` hub
Joining facts of differing granularity directly causes fan-out (row multiplication) and ambiguous aggregation via many-to-many relationships. By centering the model on a unique hub, `dim_order`, holding only order_id, I prevented circular references and fan-out, while enabling cross-fact analysis (e.g., "payment methods used by buyers of a specific product").

### 2. Removing address from `dim_customer`
Initially the customer master included address (city / state / zip), but the same customer (customer_unique_id) was registered with different addresses per order, producing **256 duplicates**. Concluding that "address is not an intrinsic customer attribute but a per-order shipping destination," I removed address to keep a clean master keyed solely on customer_unique_id.

### 3. Geolocation aggregation & role-playing
Geolocation holds ~50 coordinates per zip code, which would cause **~50x fan-out** if joined directly. I averaged latitude/longitude per zip code to make it one row per zip. I also copied it into customer and seller versions to avoid relationship ambiguity (role-playing dimensions). Column names were kept common, applying the principle that "a dimension is an independent master and should not rename columns to suit its join partners."

### 4. Deliberate denormalization for analytics
I placed the order date (as a `date` type) and the customer's zip code **directly** onto the analytical centerpiece, `fact_order_items`. This shortens the filter path to resolve a problem where filters fail to propagate through the hub due to a Single cross-filter direction on the path. It is a deliberate denormalization following dimensional modeling best practices, prioritizing read speed and clarity.

---

## Technical Learnings

- **Delta schema overwrite**: `overwrite` replaces data only by default and preserves the schema (column structure). `.option("overwriteSchema", "true")` is required to reflect added/removed columns. Learned via a "ghost column" issue where old columns persisted after removal.
- **Zip code typing**: A dropped leading zero breaks geographic joins, so string type is specified at read time (a preventive measure, since the information is unrecoverable once lost).
- **Parsing free-text**: To handle commas, line breaks, and quotes inside review comments, `multiLine=True, quote, escape` were specified.
- **Fan-out detection**: Before joining, `count` vs. `distinct().count()` were compared to verify key uniqueness against real data (never proceed on assumption).
- **Built-in data quality checks**: Uniqueness checks (raising exceptions on anomalies) for dims/hub, and row-count logging for all tables, making every pipeline run observable.

---

## Data Ingestion Automation (Validated)

As automation of the data ingestion (Extract) layer, I validated external data retrieval using **Dataflow Gen2**. Using the Web API connector, I retrieved the raw URL of a CSV hosted on GitHub and saved it to the Lakehouse as a Delta table. During ingestion, the zip code was explicitly typed as text, and leading-zero preservation was confirmed. The Dataflow was incorporated as the first step of the pipeline, forming an end-to-end `ingest → Silver transform → Gold transform` orchestration.

Since this dataset is static historical data, I judged that migrating all CSVs to a production Gen2-based flow offered little practical benefit, and limited the work to validation with one representative table. For data updated on a daily basis, Gen2 would be incorporated as the production ingestion layer.

---

## Analytics Dashboard

A sales dashboard built in Power BI (Direct Lake), viewing revenue across time, product, and geography.

![Dashboard](assets/dashboard.png)

**KPIs**: Total Revenue $15.84M / Total Orders 99,441 / Total Customers 96,096 / Avg Review Score 4.09

**Key insights**:
- Revenue grew from launch in late 2016 through 2018, peaking in November 2017 (Black Friday)
- Top categories: health_beauty, watches_gifts, bed_bath_table
- By state, São Paulo (SP) dominates (~3x the #2, RJ), reflecting Brazil's economic geography

> Note: Data spans 2016-09 to 2018-10. Trailing months have incomplete aggregation periods and are excluded from the trend chart.

---

## Tech Stack

- **Microsoft Fabric**: Lakehouse, Notebooks, Data Pipeline, Dataflow Gen2, Power BI
- **PySpark**: Bronze→Silver→Gold transformations
- **Delta Lake**: table format on OneLake
- **Power BI**: semantic model, DAX, Direct Lake
- **Data**: [Brazilian E-Commerce Public Dataset by Olist (Kaggle)](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

---

## Repository Structure

```
olist-data-platform/
├── assets/                     Screenshots (dashboard, pipeline, model)
├── data/                       Source data (Olist CSVs)
├── NB_Bronze_to_Silver.ipynb   Bronze→Silver transformation notebook
├── NB_Silver_to_Gold.ipynb     Silver→Gold transformation notebook
├── Olist_Report.pbix           Power BI report
├── README.md                   English (this file)
└── README_JP.md                Japanese
```
