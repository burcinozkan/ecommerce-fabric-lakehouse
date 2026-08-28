# E-Commerce Fabric Lakehouse Analytics Platform

An end-to-end e-commerce data engineering and analytics project built on Microsoft Fabric. Data from PostgreSQL, CSV, and JSON sources is processed through a Medallion architecture, validated with data quality checks, transformed into analytical models, and visualized in Power BI.

![Power BI sales dashboard](docs/images/power-bi-dashboard.png)

## Project Overview

This project consolidates e-commerce data from multiple sources into a unified analytics platform to answer questions such as:

- What are the total revenue and order count?
- How does revenue change over time?
- Which product categories generate the most revenue?
- How do sales perform across customer, product, and date dimensions?
- Are there missing, invalid, or duplicate records in the source data?

## Architecture

```text
PostgreSQL + CSV + JSON
          │
          ▼
   Bronze Lakehouse
      (raw data)
          │
          ▼
   Silver Lakehouse
 (cleansing, validation,
   quarantine tables)
          │
          ▼
    Gold Lakehouse
  (business metrics and
   analytical summaries)
          │
          ▼
 Warehouse + Semantic Model
          │
          ▼
    Power BI Dashboard
```

## Data Ingestion — Bronze Layer

The `customers`, `products`, `orders`, and `order_items` tables are incrementally copied from PostgreSQL into `bronze_lakehouse` using a Fabric Copy Job. The ingestion process is orchestrated by the `pl_ingest_postgresql_bronze` pipeline.

![Data flow from PostgreSQL to the Bronze Lakehouse](docs/images/postgresql-to-bronze.png)

Semi-structured and file-based sources are stored in the Bronze layer under `Files/raw`:

- `marketing_campaigns.csv`
- `website_events.json`

![Raw files in the Bronze Lakehouse](docs/images/bronze-raw-files.png)

## Data Processing — Silver Layer

The `nb_bronze_to_silver` PySpark notebook reads the raw data, standardizes its values, and applies data quality rules.

Key validations include:

- Required-field and null checks
- Duplicate detection on identifier columns
- Standardization of email, city, category, segment, and status fields
- Validation of price, stock, amount, and quantity values
- Referential integrity across customers, orders, order items, and products
- Campaign date and budget validation
- Customer and product reference checks for website events

Valid records are written to Silver Delta tables. Invalid records are stored in `quarantine_*` tables together with their rejection reasons. The notebook also creates a `data_quality_report` table containing checked, valid, and invalid record counts along with a quality percentage.

## Analytical Transformations — Gold Layer

The `nb_silver_to_gold` notebook joins the cleansed Silver tables, excludes cancelled orders, and produces the following Gold tables:

| Table | Description |
| --- | --- |
| `daily_sales` | Daily order, customer, unit, and revenue metrics |
| `monthly_revenue` | Monthly and category-level order, unit, and revenue summaries |
| `customer_summary` | First and last order dates, total orders, units, revenue, and average order value by customer |
| `product_performance` | Order count, units sold, average price, and revenue by product and category |

## Warehouse and Semantic Model

The reporting layer uses a star schema. The `FactSales` table is connected to `DimCustomer`, `DimProduct`, and `DimDate` through many-to-one relationships.

![Warehouse star schema](docs/images/warehouse-star-schema.png)

Core model components:

- `FactSales`: order, quantity, unit price, revenue, and status data
- `DimCustomer`: customer, city, and segment attributes
- `DimProduct`: product, category, price, and stock attributes
- `DimDate`: day, month, quarter, and year attributes
- Fabric Semantic Model: the reporting model built on the Warehouse tables and relationships

## Power BI Report

The `Ecommerce Sales Dashboard` report uses the semantic model to present:

- Total revenue
- Total order count
- Revenue over time
- Revenue by category

In the sample dataset, the dashboard displays total revenue of 8.70K and three orders, with revenue comparisons across the Home, Electronics, and Fashion categories.

## Project Structure

```text
ecommerce-fabric-lakehouse/
├── docs/images/                         # README screenshots
├── fabric/
│   ├── bronze_lakehouse.Lakehouse/      # Raw data layer
│   ├── silver_lakehouse.Lakehouse/      # Cleansed data layer
│   ├── gold_lakehouse.Lakehouse/        # Analytical data layer
│   ├── CopyJob_1.CopyJob/               # PostgreSQL copy job
│   ├── pl_ingest_postgresql_bronze.DataPipeline/
│   ├── nb_bronze_to_silver.Notebook/    # Cleansing and data quality
│   ├── nb_silver_to_gold.Notebook/       # Gold-level metrics
│   ├── ecommerce_warehouse.Warehouse/    # Star-schema tables
│   ├── ecommerce_warehouse.SemanticModel/
│   └── Ecommerce Sales Dashboard.Report/
└── README.md
```

## Technologies

- Microsoft Fabric
- Fabric Data Factory pipelines and Copy Jobs
- Fabric Lakehouse and OneLake
- Apache Spark and PySpark
- Delta Lake
- Fabric Data Warehouse
- Fabric Semantic Model
- Power BI
- PostgreSQL
- SQL, CSV, and JSON

## Execution Guide

1. Configure the PostgreSQL connection and map the Fabric workspace items to your environment.
2. Run the `pl_ingest_postgresql_bronze` pipeline to ingest the PostgreSQL tables into the Bronze layer.
3. Upload `marketing_campaigns.csv` and `website_events.json` to `Files/raw` in the Bronze Lakehouse.
4. Run `nb_bronze_to_silver`, then review `data_quality_report` and the `quarantine_*` tables.
5. Run `nb_silver_to_gold` to create the Gold tables.
6. Refresh the Warehouse and Semantic Model items.
7. Open `Ecommerce Sales Dashboard` to review the results.

> **Note:** The Fabric artifacts in this repository may contain workspace-specific Lakehouse, workspace, and connection identifiers. These references must be remapped when deploying the project to another environment.

## Key Outcomes

This project brings together multi-source ingestion, Medallion architecture, data quality and quarantine patterns, Delta tables, star-schema modeling, semantic modeling, and Power BI reporting in a single Microsoft Fabric solution.
