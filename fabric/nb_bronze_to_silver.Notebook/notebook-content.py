# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "4c47836e-f173-4e5e-b690-e924d6ea80a5",
# META       "default_lakehouse_name": "silver_lakehouse",
# META       "default_lakehouse_workspace_id": "1a5e28ee-062d-4eb8-ba15-81f4e1c5fd90",
# META       "known_lakehouses": [
# META         {
# META           "id": "5dbbf2be-c9ca-47e3-97fd-ccfd943db62f"
# META         },
# META         {
# META           "id": "4c47836e-f173-4e5e-b690-e924d6ea80a5"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

bronze_tables = ["customers", "products", "orders", "order_items"]

for table_name in bronze_tables:
    print(f"\n===== {table_name.upper()} =====")
    
    df = spark.read.table(f"bronze_lakehouse.{table_name}")
    
    df.printSchema()
    display(df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# =========================================================
# 1. BRONZE TABLOLARINI OKU
# =========================================================

customers_raw = spark.read.table("bronze_lakehouse.customers")
products_raw = spark.read.table("bronze_lakehouse.products")
orders_raw = spark.read.table("bronze_lakehouse.orders")
order_items_raw = spark.read.table("bronze_lakehouse.order_items")


# =========================================================
# 2. CUSTOMERS — TEMİZLEME VE KALİTE KONTROLÜ
# =========================================================

customer_window = Window.partitionBy("customer_id")

customers_checked = (
    customers_raw
    .withColumn(
        "full_name",
        F.initcap(F.trim(F.col("full_name")))
    )
    .withColumn(
        "email",
        F.lower(F.trim(F.col("email")))
    )
    .withColumn(
        "city",
        F.when(
            F.col("city").isNotNull(),
            F.initcap(F.lower(F.trim(F.col("city"))))
        )
    )
    .withColumn(
        "segment",
        F.when(
            F.col("segment").isNotNull(),
            F.initcap(F.lower(F.trim(F.col("segment"))))
        )
    )
    .withColumn(
        "_duplicate_count",
        F.count("*").over(customer_window)
    )
    .withColumn(
        "dq_error_reason",
        F.concat_ws(
            "; ",
            F.when(
                F.col("customer_id").isNull(),
                "MISSING_CUSTOMER_ID"
            ),
            F.when(
                F.col("full_name").isNull() |
                (F.trim(F.col("full_name")) == ""),
                "MISSING_NAME"
            ),
            F.when(
                F.col("email").isNull() |
                (F.trim(F.col("email")) == ""),
                "MISSING_EMAIL"
            ),
            F.when(
                F.col("_duplicate_count") > 1,
                "DUPLICATE_CUSTOMER"
            )
        )
    )
)

customers_valid = (
    customers_checked
    .filter(F.col("dq_error_reason") == "")
    .drop("_duplicate_count", "dq_error_reason")
    .dropDuplicates(["customer_id"])
)

customers_quarantine = (
    customers_checked
    .filter(F.col("dq_error_reason") != "")
)


# =========================================================
# 3. PRODUCTS — TEMİZLEME VE KALİTE KONTROLÜ
# =========================================================

product_window = Window.partitionBy("product_id")

products_checked = (
    products_raw
    .withColumn(
        "product_name",
        F.initcap(F.trim(F.col("product_name")))
    )
    .withColumn(
        "category",
        F.initcap(F.lower(F.trim(F.col("category"))))
    )
    .withColumn(
        "_duplicate_count",
        F.count("*").over(product_window)
    )
    .withColumn(
        "dq_error_reason",
        F.concat_ws(
            "; ",
            F.when(
                F.col("product_id").isNull(),
                "MISSING_PRODUCT_ID"
            ),
            F.when(
                F.col("product_name").isNull() |
                (F.trim(F.col("product_name")) == ""),
                "MISSING_PRODUCT_NAME"
            ),
            F.when(
    F.col("unit_price").isNull(),
    "MISSING_PRICE"
),
F.when(
    F.col("unit_price") <= 0,
    "INVALID_PRICE"
),
            F.when(
                F.col("stock_quantity") < 0,
                "INVALID_STOCK"
            ),
            F.when(
                F.col("_duplicate_count") > 1,
                "DUPLICATE_PRODUCT"
            )
        )
    )
)

products_valid = (
    products_checked
    .filter(F.col("dq_error_reason") == "")
    .drop("_duplicate_count", "dq_error_reason")
    .dropDuplicates(["product_id"])
)

products_quarantine = (
    products_checked
    .filter(F.col("dq_error_reason") != "")
)


# =========================================================
# 4. ORDERS — TEMİZLEME VE KALİTE KONTROLÜ
# =========================================================

customer_reference = (
    customers_valid
    .select("customer_id")
    .distinct()
    .withColumn("_customer_exists", F.lit(True))
)

order_window = Window.partitionBy("order_id")

orders_checked = (
    orders_raw
    .join(
        customer_reference,
        on="customer_id",
        how="left"
    )
    .withColumn(
        "status",
        F.lower(F.trim(F.col("status")))
    )
    .withColumn(
        "_duplicate_count",
        F.count("*").over(order_window)
    )
    .withColumn(
        "dq_error_reason",
        F.concat_ws(
            "; ",
            F.when(
                F.col("order_id").isNull(),
                "MISSING_ORDER_ID"
            ),
            F.when(
                F.col("customer_id").isNull(),
                "MISSING_CUSTOMER_ID"
            ),
            F.when(
                F.col("_customer_exists").isNull(),
                "CUSTOMER_NOT_FOUND"
            ),
            F.when(
                F.col("order_date").isNull(),
                "MISSING_ORDER_DATE"
            ),
            F.when(
                F.col("total_amount").isNull(),
                "MISSING_AMOUNT"
            ),
            F.when(
                F.col("total_amount") <= 0,
                "INVALID_AMOUNT"
            ),
            F.when(
                F.col("_duplicate_count") > 1,
                "DUPLICATE_ORDER"
            )
        )
    )
)

orders_valid = (
    orders_checked
    .filter(F.col("dq_error_reason") == "")
    .drop(
        "_customer_exists",
        "_duplicate_count",
        "dq_error_reason"
    )
    .dropDuplicates(["order_id"])
)

orders_quarantine = (
    orders_checked
    .filter(F.col("dq_error_reason") != "")
)


# =========================================================
# 5. ORDER ITEMS — TEMİZLEME VE KALİTE KONTROLÜ
# =========================================================

order_reference = (
    orders_valid
    .select("order_id")
    .distinct()
    .withColumn("_order_exists", F.lit(True))
)

product_reference = (
    products_valid
    .select("product_id")
    .distinct()
    .withColumn("_product_exists", F.lit(True))
)

order_item_window = Window.partitionBy("order_item_id")

order_items_checked = (
    order_items_raw
    .join(
        order_reference,
        on="order_id",
        how="left"
    )
    .join(
        product_reference,
        on="product_id",
        how="left"
    )
    .withColumn(
        "_duplicate_count",
        F.count("*").over(order_item_window)
    )
    .withColumn(
        "dq_error_reason",
        F.concat_ws(
            "; ",
            F.when(
                F.col("order_item_id").isNull(),
                "MISSING_ORDER_ITEM_ID"
            ),
            F.when(
                F.col("order_id").isNull(),
                "MISSING_ORDER_ID"
            ),
            F.when(
                F.col("_order_exists").isNull(),
                "ORDER_NOT_FOUND"
            ),
            F.when(
                F.col("product_id").isNull(),
                "MISSING_PRODUCT_ID"
            ),
            F.when(
                F.col("_product_exists").isNull(),
                "PRODUCT_NOT_FOUND"
            ),
            F.when(
                F.col("quantity").isNull(),
                "MISSING_QUANTITY"
            ),
            F.when(
                F.col("quantity") <= 0,
                "INVALID_QUANTITY"
            ),
            F.when(
                F.col("unit_price").isNull(),
                "MISSING_UNIT_PRICE"
            ),
            F.when(
                F.col("unit_price") <= 0,
                "INVALID_UNIT_PRICE"
            ),
            F.when(
                F.col("_duplicate_count") > 1,
                "DUPLICATE_ORDER_ITEM"
            )
        )
    )
)

order_items_valid = (
    order_items_checked
    .filter(F.col("dq_error_reason") == "")
    .drop(
        "_order_exists",
        "_product_exists",
        "_duplicate_count",
        "dq_error_reason"
    )
    .dropDuplicates(["order_item_id"])
)

order_items_quarantine = (
    order_items_checked
    .filter(F.col("dq_error_reason") != "")
)


# =========================================================
# 6. SILVER VE QUARANTINE TABLOLARINI YAZ
# silver_lakehouse varsayılan olduğu için tablolar buraya yazılır.
# =========================================================

silver_outputs = {
    "customers": customers_valid,
    "products": products_valid,
    "orders": orders_valid,
    "order_items": order_items_valid,
    "quarantine_customers": customers_quarantine,
    "quarantine_products": products_quarantine,
    "quarantine_orders": orders_quarantine,
    "quarantine_order_items": order_items_quarantine
}

for table_name, dataframe in silver_outputs.items():
    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

print("Silver ve quarantine tabloları başarıyla oluşturuldu.")


# =========================================================
# 7. DATA QUALITY RAPORU
# =========================================================

quality_results = [
    (
        "customers",
        customers_raw.count(),
        customers_valid.count(),
        customers_quarantine.count()
    ),
    (
        "products",
        products_raw.count(),
        products_valid.count(),
        products_quarantine.count()
    ),
    (
        "orders",
        orders_raw.count(),
        orders_valid.count(),
        orders_quarantine.count()
    ),
    (
        "order_items",
        order_items_raw.count(),
        order_items_valid.count(),
        order_items_quarantine.count()
    )
]

data_quality_report = spark.createDataFrame(
    quality_results,
    [
        "dataset_name",
        "records_checked",
        "valid_records",
        "invalid_records"
    ]
).withColumn(
    "quality_percentage",
    F.round(
        F.col("valid_records") /
        F.col("records_checked") * 100,
        2
    )
).withColumn(
    "report_created_at",
    F.current_timestamp()
)

(
    data_quality_report.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("data_quality_report")
)

print("Data Quality Report başarıyla oluşturuldu.")

display(data_quality_report)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("DATA QUALITY REPORT")
display(spark.read.table("data_quality_report"))

print("HATALI PRODUCTS")
display(
    spark.read.table("quarantine_products")
    .select("product_id", "product_name", "unit_price", "dq_error_reason")
)

print("HATALI ORDERS")
display(
    spark.read.table("quarantine_orders")
    .select("order_id", "customer_id", "total_amount", "dq_error_reason")
)

print("TEMİZ CUSTOMERS - ŞEHİR STANDARDİZASYONU")
display(
    spark.read.table("customers")
    .select("customer_id", "full_name", "city")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bronze_raw_path = (
    "abfss://Ecommerce-Lakehouse-Analytics"
    "@onelake.dfs.fabric.microsoft.com/"
    "bronze_lakehouse.Lakehouse/Files/raw"
)

marketing_raw = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(f"{bronze_raw_path}/marketing_campaigns.csv")
)

website_events_raw = (
    spark.read
    .option("multiLine", "true")
    .json(f"{bronze_raw_path}/website_events.json")
)

print("MARKETING CAMPAIGNS ŞEMASI")
marketing_raw.printSchema()
display(marketing_raw)

print("WEBSITE EVENTS ŞEMASI")
website_events_raw.printSchema()
display(website_events_raw)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# =========================================================
# 1. STRING ALANLARINDA BOŞLUK TEMİZLEME
# =========================================================

def trim_string_columns(dataframe):
    result = dataframe

    for field in dataframe.schema.fields:
        if field.dataType.simpleString() == "string":
            result = result.withColumn(
                field.name,
                F.trim(F.col(field.name))
            )

    return result


marketing_clean = trim_string_columns(marketing_raw)
website_events_clean = trim_string_columns(website_events_raw)


# =========================================================
# 2. MARKETING CAMPAIGNS TEMİZLEME
# =========================================================

if "channel" in marketing_clean.columns:
    marketing_clean = marketing_clean.withColumn(
        "channel",
        F.initcap(F.lower(F.col("channel")))
    )

if "campaign_name" in marketing_clean.columns:
    marketing_clean = marketing_clean.withColumn(
        "campaign_name",
        F.initcap(F.col("campaign_name"))
    )

if "target_segment" in marketing_clean.columns:
    marketing_clean = marketing_clean.withColumn(
        "target_segment",
        F.initcap(F.lower(F.col("target_segment")))
    )

if "start_date" in marketing_clean.columns:
    marketing_clean = marketing_clean.withColumn(
        "start_date",
        F.to_date(F.col("start_date"))
    )

if "end_date" in marketing_clean.columns:
    marketing_clean = marketing_clean.withColumn(
        "end_date",
        F.to_date(F.col("end_date"))
    )

campaign_window = Window.partitionBy("campaign_id")

marketing_checked = (
    marketing_clean
    .withColumn(
        "_duplicate_count",
        F.count("*").over(campaign_window)
    )
    .withColumn(
        "dq_error_reason",
        F.concat_ws(
            "; ",
            F.when(
                F.col("campaign_id").isNull(),
                "MISSING_CAMPAIGN_ID"
            ),
            F.when(
                F.col("campaign_name").isNull() |
                (F.trim(F.col("campaign_name")) == ""),
                "MISSING_CAMPAIGN_NAME"
            ),
            F.when(
                F.col("start_date").isNull(),
                "INVALID_START_DATE"
            ),
            F.when(
                F.col("end_date").isNull(),
                "INVALID_END_DATE"
            ),
            F.when(
                F.col("end_date") < F.col("start_date"),
                "END_DATE_BEFORE_START_DATE"
            ),
            F.when(
                F.col("budget").isNull(),
                "MISSING_BUDGET"
            ),
            F.when(
                F.col("budget") <= 0,
                "INVALID_BUDGET"
            ),
            F.when(
                F.col("_duplicate_count") > 1,
                "DUPLICATE_CAMPAIGN"
            )
        )
    )
)

marketing_valid = (
    marketing_checked
    .filter(F.col("dq_error_reason") == "")
    .drop("_duplicate_count", "dq_error_reason")
    .dropDuplicates(["campaign_id"])
)

marketing_quarantine = (
    marketing_checked
    .filter(F.col("dq_error_reason") != "")
)


# =========================================================
# 3. WEBSITE EVENTS TEMİZLEME
# =========================================================

if "event_type" in website_events_clean.columns:
    website_events_clean = website_events_clean.withColumn(
        "event_type",
        F.lower(F.col("event_type"))
    )

if "device" in website_events_clean.columns:
    website_events_clean = website_events_clean.withColumn(
        "device",
        F.initcap(F.lower(F.col("device")))
    )

if "event_timestamp" in website_events_clean.columns:
    website_events_clean = website_events_clean.withColumn(
        "event_timestamp",
        F.to_timestamp(F.col("event_timestamp"))
    )

customer_reference_events = (
    spark.read.table("customers")
    .select("customer_id")
    .distinct()
    .withColumn("_customer_exists", F.lit(True))
)

product_reference_events = (
    spark.read.table("products")
    .select("product_id")
    .distinct()
    .withColumn("_product_exists", F.lit(True))
)

website_events_checked = (
    website_events_clean
    .join(
        customer_reference_events,
        on="customer_id",
        how="left"
    )
    .join(
        product_reference_events,
        on="product_id",
        how="left"
    )
)

event_window = Window.partitionBy("event_id")

website_events_checked = (
    website_events_checked
    .withColumn(
        "_duplicate_count",
        F.count("*").over(event_window)
    )
    .withColumn(
        "dq_error_reason",
        F.concat_ws(
            "; ",
            F.when(
                F.col("event_id").isNull(),
                "MISSING_EVENT_ID"
            ),
            F.when(
                F.col("event_type").isNull() |
                (F.trim(F.col("event_type")) == ""),
                "MISSING_EVENT_TYPE"
            ),
            F.when(
                F.col("event_timestamp").isNull(),
                "INVALID_EVENT_TIMESTAMP"
            ),
            F.when(
                F.col("customer_id").isNotNull() &
                F.col("_customer_exists").isNull(),
                "CUSTOMER_NOT_FOUND"
            ),
            F.when(
                F.col("product_id").isNotNull() &
                F.col("_product_exists").isNull(),
                "PRODUCT_NOT_FOUND"
            ),
            F.when(
                F.col("_duplicate_count") > 1,
                "DUPLICATE_EVENT"
            )
        )
    )
)

website_events_valid = (
    website_events_checked
    .filter(F.col("dq_error_reason") == "")
    .drop(
        "_customer_exists",
        "_product_exists",
        "_duplicate_count",
        "dq_error_reason"
    )
    .dropDuplicates(["event_id"])
)

website_events_quarantine = (
    website_events_checked
    .filter(F.col("dq_error_reason") != "")
)


# =========================================================
# 4. SILVER VE QUARANTINE TABLOLARINI YAZ
# =========================================================

file_outputs = {
    "marketing_campaigns": marketing_valid,
    "website_events": website_events_valid,
    "quarantine_marketing_campaigns": marketing_quarantine,
    "quarantine_website_events": website_events_quarantine
}

for table_name, dataframe in file_outputs.items():
    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

print("CSV ve JSON verileri Silver katmanına yazıldı.")


# =========================================================
# 5. BİRLEŞİK DATA QUALITY REPORT
# =========================================================

datasets = [
    ("customers", "customers", "quarantine_customers"),
    ("products", "products", "quarantine_products"),
    ("orders", "orders", "quarantine_orders"),
    ("order_items", "order_items", "quarantine_order_items"),
    (
        "marketing_campaigns",
        "marketing_campaigns",
        "quarantine_marketing_campaigns"
    ),
    (
        "website_events",
        "website_events",
        "quarantine_website_events"
    )
]

quality_results = []

for dataset_name, valid_table, quarantine_table in datasets:
    valid_count = spark.read.table(valid_table).count()
    invalid_count = spark.read.table(quarantine_table).count()
    total_count = valid_count + invalid_count

    quality_percentage = (
        round(valid_count / total_count * 100, 2)
        if total_count > 0
        else 0.0
    )

    quality_results.append(
        (
            dataset_name,
            total_count,
            valid_count,
            invalid_count,
            quality_percentage
        )
    )

data_quality_report = (
    spark.createDataFrame(
        quality_results,
        [
            "dataset_name",
            "records_checked",
            "valid_records",
            "invalid_records",
            "quality_percentage"
        ]
    )
    .withColumn(
        "report_created_at",
        F.current_timestamp()
    )
)

(
    data_quality_report.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("data_quality_report")
)

print("Birleşik Data Quality Report oluşturuldu.")

display(data_quality_report)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
