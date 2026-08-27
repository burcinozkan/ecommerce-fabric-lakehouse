# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "7bd8b6e6-5971-4eff-8c1b-a9fadae072c7",
# META       "default_lakehouse_name": "gold_lakehouse",
# META       "default_lakehouse_workspace_id": "1a5e28ee-062d-4eb8-ba15-81f4e1c5fd90",
# META       "known_lakehouses": [
# META         {
# META           "id": "7bd8b6e6-5971-4eff-8c1b-a9fadae072c7"
# META         },
# META         {
# META           "id": "4c47836e-f173-4e5e-b690-e924d6ea80a5"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F


# =========================================================
# 1. SILVER TABLOLARINI OKU
# =========================================================

customers = spark.read.table("silver_lakehouse.customers")
products = spark.read.table("silver_lakehouse.products")
orders = spark.read.table("silver_lakehouse.orders")
order_items = spark.read.table("silver_lakehouse.order_items")


# =========================================================
# 2. SATIŞ VERİ SETİNİ OLUŞTUR
# =========================================================

sales = (
    order_items.alias("oi")
    .join(
        orders.alias("o"),
        F.col("oi.order_id") == F.col("o.order_id"),
        "inner"
    )
    .join(
        products.alias("p"),
        F.col("oi.product_id") == F.col("p.product_id"),
        "inner"
    )
    .join(
        customers.alias("c"),
        F.col("o.customer_id") == F.col("c.customer_id"),
        "inner"
    )
    .select(
        F.col("oi.order_item_id"),
        F.col("o.order_id"),
        F.col("o.customer_id"),
        F.col("c.full_name"),
        F.col("c.city"),
        F.col("c.segment"),
        F.col("oi.product_id"),
        F.col("p.product_name"),
        F.col("p.category"),
        F.to_date(F.col("o.order_date")).alias("order_date"),
        F.col("o.status"),
        F.col("oi.quantity"),
        F.col("oi.unit_price"),
        (
            F.col("oi.quantity") * F.col("oi.unit_price")
        ).alias("line_revenue")
    )
    .filter(
        ~F.lower(F.col("status")).isin(
            "cancelled",
            "canceled",
            "iptal"
        )
    )
)

print("Birleştirilmiş satış kayıtları:")
display(sales.limit(10))


# =========================================================
# 3. DAILY SALES
# =========================================================

daily_sales = (
    sales
    .groupBy("order_date")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.countDistinct("customer_id").alias("total_customers"),
        F.sum("quantity").alias("units_sold"),
        F.round(
            F.sum("line_revenue"),
            2
        ).alias("revenue")
    )
    .withColumnRenamed("order_date", "sales_date")
    .orderBy("sales_date")
)


# =========================================================
# 4. MONTHLY REVENUE
# =========================================================

monthly_revenue = (
    sales
    .withColumn(
        "month_start",
        F.trunc(F.col("order_date"), "month")
    )
    .withColumn(
        "year",
        F.year(F.col("order_date"))
    )
    .withColumn(
        "month",
        F.month(F.col("order_date"))
    )
    .groupBy(
        "month_start",
        "year",
        "month",
        "category"
    )
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").alias("units_sold"),
        F.round(
            F.sum("line_revenue"),
            2
        ).alias("revenue")
    )
    .orderBy(
        "month_start",
        "category"
    )
)


# =========================================================
# 5. CUSTOMER SUMMARY
# =========================================================

customer_summary = (
    sales
    .groupBy(
        "customer_id",
        "full_name",
        "city",
        "segment"
    )
    .agg(
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").alias("total_units"),
        F.round(
            F.sum("line_revenue"),
            2
        ).alias("total_revenue")
    )
    .withColumn(
        "average_order_value",
        F.when(
            F.col("total_orders") > 0,
            F.round(
                F.col("total_revenue") /
                F.col("total_orders"),
                2
            )
        ).otherwise(F.lit(0.0))
    )
    .orderBy(
        F.col("total_revenue").desc()
    )
)


# =========================================================
# 6. PRODUCT PERFORMANCE
# =========================================================

product_performance = (
    sales
    .groupBy(
        "product_id",
        "product_name",
        "category"
    )
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").alias("units_sold"),
        F.round(
            F.avg("unit_price"),
            2
        ).alias("average_unit_price"),
        F.round(
            F.sum("line_revenue"),
            2
        ).alias("total_revenue")
    )
    .orderBy(
        F.col("total_revenue").desc()
    )
)


# =========================================================
# 7. GOLD TABLOLARINI YAZ
# gold_lakehouse varsayılan olduğu için buraya yazılır.
# =========================================================

gold_tables = {
    "daily_sales": daily_sales,
    "monthly_revenue": monthly_revenue,
    "customer_summary": customer_summary,
    "product_performance": product_performance
}

for table_name, dataframe in gold_tables.items():
    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

print("Gold tabloları başarıyla oluşturuldu.")


# =========================================================
# 8. SONUÇLARI GÖSTER
# =========================================================

print("DAILY SALES")
display(daily_sales)

print("MONTHLY REVENUE")
display(monthly_revenue)

print("CUSTOMER SUMMARY")
display(customer_summary)

print("PRODUCT PERFORMANCE")
display(product_performance)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
