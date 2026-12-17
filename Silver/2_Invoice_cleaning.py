from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "SarathLog"
BRONZE_TABLE = f"{CATALOG}.bronze.invoices"
SILVER_TABLE = f"{CATALOG}.silver.invoices"
QUARANTINE_TABLE = f"{CATALOG}.silver.invoices_quarantine"  # no separate quarantine schema
SILVER_CUSTOMERS_TABLE = f"{CATALOG}.silver.customers"  # referential integrity source
SILVER_SHIPMENTS_TABLE = f"{CATALOG}.silver.shipments"  # referential integrity source


def standardize_invoices(df):
    """Basic standardization before referential checks.

    IDs are trimmed and uppercased, the invoice date is cast to a date, and the
    billed weight/amounts are cast to their numeric types with a positivity/
    non-negativity check. Values that fail their format/range check become NULL
    so they can be quarantined downstream.
    """
    weight = F.expr("try_cast(billed_weight_kg as int)")
    amount = F.expr("try_cast(billed_amount_inr as double)")
    gst = F.expr("try_cast(gst_inr as double)")

    return df.withColumns(
        {
            "invoice_id": F.upper(F.trim(F.col("invoice_id").cast("string"))),
            "customer_id": F.upper(F.trim(F.col("customer_id").cast("string"))),
            "shipment_id": F.upper(F.trim(F.col("shipment_id").cast("string"))),
            "invoice_date": F.expr("try_cast(nullif(trim(cast(invoice_date as string)), '') as date)"),
            "billed_weight_kg": F.when(weight > 0, weight).cast("int"),
            "billed_amount_inr": F.when(amount > 0, amount).cast("double"),
            "gst_inr": F.when(gst >= 0, gst).cast("double"),
        }
    )


def quarantine_and_load_invoices(spark, bronze_table=BRONZE_TABLE):
    """Standardize bronze invoices, check referential integrity against silver
    shipments and silver customers, quarantine invalid records, and load silver.

    Quarantine carries every original column plus the reason(s) and the source file.
    Hard data-quality failures, unknown shipments, and unknown customers are
    quarantined.
    """
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")

    raw = spark.table(bronze_table)
    standardized = standardize_invoices(raw)

    # Referential integrity: the invoice's shipment must exist in silver.shipments
    # and its customer must exist in silver.customers.
    silver_shipments = (
        spark.table(SILVER_SHIPMENTS_TABLE)
        .select(F.col("shipment_id").alias("_ref_shipment_id"))
        .distinct()
    )
    silver_customers = (
        spark.table(SILVER_CUSTOMERS_TABLE)
        .select(F.col("customer_id").alias("_ref_customer_id"))
        .distinct()
    )
    with_ref = (
        standardized
        .join(silver_shipments, standardized.shipment_id == silver_shipments._ref_shipment_id, "left")
        .join(silver_customers, standardized.customer_id == silver_customers._ref_customer_id, "left")
    )

    invalid_id = F.col("invoice_id").isNull() | (F.col("invoice_id") == "")
    orphan_shipment = F.col("shipment_id").isNotNull() & F.col("_ref_shipment_id").isNull()
    invalid_customer = F.col("customer_id").isNull() | (F.col("customer_id") == "")
    orphan_customer = ~invalid_customer & F.col("_ref_customer_id").isNull()
    invalid_date = F.col("invoice_date").isNull()  # missing or unparseable
    invalid_weight = F.col("billed_weight_kg").isNull()  # missing, non-numeric, or not positive
    invalid_amount = F.col("billed_amount_inr").isNull()
    invalid_gst = F.col("gst_inr").isNull()  # missing, non-numeric, or negative

    reject_reasons = [
        (invalid_id, "INVOICE_ID"),
        (orphan_shipment, "SHIPMENT_REF"),
        (invalid_customer, "CUSTOMER_ID"),
        (orphan_customer, "CUSTOMER_REF"),
        (invalid_date, "INVOICE_DATE"),
        (invalid_weight, "BILLED_WEIGHT_KG"),
        (invalid_amount, "BILLED_AMOUNT_INR"),
        (invalid_gst, "GST_INR"),
    ]
    any_reject = F.lit(False)
    for cond, _ in reject_reasons:
        any_reject = any_reject | cond

    rejected = (
        with_ref.filter(any_reject)
        .withColumn(
            "_quarantine_reason",
            F.concat_ws("; ", *[F.when(cond, F.lit(name)) for cond, name in reject_reasons]),
        )
        .withColumn("_source_file", F.coalesce(F.col("file_path"), F.lit("unknown")))
        .withColumn("_quarantined_at", F.current_timestamp())
    )

    valid = with_ref.filter(~any_reject)

    # Keep one row per invoice (latest load) - basic hygiene.
    latest_window = Window.partitionBy("invoice_id").orderBy(F.col("load_timestamp").desc())
    latest = (
        valid.withColumn("_version_rank", F.row_number().over(latest_window))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank", "_ref_shipment_id", "_ref_customer_id")
    )

    # Silver is a clean business projection; source lineage stays with quarantine.
    silver = latest.select(
        "invoice_id", "customer_id", "shipment_id", "invoice_date",
        "billed_weight_kg", "billed_amount_inr", "gst_inr",
    )

    rejected.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE)
    silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)

    bronze_rows = raw.count()
    rejected_rows = rejected.count()
    silver_rows = silver.count()
    return {
        "bronze_count": bronze_rows,
        "accepted_count": silver_rows,
        "quarantine_count": rejected_rows,
        "duplicates_removed": bronze_rows - rejected_rows - silver_rows,
    }


# --- execute ---
results = quarantine_and_load_invoices(spark)
print(
    f"bronze rows: {results['bronze_count']}  |  "
    f"accepted -> silver: {results['accepted_count']}  |  "
    f"rejected: {results['quarantine_count']}  |  "
    f"duplicates removed: {results['duplicates_removed']}"
)

# Rows accepted, rejected, and removed as duplicates for invoices.
display(
    spark.createDataFrame(
        [
            ("rows accepted", results["accepted_count"]),
            ("rows rejected (quarantined)", results["quarantine_count"]),
            ("rows removed as duplicates", results["duplicates_removed"]),
        ],
        "metric STRING, row_count BIGINT",
    )
)

if results["quarantine_count"] > 0:
    print("Rejected rows by reason and source file:")
    display(
        spark.table(QUARANTINE_TABLE)
        .groupBy("_quarantine_reason", "_source_file")
        .count()
        .orderBy(F.desc("count"))
    )
else:
    print("No records were quarantined in this run - all bronze rows passed the checks.")

print("Silver invoices (sample):")
display(spark.table(SILVER_TABLE).orderBy("invoice_id").limit(20))