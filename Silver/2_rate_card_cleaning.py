from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "SarathLog"
BRONZE_TABLE = f"{CATALOG}.bronze.rate_cards"
SILVER_TABLE = f"{CATALOG}.silver.rate_cards"
QUARANTINE_TABLE = f"{CATALOG}.silver.rate_cards_quarantine"  # no separate quarantine schema
SILVER_CUSTOMERS_TABLE = f"{CATALOG}.silver.customers"  # referential integrity source


def standardize_rate_cards(df):
    """Basic standardization before referential checks.

    IDs are trimmed and uppercased, service level is trimmed and title-cased, weights
    are cast to integers, amounts to doubles, and effective dates to dates. Values that
    fail their format/range check become NULL so they can be quarantined downstream:
    a weight band must be non-negative and strictly increasing (from < to), amounts
    must be positive, and the effective period must be well formed (from <= to).
    """
    weight_from = F.col("weight_from_kg").cast("int")
    weight_to = F.col("weight_to_kg").cast("int")
    rate = F.col("rate_per_kg").cast("double")
    min_charge = F.col("min_charge_inr").cast("double")
    eff_from = F.col("effective_from").cast("date")
    eff_to = F.col("effective_to").cast("date")
    raw_level = F.trim(F.col("service_level").cast("string"))

    valid_band = (
        weight_from.isNotNull() & (weight_from >= 0)
        & weight_to.isNotNull() & (weight_from < weight_to)
    )
    valid_dates = eff_from.isNotNull() & eff_to.isNotNull() & (eff_from <= eff_to)

    return df.withColumns(
        {
            "rate_id": F.upper(F.trim(F.col("rate_id").cast("string"))),
            "customer_id": F.upper(F.trim(F.col("customer_id").cast("string"))),
            "service_level": F.when(raw_level != "", F.initcap(F.regexp_replace(raw_level, r"\s+", " "))).cast("string"),
            "weight_from_kg": F.when(valid_band, weight_from).cast("int"),
            "weight_to_kg": F.when(valid_band, weight_to).cast("int"),
            "rate_per_kg": F.when(rate > 0, rate).cast("double"),
            "min_charge_inr": F.when(min_charge > 0, min_charge).cast("double"),
            "effective_from": F.when(valid_dates, eff_from).cast("date"),
            "effective_to": F.when(valid_dates, eff_to).cast("date"),
        }
    )


def quarantine_and_load_rate_cards(spark, bronze_table=BRONZE_TABLE):
    """Standardize bronze rate cards, check referential integrity against silver
    customers, quarantine invalid records, and load silver.

    Quarantine carries every original column plus the reason(s) and the source file.
    Hard data-quality failures and customer IDs missing from silver.customers are
    quarantined.
    """
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")

    raw = spark.table(bronze_table)
    standardized = standardize_rate_cards(raw)

    # Referential integrity: the rate card's customer must exist in silver.customers.
    silver_customers = (
        spark.table(SILVER_CUSTOMERS_TABLE)
        .select(F.col("customer_id").alias("_ref_customer_id"))
        .distinct()
    )
    with_ref = standardized.join(
        silver_customers,
        standardized.customer_id == silver_customers._ref_customer_id,
        "left",
    )

    invalid_id = F.col("rate_id").isNull() | (F.col("rate_id") == "")
    invalid_customer = F.col("customer_id").isNull() | (F.col("customer_id") == "")
    orphan_customer = (
        ~invalid_customer & F.col("_ref_customer_id").isNull()
    )  # customer not found in silver.customers
    invalid_band = F.col("weight_from_kg").isNull() | F.col("weight_to_kg").isNull()
    invalid_amounts = F.col("rate_per_kg").isNull() | F.col("min_charge_inr").isNull()
    invalid_dates = F.col("effective_from").isNull() | F.col("effective_to").isNull()

    rejected = (
        with_ref.filter(
            invalid_id | invalid_customer | orphan_customer
            | invalid_band | invalid_amounts | invalid_dates
        )
        .withColumn(
            "_quarantine_reason",
            F.concat_ws(
                "; ",
                F.when(invalid_id, F.lit("RATE_ID")),
                F.when(invalid_customer, F.lit("CUSTOMER_ID")),
                F.when(orphan_customer, F.lit("CUSTOMER_REF")),
                F.when(invalid_band, F.lit("WEIGHT_BAND")),
                F.when(invalid_amounts, F.lit("RATE_AMOUNTS")),
                F.when(invalid_dates, F.lit("EFFECTIVE_DATES")),
            ),
        )
        .withColumn("_source_file", F.coalesce(F.col("file_path"), F.lit("unknown")))
        .withColumn("_quarantined_at", F.current_timestamp())
    )

    valid = with_ref.filter(
        ~(invalid_id | invalid_customer | orphan_customer
          | invalid_band | invalid_amounts | invalid_dates)
    )

    # Keep one row per rate (latest load) - basic hygiene.
    latest_window = Window.partitionBy("rate_id").orderBy(F.col("load_timestamp").desc())
    latest = (
        valid.withColumn("_version_rank", F.row_number().over(latest_window))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank", "_ref_customer_id")
    )

    # Silver is a clean business projection; source lineage stays with quarantine.
    silver = latest.select(
        "rate_id", "customer_id", "service_level", "weight_from_kg", "weight_to_kg",
        "rate_per_kg", "min_charge_inr", "effective_from", "effective_to",
    )

    rejected.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE)
    silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)

    return {
        "bronze_count": raw.count(),
        "silver_count": silver.count(),
        "quarantine_count": rejected.count(),
    }


# --- execute ---
results = quarantine_and_load_rate_cards(spark)
print(
    f"bronze rows: {results['bronze_count']}  |  "
    f"valid rows -> silver: {results['silver_count']}  |  "
    f"quarantine rows: {results['quarantine_count']}"
)

print("Silver rate cards (sample):")
display(spark.table(SILVER_TABLE).orderBy("rate_id").limit(20))

if results["quarantine_count"] > 0:
    print("Quarantined records - reason and source file name:")
    display(
        spark.table(QUARANTINE_TABLE)
        .withColumn(
            "_source_file_name",
            F.element_at(F.split(F.col("_source_file"), "/"), -1),
        )
        .select("_quarantine_reason", "_source_file_name", "rate_id", "customer_id", "_source_file")
    )
    print("Quarantine rows by reason and source file:")
    display(
        spark.table(QUARANTINE_TABLE)
        .groupBy("_quarantine_reason", "_source_file")
        .count()
        .orderBy(F.desc("count"))
    )
else:
    print("No records were quarantined in this run - all bronze rows passed the checks.")
