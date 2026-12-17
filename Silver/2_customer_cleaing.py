from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "SarathLog"
BRONZE_TABLE = f"{CATALOG}.bronze.customers"
SILVER_TABLE = f"{CATALOG}.silver.customers"
QUARANTINE_TABLE = f"{CATALOG}.silver.customers_quarantine"  # no separate quarantine schema
EMAIL_PATTERN = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"


def standardize_customers(df):
    """Basic standardization only - no referential integrity checks.

    IDs are trimmed and uppercased, names/industry/manager are trimmed with collapsed
    whitespace, billing emails are trimmed and lowercased. Values that fail their
    format check become NULL so they can be quarantined downstream.
    """
    raw_email = F.lower(F.trim(F.col("billing_email").cast("string")))
    email = F.when(raw_email.rlike(EMAIL_PATTERN), raw_email).cast("string")
    raw_name = F.trim(F.col("customer_name").cast("string"))
    raw_industry = F.trim(F.col("industry").cast("string"))
    raw_manager = F.trim(F.col("account_manager").cast("string"))

    return df.withColumns(
        {
            "customer_id": F.upper(F.trim(F.col("customer_id").cast("string"))),
            "customer_name": F.when(raw_name != "", F.regexp_replace(raw_name, r"\s+", " ")).cast("string"),
            "industry": F.when(raw_industry != "", F.initcap(F.regexp_replace(raw_industry, r"\s+", " "))).cast("string"),
            "contract_id": F.upper(F.trim(F.col("contract_id").cast("string"))),
            "billing_email": email,
            "account_manager": F.when(raw_manager != "", F.regexp_replace(raw_manager, r"\s+", " ")).cast("string"),
        }
    )


def quarantine_and_load_customers(spark, bronze_table=BRONZE_TABLE):
    """Standardize bronze customers, quarantine invalid records, and load silver.

    Quarantine carries every original column plus the reason(s) and the source file.
    Only hard data-quality failures are quarantined; no referential integrity is applied.
    """
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")

    raw = spark.table(bronze_table)
    standardized = standardize_customers(raw)

    invalid_id = F.col("customer_id").isNull() | (F.col("customer_id") == "")
    missing_name = F.col("customer_name").isNull()
    invalid_email = F.col("billing_email").isNull()  # missing or failed the format check
    missing_contract = F.col("contract_id").isNull() | (F.col("contract_id") == "")

    rejected = (
        standardized.filter(invalid_id | missing_name | invalid_email | missing_contract)
        .withColumn(
            "_quarantine_reason",
            F.concat_ws(
                "; ",
                F.when(invalid_id, F.lit("CUSTOMER_ID")),
                F.when(missing_name, F.lit("CUSTOMER_NAME")),
                F.when(invalid_email, F.lit("BILLING_EMAIL")),
                F.when(missing_contract, F.lit("CONTRACT_ID")),
            ),
        )
        .withColumn("_source_file", F.coalesce(F.col("file_path"), F.lit("unknown")))
        .withColumn("_quarantined_at", F.current_timestamp())
    )

    valid = standardized.filter(~(invalid_id | missing_name | invalid_email | missing_contract))

    # Keep one row per customer (latest load) - basic hygiene, not referential integrity.
    latest_window = Window.partitionBy("customer_id").orderBy(F.col("load_timestamp").desc())
    latest = (
        valid.withColumn("_version_rank", F.row_number().over(latest_window))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank")
    )

    # Silver is a clean business projection; source lineage stays with quarantine.
    silver = latest.select(
        "customer_id", "customer_name", "industry", "contract_id",
        "billing_email", "account_manager",
    )

    rejected.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE)
    silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)

    return {
        "bronze_count": raw.count(),
        "silver_count": silver.count(),
        "quarantine_count": rejected.count(),
    }


# --- execute ---
results = quarantine_and_load_customers(spark)
print(
    f"bronze rows: {results['bronze_count']}  |  "
    f"valid rows -> silver: {results['silver_count']}  |  "
    f"quarantine rows: {results['quarantine_count']}"
)

print("Silver customers:")
display(spark.table(SILVER_TABLE).orderBy("customer_id"))

if results["quarantine_count"] > 0:
    print("Quarantined records - reason and source file name:")
    display(
        spark.table(QUARANTINE_TABLE)
        .withColumn(
            "_source_file_name",
            F.element_at(F.split(F.col("_source_file"), "/"), -1),
        )
        .select("_quarantine_reason", "_source_file_name", "customer_id", "customer_name", "_source_file")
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
