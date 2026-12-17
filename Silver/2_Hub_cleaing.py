from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "SarathLog"
BRONZE_TABLE = f"{CATALOG}.bronze.hubs"
SILVER_TABLE = f"{CATALOG}.silver.hubs"
QUARANTINE_TABLE = f"{CATALOG}.silver.hubs_quarantine"  # no separate quarantine schema
REGIONS = ["North", "South", "East", "West"]


def standardize_hubs(df):
    """Basic standardization only - no referential integrity checks.

    Hub codes are trimmed and uppercased; names, city, state, region and hub type
    are trimmed with collapsed whitespace. A region outside the four canonical
    regions becomes NULL so it can be quarantined downstream.
    """
    def clean_text(col):
        raw = F.trim(F.col(col).cast("string"))
        return F.when(raw != "", F.regexp_replace(raw, r"\s+", " ")).cast("string")

    return df.withColumns(
        {
            "hub_code": F.upper(F.trim(F.col("hub_code").cast("string"))),
            "hub_name": clean_text("hub_name"),
            "city": clean_text("city"),
            "state": clean_text("state"),
            "region": F.when(F.trim(F.col("region").cast("string")).isin(REGIONS),
                              F.trim(F.col("region").cast("string"))).cast("string"),
            "hub_type": clean_text("hub_type"),
        }
    )


def quarantine_and_load_hubs(spark, bronze_table=BRONZE_TABLE):
    """Standardize bronze hubs, quarantine invalid records, and load silver.

    Quarantine carries every original column plus the reason(s) and the source file.
    Only hard data-quality failures are quarantined; no referential integrity is applied.
    """
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")

    raw = spark.table(bronze_table)
    standardized = standardize_hubs(raw)

    invalid_code = F.col("hub_code").isNull() | (F.col("hub_code") == "")
    missing_name = F.col("hub_name").isNull()
    missing_city = F.col("city").isNull()
    invalid_region = F.col("region").isNull()  # missing or not one of the four regions
    missing_type = F.col("hub_type").isNull()

    rejected = (
        standardized.filter(invalid_code | missing_name | missing_city | invalid_region | missing_type)
        .withColumn(
            "_quarantine_reason",
            F.concat_ws(
                "; ",
                F.when(invalid_code, F.lit("HUB_CODE")),
                F.when(missing_name, F.lit("HUB_NAME")),
                F.when(missing_city, F.lit("CITY")),
                F.when(invalid_region, F.lit("REGION")),
                F.when(missing_type, F.lit("HUB_TYPE")),
            ),
        )
        .withColumn("_source_file", F.coalesce(F.col("file_path"), F.lit("unknown")))
        .withColumn("_quarantined_at", F.current_timestamp())
    )

    valid = standardized.filter(~(invalid_code | missing_name | missing_city | invalid_region | missing_type))

    # Keep one row per hub (latest load) - basic hygiene, not referential integrity.
    latest_window = Window.partitionBy("hub_code").orderBy(F.col("load_timestamp").desc())
    latest = (
        valid.withColumn("_version_rank", F.row_number().over(latest_window))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank")
    )

    # Silver is a clean business projection; source lineage stays with quarantine.
    silver = latest.select(
        "hub_code", "hub_name", "city", "state", "region", "hub_type",
    )

    rejected.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE)
    silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)

    return {
        "bronze_count": raw.count(),
        "silver_count": silver.count(),
        "quarantine_count": rejected.count(),
    }


# --- execute ---
results = quarantine_and_load_hubs(spark)
print(
    f"bronze rows: {results['bronze_count']}  |  "
    f"valid rows -> silver: {results['silver_count']}  |  "
    f"quarantine rows: {results['quarantine_count']}"
)

print("Silver hubs:")
display(spark.table(SILVER_TABLE).orderBy("hub_code"))

if results["quarantine_count"] > 0:
    print("Quarantined records - reason and source file name:")
    display(
        spark.table(QUARANTINE_TABLE)
        .withColumn(
            "_source_file_name",
            F.element_at(F.split(F.col("_source_file"), "/"), -1),
        )
        .select("_quarantine_reason", "_source_file_name", "hub_code", "hub_name", "_source_file")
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
