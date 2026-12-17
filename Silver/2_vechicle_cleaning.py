from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "SarathLog"
BRONZE_TABLE = f"{CATALOG}.bronze.vehicles"
SILVER_TABLE = f"{CATALOG}.silver.vehicles"
QUARANTINE_TABLE = f"{CATALOG}.silver.vehicles_quarantine"  # no separate quarantine schema
REG_NO_PATTERN = r"^[A-Z]{2}[0-9]{1,2}[A-Z]{1,3}[0-9]{4}$"


def standardize_vehicles(df):
    """Basic standardization only - no referential integrity checks.

    IDs are trimmed and uppercased, registration numbers are stripped of spaces and
    hyphens and uppercased, vehicle types are trimmed with collapsed whitespace, and
    capacity is cast to an integer. Values that fail their format/range check become
    NULL so they can be quarantined downstream.
    """
    raw_reg = F.upper(F.regexp_replace(F.trim(F.col("reg_no").cast("string")), r"[\s-]", ""))
    reg_no = F.when(raw_reg.rlike(REG_NO_PATTERN), raw_reg).cast("string")
    raw_type = F.trim(F.col("vehicle_type").cast("string"))
    capacity = F.col("capacity_kg").cast("int")

    return df.withColumns(
        {
            "vehicle_id": F.upper(F.trim(F.col("vehicle_id").cast("string"))),
            "reg_no": reg_no,
            # trim/collapse only - initcap would mangle tonnage suffixes like "7T"
            "vehicle_type": F.when(raw_type != "", F.regexp_replace(raw_type, r"\s+", " ")).cast("string"),
            "capacity_kg": F.when(capacity > 0, capacity).cast("int"),
            "is_reefer": F.col("is_reefer").cast("boolean"),
        }
    )


def quarantine_and_load_vehicles(spark, bronze_table=BRONZE_TABLE):
    """Standardize bronze vehicles, quarantine invalid records, and load silver.

    Quarantine carries every original column plus the reason(s) and the source file.
    Only hard data-quality failures are quarantined; no referential integrity is applied.
    """
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")

    raw = spark.table(bronze_table)
    standardized = standardize_vehicles(raw)

    invalid_id = F.col("vehicle_id").isNull() | (F.col("vehicle_id") == "")
    invalid_reg = F.col("reg_no").isNull()  # missing or failed the format check
    missing_type = F.col("vehicle_type").isNull()
    invalid_capacity = F.col("capacity_kg").isNull()  # missing or not a positive number

    rejected = (
        standardized.filter(invalid_id | invalid_reg | missing_type | invalid_capacity)
        .withColumn(
            "_quarantine_reason",
            F.concat_ws(
                "; ",
                F.when(invalid_id, F.lit("VEHICLE_ID")),
                F.when(invalid_reg, F.lit("REG_NO")),
                F.when(missing_type, F.lit("VEHICLE_TYPE")),
                F.when(invalid_capacity, F.lit("CAPACITY_KG")),
            ),
        )
        .withColumn("_source_file", F.coalesce(F.col("file_path"), F.lit("unknown")))
        .withColumn("_quarantined_at", F.current_timestamp())
    )

    valid = standardized.filter(~(invalid_id | invalid_reg | missing_type | invalid_capacity))

    # Keep one row per vehicle (latest load) - basic hygiene, not referential integrity.
    latest_window = Window.partitionBy("vehicle_id").orderBy(F.col("load_timestamp").desc())
    latest = (
        valid.withColumn("_version_rank", F.row_number().over(latest_window))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank")
    )

    # Silver is a clean business projection; source lineage stays with quarantine.
    silver = latest.select(
        "vehicle_id", "reg_no", "vehicle_type", "capacity_kg", "is_reefer",
    )

    rejected.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE)
    silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)

    return {
        "bronze_count": raw.count(),
        "silver_count": silver.count(),
        "quarantine_count": rejected.count(),
    }


# --- execute ---
results = quarantine_and_load_vehicles(spark)
print(
    f"bronze rows: {results['bronze_count']}  |  "
    f"valid rows -> silver: {results['silver_count']}  |  "
    f"quarantine rows: {results['quarantine_count']}"
)

print("Silver vehicles (sample):")
display(spark.table(SILVER_TABLE).orderBy("vehicle_id").limit(20))

if results["quarantine_count"] > 0:
    print("Quarantined records - reason and source file name:")
    display(
        spark.table(QUARANTINE_TABLE)
        .withColumn(
            "_source_file_name",
            F.element_at(F.split(F.col("_source_file"), "/"), -1),
        )
        .select("_quarantine_reason", "_source_file_name", "vehicle_id", "reg_no", "_source_file")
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
