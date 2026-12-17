from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "SarathLog"
BRONZE_TABLE = f"{CATALOG}.bronze.drivers"
SILVER_TABLE = f"{CATALOG}.silver.drivers"
QUARANTINE_TABLE = f"{CATALOG}.silver.drivers_quarantine"  # no separate quarantine schema
SILVER_VEHICLES_TABLE = f"{CATALOG}.silver.vehicles"  # referential integrity source

# Indian driving licence: 2 letters + 13 digits (after uppercasing, spaces removed)
LICENCE_NO_PATTERN = r"^[A-Z]{2}[0-9]{13}$"
# Indian mobile number: 10 digits starting 6-9
PHONE_PATTERN = r"^[6-9][0-9]{9}$"


def standardize_drivers(df):
    """Basic standardization before referential checks.

    IDs, hub and vehicle codes are trimmed and uppercased, names are trimmed
    with collapsed whitespace, licence numbers are uppercased with spaces
    removed, phones are validated as 10-digit Indian mobiles (stored as
    strings), and the joined date is cast to a date. Values that fail their
    format check become NULL so they can be quarantined downstream.
    """
    raw_licence = F.upper(F.regexp_replace(F.trim(F.col("licence_no").cast("string")), r"\s+", ""))
    raw_phone = F.trim(F.col("phone").cast("string"))
    raw_name = F.trim(F.col("driver_name").cast("string"))

    return df.withColumns(
        {
            "driver_id": F.upper(F.trim(F.col("driver_id").cast("string"))),
            "driver_name": F.when(raw_name != "", F.regexp_replace(raw_name, r"\s+", " ")).cast("string"),
            "phone": F.when(raw_phone.rlike(PHONE_PATTERN), raw_phone).cast("string"),
            "licence_no": F.when(raw_licence.rlike(LICENCE_NO_PATTERN), raw_licence).cast("string"),
            "home_hub": F.upper(F.trim(F.col("home_hub").cast("string"))),
            "vehicle_id": F.upper(F.trim(F.col("vehicle_id").cast("string"))),
            "employment_type": F.initcap(F.regexp_replace(F.trim(F.col("employment_type").cast("string")), r"\s+", " ")).cast("string"),
            "joined_on": F.expr("try_cast(nullif(trim(cast(joined_on as string)), '') as date)"),
        }
    )


def quarantine_and_load_drivers(spark, bronze_table=BRONZE_TABLE):
    """Standardize bronze drivers, check referential integrity against silver
    vehicles, quarantine invalid records, and load silver.

    Quarantine carries every original column plus the reason(s) and the source file.
    Hard data-quality failures and vehicle IDs missing from silver.vehicles are
    quarantined.
    """
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")

    raw = spark.table(bronze_table)
    standardized = standardize_drivers(raw)

    # Referential integrity: the driver's vehicle must exist in silver.vehicles.
    silver_vehicles = (
        spark.table(SILVER_VEHICLES_TABLE)
        .select(F.col("vehicle_id").alias("_ref_vehicle_id"))
        .distinct()
    )
    with_ref = standardized.join(
        silver_vehicles,
        standardized.vehicle_id == silver_vehicles._ref_vehicle_id,
        "left",
    )

    invalid_id = F.col("driver_id").isNull() | (F.col("driver_id") == "")
    missing_name = F.col("driver_name").isNull()
    invalid_phone = F.col("phone").isNull()  # missing or not a valid Indian mobile
    invalid_licence = F.col("licence_no").isNull()  # missing or wrong format
    missing_hub = F.col("home_hub").isNull() | (F.col("home_hub") == "")
    invalid_vehicle = F.col("vehicle_id").isNull() | (F.col("vehicle_id") == "")
    orphan_vehicle = ~invalid_vehicle & F.col("_ref_vehicle_id").isNull()
    invalid_type = F.col("employment_type").isNull()
    invalid_joined = F.col("joined_on").isNull()  # missing or unparseable

    reject_reasons = [
        (invalid_id, "DRIVER_ID"),
        (missing_name, "DRIVER_NAME"),
        (invalid_phone, "PHONE"),
        (invalid_licence, "LICENCE_NO"),
        (missing_hub, "HOME_HUB"),
        (invalid_vehicle, "VEHICLE_ID"),
        (orphan_vehicle, "VEHICLE_REF"),
        (invalid_type, "EMPLOYMENT_TYPE"),
        (invalid_joined, "JOINED_ON"),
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

    # Keep one row per driver (latest load) - basic hygiene.
    latest_window = Window.partitionBy("driver_id").orderBy(F.col("load_timestamp").desc())
    latest = (
        valid.withColumn("_version_rank", F.row_number().over(latest_window))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank", "_ref_vehicle_id")
    )

    # Silver is a clean business projection; source lineage stays with quarantine.
    silver = latest.select(
        "driver_id", "driver_name", "phone", "licence_no", "home_hub",
        "vehicle_id", "employment_type", "joined_on",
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
results = quarantine_and_load_drivers(spark)
print(
    f"bronze rows: {results['bronze_count']}  |  "
    f"accepted -> silver: {results['accepted_count']}  |  "
    f"rejected: {results['quarantine_count']}  |  "
    f"duplicates removed: {results['duplicates_removed']}"
)

# Rows accepted, rejected, and removed as duplicates for drivers.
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

print("Silver drivers (sample):")
display(spark.table(SILVER_TABLE).orderBy("driver_id").limit(20))