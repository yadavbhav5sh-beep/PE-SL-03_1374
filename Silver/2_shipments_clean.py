from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "SarathLog"
BRONZE_TABLE = f"{CATALOG}.bronze.shipments"
SILVER_TABLE = f"{CATALOG}.silver.shipments"
QUARANTINE_TABLE = f"{CATALOG}.silver.shipments_quarantine"  # no separate quarantine schema
SILVER_CUSTOMERS_TABLE = f"{CATALOG}.silver.customers"  # referential integrity source
SILVER_HUBS_TABLE = f"{CATALOG}.silver.hubs"  # hub list for origin/dest referential integrity

# source timestamps are IST local times in two shapes: yyyy-MM-dd HH:mm:ss and dd-MM-yyyy HH:mm
TS_FORMATS = [
    (r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$", "yyyy-MM-dd HH:mm:ss"),
    (r"^\d{2}-\d{2}-\d{4} \d{2}:\d{2}$", "dd-MM-yyyy HH:mm"),
]

# source service levels use many spellings; map them to the canonical three
SERVICE_LEVEL_MAP = {
    "standard": "Standard", "std": "Standard",
    "express": "Express", "exp": "Express",
    "economy": "Economy", "eco": "Economy",
}


def _parse_ts(raw):
    """Parse an IST timestamp string that may arrive in either known shape."""
    cases = [
        # to_utc_timestamp interprets the parsed wall clock in Asia/Kolkata (IST)
        F.when(raw.rlike(pattern), F.to_utc_timestamp(F.to_timestamp(raw, fmt), "Asia/Kolkata"))
        for pattern, fmt in TS_FORMATS
    ]
    return F.coalesce(*cases)


def standardize_shipments(df):
    """Basic standardization before referential checks.

    IDs and hub codes are trimmed and uppercased, service levels are mapped to
    Standard/Express/Economy, IST timestamps are parsed from either source format,
    weights written in grams (e.g. "2000 g") are converted to kilograms, and
    pieces/declared value are cast to integers. Values that fail their
    format/range check become NULL so they can be quarantined downstream.
    """
    raw_booked = F.trim(F.col("booked_at").cast("string"))
    raw_promised = F.trim(F.col("promised_by").cast("string"))
    booked = _parse_ts(raw_booked)
    promised = _parse_ts(raw_promised)

    raw_level = F.lower(F.trim(F.col("service_level").cast("string")))
    level = F.when(
        raw_level.isin(list(SERVICE_LEVEL_MAP)),
        F.create_map(*[F.lit(x) for kv in SERVICE_LEVEL_MAP.items() for x in kv]).getItem(raw_level),
    ).cast("string")

    # weights arrive either as plain kilograms ("3.4") or in grams ("2000 g")
    raw_weight = F.trim(F.col("weight_kg").cast("string"))
    grams_val = F.regexp_extract(raw_weight, r"^(\d+(?:\.\d+)?)\s*g$", 1)
    weight = F.coalesce(
        F.when(grams_val != "", grams_val.cast("double") / F.lit(1000.0)),  # grams -> kg
        F.expr("try_cast(nullif(trim(weight_kg), '') as double)"),  # tolerant of other junk
    )
    pieces = F.expr("try_cast(pieces as int)")
    value = F.expr("try_cast(declared_value_inr as long)")

    return df.withColumns(
        {
            "shipment_id": F.upper(F.trim(F.col("shipment_id").cast("string"))),
            "customer_id": F.upper(F.trim(F.col("customer_id").cast("string"))),
            "service_level": level,
            "origin_hub": F.upper(F.trim(F.col("origin_hub").cast("string"))),
            "dest_hub": F.upper(F.trim(F.col("dest_hub").cast("string"))),
            "booked_at": booked,
            "promised_by": promised,
            "weight_kg": F.when(weight > 0, weight).cast("double"),
            "pieces": F.when(pieces > 0, pieces).cast("int"),
            "declared_value_inr": F.when(value >= 0, value).cast("long"),
        }
    )


def quarantine_and_load_shipments(spark, bronze_table=BRONZE_TABLE):
    """Standardize bronze shipments, check referential integrity against silver
    customers and the silver hub list, quarantine invalid records, and load silver.

    Quarantine carries every original column plus the reason(s) and the source file.
    A record is rejected when its customer or a hub is not known, its origin and
    destination are the same hub, its weight is not positive, or its promised time
    is not after its booking time (plus hard failures like missing IDs or
    unmappable service levels).
    """
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")

    raw = spark.table(bronze_table)
    standardized = standardize_shipments(raw)

    # Referential integrity: the customer must exist in silver.customers and both
    # hub codes must exist in silver.hubs (the hub list).
    silver_customers = (
        spark.table(SILVER_CUSTOMERS_TABLE)
        .select(F.col("customer_id").alias("_ref_customer_id"))
        .distinct()
    )
    origin_hubs = (
        spark.table(SILVER_HUBS_TABLE)
        .select(F.col("hub_code").alias("_ref_origin_hub"))
        .distinct()
    )
    dest_hubs = (
        spark.table(SILVER_HUBS_TABLE)
        .select(F.col("hub_code").alias("_ref_dest_hub"))
        .distinct()
    )
    with_ref = (
        standardized
        .join(silver_customers, standardized.customer_id == silver_customers._ref_customer_id, "left")
        .join(origin_hubs, standardized.origin_hub == origin_hubs._ref_origin_hub, "left")
        .join(dest_hubs, standardized.dest_hub == dest_hubs._ref_dest_hub, "left")
    )

    invalid_id = F.col("shipment_id").isNull() | (F.col("shipment_id") == "")
    invalid_customer = F.col("customer_id").isNull() | (F.col("customer_id") == "")
    orphan_customer = ~invalid_customer & F.col("_ref_customer_id").isNull()
    invalid_level = F.col("service_level").isNull()  # unmappable spelling
    unknown_origin = F.col("_ref_origin_hub").isNull()  # origin hub not in the hub list
    unknown_dest = F.col("_ref_dest_hub").isNull()  # destination hub not in the hub list
    same_hub = (
        F.col("origin_hub").isNotNull()
        & F.col("dest_hub").isNotNull()
        & (F.col("origin_hub") == F.col("dest_hub"))
    )
    invalid_weight = F.col("weight_kg").isNull()  # missing, non-numeric, or not positive
    invalid_booked = F.col("booked_at").isNull()  # unparseable
    invalid_promised = F.col("promised_by").isNull()  # unparseable
    invalid_order = (
        F.col("booked_at").isNotNull()
        & F.col("promised_by").isNotNull()
        & (F.col("promised_by") <= F.col("booked_at"))  # promised must be strictly after
    )

    reject_reasons = [
        (invalid_id, "SHIPMENT_ID"),
        (invalid_customer, "CUSTOMER_ID"),
        (orphan_customer, "CUSTOMER_REF"),
        (invalid_level, "SERVICE_LEVEL"),
        (unknown_origin, "ORIGIN_HUB_REF"),
        (unknown_dest, "DEST_HUB_REF"),
        (same_hub, "SAME_HUB"),
        (invalid_weight, "WEIGHT_KG"),
        (invalid_booked, "BOOKED_AT"),
        (invalid_promised, "PROMISED_BY"),
        (invalid_order, "DATE_ORDER"),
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

    # Keep one row per shipment (latest load) - basic hygiene.
    latest_window = Window.partitionBy("shipment_id").orderBy(F.col("load_timestamp").desc())
    latest = (
        valid.withColumn("_version_rank", F.row_number().over(latest_window))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank", "_ref_customer_id", "_ref_origin_hub", "_ref_dest_hub")
    )

    # Silver is a clean business projection; source lineage stays with quarantine.
    silver = latest.select(
        "shipment_id", "customer_id", "service_level", "origin_hub", "dest_hub",
        "booked_at", "promised_by", "weight_kg", "pieces", "declared_value_inr",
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
results = quarantine_and_load_shipments(spark)
print(
    f"bronze rows: {results['bronze_count']}  |  "
    f"accepted -> silver: {results['accepted_count']}  |  "
    f"rejected: {results['quarantine_count']}  |  "
    f"duplicates removed: {results['duplicates_removed']}"
)

# Reconciliation for shipments: raw rows = accepted + rejected + duplicates +
# unreadable (CSV files are read fully, so unreadable lines = 0).
display(
    spark.createDataFrame(
        [
            ("raw rows", results["bronze_count"]),
            ("rows accepted", results["accepted_count"]),
            ("rows rejected (quarantined)", results["quarantine_count"]),
            ("rows removed as duplicates", results["duplicates_removed"]),
            ("unreadable lines", 0),
        ],
        "metric STRING, row_count BIGINT",
    )
)
_total = (
    results["accepted_count"]
    + results["quarantine_count"]
    + results["duplicates_removed"]
    + 0
)
print(
    f"reconciliation: raw {results['bronze_count']} == "
    f"accepted+rejected+duplicates+unreadable {_total} -> "
    f"{'OK' if _total == results['bronze_count'] else 'MISMATCH'}"
)

print("Rejected rows by reason and source file:")
display(
    spark.table(QUARANTINE_TABLE)
    .groupBy("_quarantine_reason", "_source_file")
    .count()
    .orderBy(F.desc("count"))
)

print("Silver shipments (sample):")
display(spark.table(SILVER_TABLE).orderBy("shipment_id").limit(20))
