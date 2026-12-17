from pyspark.sql import functions as F
from pyspark.sql.window import Window


CATALOG = "SarathLog"
BRONZE_TABLE = f"{CATALOG}.bronze.shipment_events"
SILVER_TABLE = f"{CATALOG}.silver.shipment_events"
QUARANTINE_TABLE = f"{CATALOG}.silver.shipment_events_quarantine"  # no separate quarantine schema
SILVER_SHIPMENTS_TABLE = f"{CATALOG}.silver.shipments"  # trusted shipments - referential integrity source
STATUS_TABLE = f"{CATALOG}.silver.shipment_status"  # current status per shipment

# valid event types after uppercasing
EVENT_TYPES = [
    "PICKED_UP", "DEPARTED_HUB", "ARRIVED_HUB",
    "OUT_FOR_DELIVERY", "DELIVERED", "DELIVERY_FAILED",
]


def standardize_shipment_events(df):
    """Basic standardization before referential checks.

    IDs and hub codes are trimmed and uppercased, event types are uppercased to
    the canonical set (unknown types become NULL), and the ISO-8601 event time
    (written with either a +05:30 IST offset or a Z UTC offset) is converted to
    a timestamp. Values that fail their format check become NULL so they can be
    quarantined downstream.
    """
    raw_type = F.upper(F.trim(F.col("event_type").cast("string")))

    std = df.withColumns(
        {
            "event_id": F.upper(F.trim(F.col("event_id").cast("string"))),
            "shipment_id": F.upper(F.trim(F.col("shipment_id").cast("string"))),
            "event_type": F.when(raw_type.isin(EVENT_TYPES), raw_type).cast("string"),
            "hub_code": F.upper(F.trim(F.col("hub_code").cast("string"))),
            "driver_id": F.upper(F.trim(F.col("driver_id").cast("string"))),
            "vehicle_id": F.upper(F.trim(F.col("vehicle_id").cast("string"))),
            "device_id": F.upper(F.trim(F.col("device_id").cast("string"))),
        }
    )

    # event_ts is still the raw ISO-8601 string here: yyyy-MM-ddTHH:mm:ssZ or +05:30
    raw_ts = F.trim(F.col("event_ts").cast("string"))
    return std.withColumn(
        "event_ts",
        F.when(
            raw_ts.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$"),
            F.to_timestamp(raw_ts, "yyyy-MM-dd'T'HH:mm:ssXXX"),
        ).cast("timestamp"),
    )


def quarantine_and_load_events(spark, bronze_table=BRONZE_TABLE):
    """Standardize bronze tracking events, check referential integrity against
    the trusted shipments table, quarantine invalid records, and load silver.

    A line that cannot be read (no event id at all) is quarantined as
    UNREADABLE_LINE. A readable event is rejected when its time is later than
    the end of the delivery period of the file it arrived in (the file's
    ingestion time), when its shipment is not in the trusted shipments table,
    when its type is unknown, or when its time cannot be parsed.
    """
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")

    raw = spark.table(bronze_table)
    standardized = standardize_shipment_events(raw)

    # Referential integrity: the event's shipment must exist in the trusted shipments.
    silver_shipments = (
        spark.table(SILVER_SHIPMENTS_TABLE)
        .select(F.col("shipment_id").alias("_ref_shipment_id"))
        .distinct()
    )
    with_ref = standardized.join(
        silver_shipments,
        standardized.shipment_id == silver_shipments._ref_shipment_id,
        "left",
    )

    # a line that cannot be read has no event id at all
    unreadable_line = F.col("event_id").isNull() | (F.col("event_id") == "")
    readable = ~unreadable_line
    unknown_shipment = readable & (
        F.col("shipment_id").isNull() | F.col("_ref_shipment_id").isNull()
    )
    invalid_type = readable & F.col("event_type").isNull()  # unknown event type
    invalid_ts = readable & F.col("event_ts").isNull()  # unparseable event time
    # the delivery period of a file ends when the file is ingested (load_timestamp)
    late_event = (
        readable
        & F.col("event_ts").isNotNull()
        & (F.col("event_ts") > F.col("load_timestamp"))
    )

    reject_reasons = [
        (unknown_shipment, "SHIPMENT_REF"),
        (invalid_type, "EVENT_TYPE"),
        (invalid_ts, "EVENT_TS"),
        (late_event, "EVENT_LATE"),
    ]
    any_reject = F.lit(False)
    for cond, _ in reject_reasons:
        any_reject = any_reject | cond

    reason_cols = [F.when(cond, F.lit(name)) for cond, name in reject_reasons]
    rejected = (
        with_ref.filter(readable & any_reject)
        .withColumn("_quarantine_reason", F.concat_ws("; ", *reason_cols))
        .withColumn("_source_file", F.coalesce(F.col("file_path"), F.lit("unknown")))
        .withColumn("_quarantined_at", F.current_timestamp())
    )
    unreadable = (
        with_ref.filter(unreadable_line)
        .withColumn("_quarantine_reason", F.lit("UNREADABLE_LINE"))
        .withColumn("_source_file", F.coalesce(F.col("file_path"), F.lit("unknown")))
        .withColumn("_quarantined_at", F.current_timestamp())
    )
    quarantine = rejected.unionByName(unreadable)

    valid = with_ref.filter(readable & ~any_reject)

    # Keep one row per event (latest load) - basic hygiene.
    latest_window = Window.partitionBy("event_id").orderBy(F.col("load_timestamp").desc())
    latest = (
        valid.withColumn("_version_rank", F.row_number().over(latest_window))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank", "_ref_shipment_id")
    )

    # Silver is a clean business projection; source lineage stays with quarantine.
    silver = latest.select(
        "event_id", "shipment_id", "event_type", "event_ts",
        "hub_code", "driver_id", "vehicle_id", "device_id",
    )

    quarantine.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE)
    silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)

    bronze_rows = raw.count()
    rejected_rows = rejected.count()
    unreadable_rows = unreadable.count()
    silver_rows = silver.count()
    return {
        "bronze_count": bronze_rows,
        "accepted_count": silver_rows,
        "rejected_count": rejected_rows,
        "unreadable_count": unreadable_rows,
        "duplicates_removed": bronze_rows - rejected_rows - unreadable_rows - silver_rows,
    }


def build_shipment_status(spark):
    """One row per shipment: current status (the type of its latest event by
    event time), delivery time (its first DELIVERED event), and failed attempts
    (its DELIVERY_FAILED events)."""
    events = spark.table(SILVER_TABLE)
    per_shipment = events.groupBy("shipment_id").agg(
        F.max(F.struct("event_ts", "event_type")).alias("_latest"),
        F.min(F.when(F.col("event_type") == "DELIVERED", F.col("event_ts"))).alias("delivery_time"),
        F.count(F.when(F.col("event_type") == "DELIVERY_FAILED", F.lit(1))).alias("failed_attempts"),
    )
    status = (
        spark.table(SILVER_SHIPMENTS_TABLE)
        .select("shipment_id")
        .join(per_shipment, "shipment_id", "left")
        .select(
            "shipment_id",
            F.col("_latest.event_type").alias("current_status"),
            F.col("_latest.event_ts").alias("latest_event_ts"),
            "delivery_time",
            F.coalesce(F.col("failed_attempts"), F.lit(0)).cast("long").alias("failed_attempts"),
        )
    )
    status.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(STATUS_TABLE)
    return status


# --- execute ---
results = quarantine_and_load_events(spark)
print(
    f"bronze rows: {results['bronze_count']}  |  "
    f"accepted -> silver: {results['accepted_count']}  |  "
    f"rejected: {results['rejected_count']}  |  "
    f"duplicates removed: {results['duplicates_removed']}  |  "
    f"unreadable lines: {results['unreadable_count']}"
)

# Reconciliation for events: raw = accepted + rejected + duplicates + unreadable.
display(
    spark.createDataFrame(
        [
            ("raw rows", results["bronze_count"]),
            ("accepted", results["accepted_count"]),
            ("rejected (quarantined)", results["rejected_count"]),
            ("duplicates removed", results["duplicates_removed"]),
            ("unreadable lines", results["unreadable_count"]),
        ],
        "metric STRING, row_count BIGINT",
    )
)
_total = (
    results["accepted_count"]
    + results["rejected_count"]
    + results["duplicates_removed"]
    + results["unreadable_count"]
)
print(
    f"reconciliation: raw {results['bronze_count']} == "
    f"accepted+rejected+duplicates+unreadable {_total} -> "
    f"{'OK' if _total == results['bronze_count'] else 'MISMATCH'}"
)

print("Rejected and unreadable rows by reason and source file:")
display(
    spark.table(QUARANTINE_TABLE)
    .groupBy("_quarantine_reason", "_source_file")
    .count()
    .orderBy(F.desc("count"))
)

print("Number of shipments in each current status:")
status = build_shipment_status(spark)
display(
    status.groupBy(
        F.coalesce(F.col("current_status"), F.lit("NO_EVENTS")).alias("current_status")
    )
    .count()
    .orderBy(F.desc("count"))
)

print("Silver shipment events (sample):")
display(spark.table(SILVER_TABLE).orderBy("event_id").limit(20))