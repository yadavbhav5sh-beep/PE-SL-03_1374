from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, BooleanType, DateType,
)


CATALOG = "SarathLog"
MASTER_TABLE = f"{CATALOG}.silver.drivers"  # driver master (never modified here)
CHANGES_TABLE = f"{CATALOG}.bronze.driver_changes"  # the two change files
DIM_TABLE = f"{CATALOG}.silver.dim_driver_history"  # new table - silver.drivers untouched
LOG_TABLE = f"{CATALOG}.ops.driver_history_log"  # run log per change file
EVENTS_TABLE = f"{CATALOG}.silver.shipment_events"  # trusted events for hub credits

# attributes that keep full history: a change to any of them creates a new version
TRACKED_ATTRS = ("home_hub", "vehicle_id", "employment_type")

DIM_SCHEMA = StructType([
    StructField("driver_id", StringType()),
    StructField("driver_name", StringType()),
    StructField("phone", StringType()),
    StructField("licence_no", StringType()),
    StructField("home_hub", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("employment_type", StringType()),
    StructField("joined_on", DateType()),
    StructField("version_no", IntegerType()),
    StructField("valid_from", DateType()),
    StructField("valid_until", DateType()),
    StructField("is_current", BooleanType()),
])

LOG_SCHEMA = StructType([
    StructField("run_ts", StringType()),  # replaced with current_timestamp() below
    StructField("file_name", StringType()),
    StructField("rows", IntegerType()),
    StructField("duplicates", IntegerType()),
    StructField("drivers_added", IntegerType()),
    StructField("versions_created", IntegerType()),
    StructField("phone_updates", IntegerType()),
    StructField("no_effect", IntegerType()),
    StructField("rejected", IntegerType()),
    StructField("applied", BooleanType()),
])


def _master_versions(master_rows):
    """Version 1 per driver from the master, valid from the driver's join date."""
    versions = {}
    for r in master_rows:
        versions[r["driver_id"]] = [{
            "driver_id": r["driver_id"],
            "driver_name": r["driver_name"],
            "phone": str(r["phone"]),
            "licence_no": r["licence_no"],
            "home_hub": r["home_hub"],
            "vehicle_id": r["vehicle_id"],
            "employment_type": r["employment_type"],
            "joined_on": r["joined_on"],
            "version_no": 1,
            "valid_from": r["joined_on"],
            "valid_until": None,
        }]
    return versions


def _apply_change(versions, ch):
    """Apply one change row to the in-memory dimension.

    Returns ADDED, VERSION, PHONE, NONE or REJECTED:
    - a driver not yet in the dimension is added;
    - a tracked-attribute (hub/vehicle/employment) change creates a new version
      valid from the change's effective date;
    - a phone-only change overwrites the phone on every version, no new version;
    - a change altering none of these attributes creates nothing;
    - a change dated earlier than the start of the driver's current version is
      not applied.
    """
    did = ch["driver_id"]
    phone = str(ch["phone"]) if ch.get("phone") is not None else None

    if did not in versions:
        versions[did] = [{
            "driver_id": did,
            "driver_name": ch["driver_name"],
            "phone": phone or "",
            "licence_no": ch["licence_no"],
            "home_hub": ch["home_hub"],
            "vehicle_id": ch["vehicle_id"],
            "employment_type": ch["employment_type"],
            "joined_on": ch["joined_on"],
            "version_no": 1,
            "valid_from": ch["effective_date"],
            "valid_until": None,
        }]
        return "ADDED"

    cur = versions[did][-1]
    if ch["effective_date"] < cur["valid_from"]:
        return "REJECTED"

    if any(ch[attr] != cur[attr] for attr in TRACKED_ATTRS):
        cur["valid_until"] = ch["effective_date"]
        versions[did].append({
            "driver_id": did,
            "driver_name": ch["driver_name"] or cur["driver_name"],
            "phone": phone or cur["phone"],
            "licence_no": ch["licence_no"] or cur["licence_no"],
            "home_hub": ch["home_hub"] or cur["home_hub"],
            "vehicle_id": ch["vehicle_id"] or cur["vehicle_id"],
            "employment_type": ch["employment_type"] or cur["employment_type"],
            "joined_on": ch["joined_on"] or cur["joined_on"],
            "version_no": cur["version_no"] + 1,
            "valid_from": ch["effective_date"],
            "valid_until": None,
        })
        return "VERSION"

    if phone is not None and phone != cur["phone"]:
        for v in versions[did]:
            v["phone"] = phone
        return "PHONE"

    return "NONE"


def _apply_file(versions, rows):
    """Apply one change file: drop exact duplicates, then apply the remaining
    changes in order of effective date."""
    stats = {
        "rows": len(rows), "duplicates": 0, "drivers_added": 0,
        "versions_created": 0, "phone_updates": 0, "no_effect": 0, "rejected": 0,
    }
    seen, unique_rows = set(), []
    for ch in rows:
        key = tuple(sorted(
            (k, str(v)) for k, v in ch.items() if k not in ("file_path", "load_timestamp")
        ))
        if key in seen:
            stats["duplicates"] += 1
        else:
            seen.add(key)
            unique_rows.append(ch)
    for ch in sorted(unique_rows, key=lambda r: (r["effective_date"], r["driver_id"])):
        outcome = _apply_change(versions, ch)
        if outcome == "ADDED":
            stats["drivers_added"] += 1
        elif outcome == "VERSION":
            stats["versions_created"] += 1
        elif outcome == "PHONE":
            stats["phone_updates"] += 1
        elif outcome == "NONE":
            stats["no_effect"] += 1
        else:
            stats["rejected"] += 1
    return stats


def run_driver_history(spark):
    """Rebuild dim_driver_history from the master plus every change file, append
    the run log, and return summary counts.

    The rebuild is a deterministic replay of all change files (sorted by file
    name, i.e. arrival order), so a repeated run produces the same dimension.
    Files already logged as applied are replayed but not logged again; a run
    with no new files logs a single repeat row and changes nothing.
    """
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.ops")

    master_rows = [r.asDict() for r in spark.table(MASTER_TABLE).collect()]
    change_rows = [r.asDict() for r in spark.table(CHANGES_TABLE).collect()]
    by_file = {}
    for ch in change_rows:
        by_file.setdefault(ch["file_path"], []).append(ch)

    # files already applied in earlier runs (idempotency); the log table may
    # not exist yet on the very first run, so check before reading it
    applied_before = set()
    if spark.catalog.tableExists(LOG_TABLE):
        applied_before = {
            r["file_name"] for r in spark.table(LOG_TABLE).filter(F.col("applied")).collect()
        }

    versions = _master_versions(master_rows)
    log_rows = []
    for file_path in sorted(by_file):  # change files in arrival order
        stats = _apply_file(versions, by_file[file_path])
        if file_path not in applied_before:
            log_rows.append({"file_name": file_path, **stats, "applied": True})
    if not log_rows:
        log_rows.append({
            "file_name": "(repeat - no new files)", "rows": 0, "duplicates": 0,
            "drivers_added": 0, "versions_created": 0, "phone_updates": 0,
            "no_effect": 0, "rejected": 0, "applied": False,
        })

    dim_rows = [v for vs in versions.values() for v in vs]
    dim_data = [
        (v["driver_id"], v["driver_name"], v["phone"], v["licence_no"], v["home_hub"],
         v["vehicle_id"], v["employment_type"], v["joined_on"], v["version_no"],
         v["valid_from"], v["valid_until"], v["valid_until"] is None)
        for v in dim_rows
    ]
    spark.createDataFrame(dim_data, schema=DIM_SCHEMA).write.mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(DIM_TABLE)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {LOG_TABLE} (
            run_ts TIMESTAMP, file_name STRING, `rows` INT, duplicates INT,
            drivers_added INT, versions_created INT, phone_updates INT,
            no_effect INT, rejected INT, applied BOOLEAN
        )
    """)
    log_data = [
        ("", r["file_name"], r["rows"], r["duplicates"], r["drivers_added"],
         r["versions_created"], r["phone_updates"], r["no_effect"], r["rejected"], r["applied"])
        for r in log_rows
    ]
    (
        spark.createDataFrame(log_data, schema=LOG_SCHEMA)
        .withColumn("run_ts", F.current_timestamp())
        .write.mode("append")
        .saveAsTable(LOG_TABLE)
    )

    return {
        "dim_rows": len(dim_rows),
        "current_rows": sum(1 for v in dim_rows if v["valid_until"] is None),
        "files_applied": sum(1 for r in log_rows if r["applied"]),
        "repeated_run": all(not r["applied"] for r in log_rows),
    }


def deliveries_by_hub(spark):
    """Deliveries credited to each hub: every DELIVERED event that carries a
    driver is linked to the version of that driver valid at the event time,
    then counted per driver and hub. Only drivers who changed hub are shown."""
    dim = spark.table(DIM_TABLE).select(
        F.col("driver_id").alias("d_driver_id"),
        F.col("home_hub").alias("d_home_hub"),
        "valid_from", "valid_until",
    )
    deliveries = (
        spark.table(EVENTS_TABLE)
        .filter((F.col("event_type") == "DELIVERED") & F.col("driver_id").isNotNull())
        .select(F.col("driver_id").alias("e_driver_id"), "event_ts")
    )
    linked = (
        deliveries.join(dim, deliveries.e_driver_id == dim.d_driver_id)
        .filter(
            (F.to_date(F.col("event_ts")) >= F.col("valid_from"))
            & (F.col("valid_until").isNull() | (F.to_date(F.col("event_ts")) < F.col("valid_until")))
        )
    )
    # drivers who changed hub have more than one hub across their versions
    hub_changers = (
        spark.table(DIM_TABLE)
        .groupBy("driver_id")
        .agg(F.countDistinct("home_hub").alias("hubs"))
        .filter(F.col("hubs") > 1)
        .select("driver_id")
    )
    per_hub = linked.groupBy(
        F.col("d_driver_id").alias("driver_id"), F.col("d_home_hub").alias("hub")
    ).agg(F.count("*").alias("deliveries"))
    return per_hub.join(hub_changers, "driver_id").orderBy("driver_id", "hub")


def _dim_digest(spark):
    """A deterministic digest of the dimension, used to prove a repeated run
    changes nothing."""
    df = spark.table(DIM_TABLE).orderBy("driver_id", "version_no")
    cols = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in df.columns]
    return df.agg(F.sum(F.crc32(F.concat_ws("||", *cols))).alias("digest")).collect()[0]["digest"]


# --- execute ---
# The first call applies the change files; the second proves a repeated run
# changes nothing (no new files -> one repeat row in the log, same dimension).
first = run_driver_history(spark)
digest_first = _dim_digest(spark)
second = run_driver_history(spark)
digest_second = _dim_digest(spark)

print(
    f"first run: dimension rows {first['dim_rows']} (current {first['current_rows']}), "
    f"files applied {first['files_applied']}"
)
print(
    f"repeated run: dimension rows {second['dim_rows']} (current {second['current_rows']}), "
    f"files applied {second['files_applied']}"
)
print(
    f"dimension unchanged after the repeated run: "
    f"{'YES' if digest_first == digest_second else 'NO'}"
)

# The dimension's total and current rows.
display(
    spark.createDataFrame(
        [
            ("dimension total rows", first["dim_rows"]),
            ("current rows", first["current_rows"]),
        ],
        "metric STRING, row_count BIGINT",
    )
)

print("Run log (ops.driver_history_log):")
display(spark.table(LOG_TABLE).orderBy(F.col("run_ts"), F.col("file_name")))

print("Deliveries credited to each hub, for each driver who changed hub:")
display(deliveries_by_hub(spark))

print("Version history of a driver who changed hub and vehicle (D011):")
display(
    spark.table(DIM_TABLE)
    .filter(F.col("driver_id") == "D011")
    .select("driver_id", "home_hub", "vehicle_id", "employment_type", "phone",
            "version_no", "valid_from", "valid_until", "is_current")
    .orderBy("version_no")
)