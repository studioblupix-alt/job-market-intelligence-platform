# PD script: nyc311_requests
# Grain: ONE row per 311 service request (unique_key), latest version.
# Purpose: clean, typed, dashboard-ready layer (volume, SLA, backlog, repeat complaints, hotspots, DQ).
# Source: rd_azure.nyc_311  (business view on lz_raw.nyc_311, every column is text)
# Rules and assumptions are documented in nyc311_pd_requirements.xlsx (sheets: Business Rules, DQ Checks).
# Bad records are FLAGGED (dq_* columns), never deleted.
# The script ends with ONE DataFrame, exposed to the PD handler as result_df.

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

SOURCE = "rd_azure.nyc_311"

# ---- small helpers: every RD column is text, so we convert / clean explicitly -------------
def _clean(c):       # BR-17: blank, 'N/A' and 'Unspecified...' mean "not provided" -> NULL, else trimmed text
    return (f"CASE WHEN UPPER(TRIM(`{c}`)) IN ('', 'N/A') OR UPPER(TRIM(`{c}`)) LIKE 'UNSPECIFIED%' "
            f"THEN NULL ELSE TRIM(`{c}`) END")

def P(c):            # trimmed text; placeholders -> NULL
    return F.expr(_clean(c)).alias(c)

def U(c):            # trimmed, upper-case text; placeholders -> NULL
    return F.expr(f"UPPER({_clean(c)})").alias(c)

def TS(c):           # TRY_CAST to TIMESTAMP (bad value -> NULL)
    return F.expr(f"TRY_CAST(`{c}` AS TIMESTAMP)").alias(c)

def CAST(c, t):      # TRY_CAST to any type (bad value -> NULL)
    return F.expr(f"TRY_CAST(`{c}` AS {t})").alias(c)


# ---- BR-11: complaint_type -> business group (ASSUMPTION: manual mapping, extend as needed) ----
# Step 1: match on complaint_type (exact names or prefixes). Step 2: fall back to the agency. Otherwise 'Other'.
GROUPS = [
    ("Noise", [], ["NOISE"]),
    ("Parking & Vehicles", [],
        ["ILLEGAL PARKING", "BLOCKED DRIVEWAY", "ABANDONED VEHICLE", "DERELICT VEHICLE"]),
    ("Taxi & For-Hire", [],
        ["TAXI", "FOR HIRE VEHICLE", "GREEN TAXI", "LOST PROPERTY"]),
    ("Housing & Buildings",
        ["HEAT/HOT WATER", "PLUMBING", "PAINT/PLASTER", "WATER LEAK", "ELEVATOR",
         "DOOR/WINDOW", "ELECTRIC", "APPLIANCE"],
        ["UNSANITARY", "FLOORING", "BUILDING", "GENERAL CONSTRUCTION"]),
    ("Sanitation & Pests", [],
        ["DIRTY", "MISSED COLLECTION", "ILLEGAL DUMPING", "SANITATION", "LITTER", "RODENT",
         "STREET SWEEPING", "RESIDENTIAL DISPOSAL", "DEAD ANIMAL"]),
    ("Streets & Infrastructure", [],
        ["STREET CONDITION", "STREET LIGHT", "TRAFFIC SIGNAL", "SIDEWALK", "GRAFFITI",
         "CURB CONDITION", "STREET SIGN"]),
    ("Parks & Trees", [],
        ["DAMAGED TREE", "DEAD/DYING TREE", "OVERGROWN TREE", "ILLEGAL TREE",
         "ROOT/SEWER/SIDEWALK", "ANIMAL IN A PARK"]),
    ("Water & Environment", ["AIR QUALITY"],
        ["SEWER", "WATER SYSTEM", "WATER MAINTENANCE"]),
    ("Health & Food", [],
        ["FOOD ESTABLISHMENT", "FOOD POISONING", "SMOKING OR VAPING", "INDOOR AIR QUALITY"]),
    ("Public Safety & Social", [],
        ["HOMELESS", "ENCAMPMENT", "ILLEGAL FIREWORKS", "DRUG ACTIVITY", "PANHANDLING",
         "NON-EMERGENCY POLICE MATTER", "ANIMAL-ABUSE"]),
    ("Consumer & Business", [],
        ["CONSUMER COMPLAINT", "VENDOR ENFORCEMENT"]),
]

# Fallback when no complaint_type rule matches (types such as GENERAL, SAFETY, Obstruction, Lead)
AGENCY_GROUPS = [
    ("Taxi & For-Hire", ["TLC"]),
    ("Parks & Trees", ["DPR"]),
    ("Health & Food", ["DOHMH"]),
    ("Sanitation & Pests", ["DSNY"]),
    ("Water & Environment", ["DEP"]),
    ("Housing & Buildings", ["HPD", "DOB"]),
    ("Streets & Infrastructure", ["DOT", "OTI"]),
    ("Public Safety & Social", ["NYPD", "DHS"]),
    ("Consumer & Business", ["DCWP", "OOS"]),
]

def complaint_group():
    ct = F.upper(F.col("complaint_type"))
    expr = None
    for group, exact, prefixes in GROUPS:
        cond = F.lit(False)
        if exact:
            cond = cond | ct.isin(exact)
        for p in prefixes:
            cond = cond | ct.startswith(p)
        expr = F.when(cond, group) if expr is None else expr.when(cond, group)
    for group, agencies in AGENCY_GROUPS:
        expr = expr.when(F.col("agency").isin(agencies), group)
    return expr.otherwise("Other")


# ---- BR-01: keep the latest version of each request (weekly files overlap) -----------------
latest_first = Window.partitionBy("unique_key").orderBy(
    F.expr("TRY_CAST(resolution_action_updated_date AS TIMESTAMP)").desc_nulls_last(),
    F.col("_load_ts").desc(),
    F.col("_src_file_name").desc(),
)

latest = (
    spark.table(SOURCE)
    .withColumn("_rn", F.row_number().over(latest_first))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

# ---- BR-02/03/04/05: proper types, empty -> NULL, standard casing, 5-digit ZIP ------------
typed = latest.select(
    CAST("unique_key", "BIGINT"),
    TS("created_date"), TS("closed_date"), TS("due_date"), TS("resolution_action_updated_date"),
    U("agency"), P("agency_name"), P("complaint_type"), P("descriptor"), P("descriptor_2"), P("location_type"),
    F.expr("NULLIF(regexp_extract(TRIM(incident_zip), '^([0-9]{5})', 1), '')").alias("incident_zip"),
    F.expr(_clean("incident_zip")).alias("_zip_raw"),          # helper, dropped at the end
    P("incident_address"), P("street_name"), P("cross_street_1"), P("cross_street_2"),
    P("intersection_street_1"), P("intersection_street_2"),
    U("address_type"), U("city"), P("landmark"), P("facility_type"), U("status"),
    P("resolution_description"), P("community_board"), CAST("council_district", "INT"),
    P("police_precinct"), P("bbl"),
    F.when(F.col("borough").isNull() | F.upper(F.trim(F.col("borough"))).isin("", "UNSPECIFIED"), "UNKNOWN")
     .otherwise(F.upper(F.trim(F.col("borough")))).alias("borough"),
    CAST("x_coordinate_state_plane", "DOUBLE"), CAST("y_coordinate_state_plane", "DOUBLE"),
    U("open_data_channel_type"), P("park_facility_name"), U("park_borough"), P("vehicle_type"),
    P("taxi_company_borough"), P("taxi_pick_up_location"), P("bridge_highway_name"),
    P("bridge_highway_direction"), P("road_ramp"), P("bridge_highway_segment"),
    CAST("latitude", "DOUBLE"), CAST("longitude", "DOUBLE"), P("location"),
    "_src_file_name", "_run_id", "_load_ts",
)

# ---- time attributes, lifecycle / SLA, geography (BR-06/07/08/09/13/16) -------------------
created, closed, due, loaded = (F.col(c) for c in ("created_date", "closed_date", "due_date", "_load_ts"))
in_nyc = F.col("latitude").between(40.4, 41.0) & F.col("longitude").between(-74.3, -73.6)   # BR-06 (assumption)

base = typed.select(
    "*",
    F.unix_timestamp(created).alias("_created_epoch"),                         # helper, dropped at the end
    complaint_group().alias("complaint_group"),

    created.cast("date").alias("created_dt"),
    F.year(created).alias("created_year"),
    F.month(created).alias("created_month"),
    F.date_format(created, "yyyy-MM").alias("created_year_month"),
    F.date_trunc("week", created).cast("date").alias("created_week_start"),
    F.date_format(created, "EEEE").alias("created_day_of_week"),
    F.hour(created).alias("created_hour"),
    F.when(created.isNull(), F.lit(None).cast("string"))
     .when(F.hour(created).between(6, 11), "MORNING (06-12)")
     .when(F.hour(created).between(12, 17), "AFTERNOON (12-18)")
     .when(F.hour(created).between(18, 21), "EVENING (18-22)")
     .otherwise("NIGHT (22-06)").alias("hour_band"),
    F.when(F.dayofweek(created).isin(1, 7), "Y").otherwise("N").alias("is_weekend"),

    F.when(closed.isNull(), "N").otherwise("Y").alias("is_closed"),
    F.when(closed >= created,
           F.round((F.unix_timestamp(closed) - F.unix_timestamp(created)) / 3600.0, 2)).alias("resolution_hours"),
    F.when(closed.isNull(),
           F.round((F.unix_timestamp(loaded) - F.unix_timestamp(created)) / 86400.0, 1)).alias("open_age_days"),
    F.when(due.isNull(), "NO_DUE_DATE")
     .when(closed.isNotNull() & (closed <= due), "CLOSED_ON_TIME")
     .when(closed.isNotNull(), "CLOSED_LATE")
     .when(loaded > due, "OPEN_OVERDUE")
     .otherwise("OPEN_WITHIN_SLA").alias("due_status"),

    F.when(in_nyc, F.round(F.col("latitude"), 3)).alias("geo_lat_3"),
    F.when(in_nyc, F.round(F.col("longitude"), 3)).alias("geo_lon_3"),
)

# ---- BR-10 / BR-12: resolution buckets and repeat complaints (same address + type, prior 30 days)
same_address_30d = (
    Window.partitionBy("incident_address", "complaint_type")
    .orderBy("_created_epoch")
    .rangeBetween(-2592000, Window.currentRow)                                  # 30 days in seconds
)

hours = F.col("resolution_hours")
enriched = base.select(
    "*",
    F.when(F.col("is_closed") == "N", "OPEN")
     .when(hours.isNull(), "INVALID")
     .when(hours < 24, "< 1 DAY")
     .when(hours < 72, "1-3 DAYS")
     .when(hours < 168, "3-7 DAYS")
     .when(hours < 720, "7-30 DAYS")
     .otherwise("30+ DAYS").alias("resolution_bucket"),
    F.when(F.col("incident_address").isNotNull() & created.isNotNull(),
           F.count(F.lit(1)).over(same_address_30d) - 1).alias("repeat_complaints_prior_30d"),
)

# ---- BR-14: data quality flags (rows are kept, never dropped) -----------------------------
checks = {
    "dq_missing_created_date":  created.isNull(),
    "dq_missing_location":      (F.col("latitude").isNull() | F.col("longitude").isNull())
                                & F.col("incident_address").isNull() & F.col("street_name").isNull()
                                & F.col("intersection_street_1").isNull() & F.col("bridge_highway_name").isNull(),
    "dq_invalid_location":      F.col("latitude").isNotNull() & F.col("longitude").isNotNull() & F.col("geo_lat_3").isNull(),
    "dq_invalid_zip":           F.col("_zip_raw").isNotNull() & F.col("incident_zip").isNull(),
    "dq_closed_before_created": closed < created,
    "dq_future_created":        created > loaded,
}

nyc311_requests = enriched.withColumn(
    "is_repeat_complaint",
    F.when(F.col("repeat_complaints_prior_30d") >= 1, "Y").otherwise("N"),
)
for name, cond in checks.items():
    nyc311_requests = nyc311_requests.withColumn(name, F.when(cond, "Y").otherwise("N"))

nyc311_requests = (
    nyc311_requests
    .withColumn("dq_issue_count", sum(F.when(cond, 1).otherwise(0) for cond in checks.values()))
    .withColumn("_pd_load_ts", F.current_timestamp())
    .drop("_zip_raw", "_created_epoch")
)

# The PD handler picks up the result from the variable named result_df.
result_df = nyc311_requests
