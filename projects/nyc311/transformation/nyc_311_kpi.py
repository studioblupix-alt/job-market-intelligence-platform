# PD script: nyc311_daily_kpi
# Grain: one row per created_dt x borough x complaint_group x agency (cohort of requests created that day).
# Source: pd_reporting.nyc_311 (one row per request, typed and flagged).
# Feeds dashboard KPIs K01 to K06, K10, K12 (see nyc311_pd_requirements.xlsx, sheet 'Dashboard KPIs').
# Counts describe the CURRENT state of the requests created that day (closed so far, still open, overdue, etc.).
# The result is exposed to the PD handler as result_df.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

SOURCE = "pd_reporting.nyc_311"


def count_if(condition):
    """Number of rows where the condition is true."""
    return F.sum(F.when(condition, 1).otherwise(0))


def pct(numerator, denominator):
    """Percentage with 1 decimal; NULL when the denominator is 0."""
    return F.when(denominator > 0, F.round(100.0 * numerator / denominator, 1))


detail = spark.table(SOURCE).filter(F.col("created_dt").isNotNull())

due_status = F.col("due_status")
is_closed = F.col("is_closed") == "Y"
is_open = F.col("is_closed") == "N"
on_time = due_status == "CLOSED_ON_TIME"
late = due_status == "CLOSED_LATE"
overdue = due_status == "OPEN_OVERDUE"
repeat = F.col("is_repeat_complaint") == "Y"

total = F.count(F.lit(1))
judged_closed = count_if(due_status.isin("CLOSED_ON_TIME", "CLOSED_LATE"))   # closed requests that have a due date

nyc_311_kpi = (
    detail
    .groupBy("created_dt", "borough", "complaint_group", "agency")
    .agg(
        # volume and closure
        total.alias("total_requests"),
        count_if(is_closed).alias("closed_requests"),
        count_if(is_open).alias("open_requests"),
        pct(count_if(is_closed), total).alias("closure_rate_pct"),

        # SLA (only requests that have a due date can be judged)
        count_if(due_status != "NO_DUE_DATE").alias("requests_with_due_date"),
        count_if(on_time).alias("closed_on_time"),
        count_if(late).alias("closed_late"),
        count_if(overdue).alias("open_overdue"),
        pct(count_if(on_time), judged_closed).alias("sla_compliance_pct"),

        # speed (percentiles, not just an average; open requests have no resolution time)
        F.round(F.percentile_approx("resolution_hours", 0.5), 2).alias("median_resolution_hours"),
        F.round(F.percentile_approx("resolution_hours", 0.9), 2).alias("p90_resolution_hours"),
        F.round(F.avg("open_age_days"), 1).alias("avg_open_age_days"),

        # repeat complaints
        count_if(repeat).alias("repeat_complaint_requests"),
        pct(count_if(repeat), total).alias("repeat_rate_pct"),

        # data quality
        count_if(F.col("geo_lat_3").isNotNull()).alias("located_requests"),
        count_if(F.col("dq_issue_count") > 0).alias("dq_issue_requests"),
    )
)

# The PD handler picks up the result from the variable named result_df.
result_df = nyc_311_kpi
