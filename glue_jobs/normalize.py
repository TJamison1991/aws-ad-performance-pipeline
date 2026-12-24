"""
Glue job: normalize raw Meta, Google Ads and TikTok JSON into one
unified table and write it as partitioned Parquet.

Arguments:
    --RAW_PATH      folder or S3 path holding meta/, google/, tiktok/
    --OUTPUT_PATH   where to write the Parquet output
"""
import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def read_platform(spark: SparkSession, path: str, rows_key: str) -> DataFrame:
    """Read every JSON file in `path` and explode its rows into a `row` column."""
    raw = spark.read.json(path, multiLine=True)
    return raw.select(F.explode(rows_key).alias("row"))


def normalize_meta(rows: DataFrame) -> DataFrame:
    return rows.select(
        F.col("row.date_start").cast("date").alias("report_date"),
        F.lit("meta").alias("platform"),
        F.col("row.account_name").alias("account"),
        F.col("row.campaign_name").alias("campaign"),
        F.col("row.adset_name").alias("ad_group"),
        F.col("row.impressions").cast("int").alias("impressions"),
        F.col("row.inline_link_clicks").cast("int").alias("clicks"),
        F.col("row.spend").cast("double").alias("spend_usd"),
        F.coalesce(F.filter("row.actions", lambda x: x["action_type"] == "purchase")[0]["value"].cast("double"), F.lit(0.0)).alias("conversions"),
        F.coalesce(F.filter("row.action_values", lambda x: x["action_type"] == "purchase")[0]["value"].cast("double"), F.lit(0.0)).alias("revenue_usd")
    )


def normalize_google(rows: DataFrame) -> DataFrame:
    return rows.select(
        F.col("row.segments.date").cast("date").alias("report_date"),
        F.lit("google").alias("platform"),
        F.col("row.customer.descriptiveName").alias("account"),
        F.col("row.campaign.name").alias("campaign"),
        F.col("row.adGroup.name").alias("ad_group"),
        F.col("row.metrics.impressions").cast("int").alias("impressions"),
        F.col("row.metrics.clicks").cast("int").alias("clicks"),
        (F.col("row.metrics.costMicros").cast("double")/1000000).alias("spend_usd"),
        F.col("row.metrics.conversions").cast("double").alias("conversions"),
        F.col("row.metrics.conversionsValue").cast("double").alias("revenue_usd")
    )


def normalize_tiktok(rows: DataFrame) -> DataFrame:
    return rows.select(
        F.col("row.dimensions.stat_time_day").cast("date").alias("report_date"),
        F.lit("tiktok").alias("platform"),
        F.col("row.dimensions.advertiser_name").alias("account"),
        F.col("row.metrics.campaign_name").alias("campaign"),
        F.col("row.metrics.adgroup_name").alias("ad_group"),
        F.col("row.metrics.impressions").cast("int").alias("impressions"),
        F.col("row.metrics.clicks").cast("int").alias("clicks"),
        F.col("row.metrics.spend").cast("double").alias("spend_usd"),
        F.col("row.metrics.complete_payment").cast("double").alias("conversions"),
        F.col("row.metrics.total_complete_payment_value").cast("double").alias("revenue_usd")
    )


def build_unified(spark: SparkSession, raw_path: str) -> DataFrame:
    meta = normalize_meta(read_platform(spark, f"{raw_path}/meta/*/*.json", "data"))
    google = normalize_google(read_platform(spark, f"{raw_path}/google/*/*.json", "results"))
    tiktok = normalize_tiktok(read_platform(spark, f"{raw_path}/tiktok/*/*.json", "data.list"))
    return meta.unionByName(google).unionByName(tiktok)


def main():
    args = getResolvedOptions(sys.argv, ["RAW_PATH", "OUTPUT_PATH"])

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    unified = build_unified(spark, args["RAW_PATH"])

    (
        unified.write
        .mode("overwrite")
        .partitionBy("platform", "report_date")
        .parquet(args["OUTPUT_PATH"])
    )
    print(f"Wrote {unified.count()} rows to {args['OUTPUT_PATH']}")


if __name__ == "__main__":
    main()