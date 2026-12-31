import sys
from functools import reduce
from pyspark.sql import Window
from awsglue.utils import getResolvedOptions
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

GRAIN = ["report_date", "platform", "account", "campaign", "ad_group"]
NUMERIC_COLUMNS = ["impressions", "clicks", "spend_usd", "conversions", "revenue_usd"]

def check_negative_values(df: DataFrame) -> DataFrame:
    any_negative = reduce(lambda a, b: a | b, [F.col(c) < 0 for c in NUMERIC_COLUMNS])
    return df.filter(any_negative)

def check_clicks_exceed_impressions(df: DataFrame) -> DataFrame:
    return df.filter(F.col("clicks") > F.col("impressions"))

def check_nulls_grain(df: DataFrame) -> DataFrame:
    any_nulls = reduce(lambda a, b: a | b, [F.col(c).isNull() for c in GRAIN])
    return df.filter(any_nulls)

def check_duplicates(df: DataFrame) -> DataFrame:
    w = Window.partitionBy(*GRAIN)
    counted = df.withColumn("n", F.count("*").over(w))
    dupes = counted.filter(F.col("n") > 1)
    return dupes.drop("n")

def daily_totals(df: DataFrame) -> DataFrame:
    deduped = df.dropDuplicates(GRAIN)
    return deduped.groupBy("report_date", "platform", "account").agg(
        F.sum("impressions").alias("impressions"),
        F.sum("clicks").alias("clicks"),
        F.sum("spend_usd").alias("spend_usd"),
        F.sum("conversions").alias("conversions"),
        F.sum("revenue_usd").alias("revenue_usd")
    )

def check_silent_spend(df: DataFrame) -> DataFrame:
    totals = daily_totals(df)
    return totals.filter((F.col("spend_usd") > 0) & (F.col("conversions") == 0) & (F.col("revenue_usd") == 0))

def check_reconciliation(df: DataFrame) -> bool:
    w = Window.partitionBy(*GRAIN).orderBy("spend_usd")
    numbered = df.withColumn("rn", F.row_number().over(w))
    extras = numbered.filter(F.col("rn") > 1)
    total_spend = df.agg(F.sum("spend_usd")).first()[0]
    extras_spend = extras.agg(F.sum("spend_usd")).first()[0] or 0
    actual = daily_totals(df).agg(F.sum("spend_usd")).first()[0]

    expected = total_spend - extras_spend
    print(f"extras spend: {extras_spend:.2f}")
    return abs(actual - expected) < .01

def check_missing_days(df: DataFrame) -> DataFrame:
    # 1. Every date from first to last
    bounds = df.agg(F.min("report_date").alias("low"), F.max("report_date").alias("high"))
    dates = bounds.select(F.explode(F.sequence("low", "high")).alias("report_date"))

    # 2. Every platform and account
    platforms = df.select("platform").distinct()
    accounts = df.select("account").distinct()

    # 3. Every combo that should exist
    expected = dates.crossJoin(platforms).crossJoin(accounts)

    # 4. What actually exists, and what's missing
    actual = df.select("report_date", "platform", "account").distinct()
    return expected.join(actual, on=["report_date", "platform", "account"], how="left_anti")

def check_spend_spike(df: DataFrame) -> DataFrame:
    totals = daily_totals(df)
    w = Window.partitionBy("platform", "account").orderBy("report_date").rowsBetween(-14, -1)
    with_baseline = (
        totals.withColumn("baseline", F.avg("spend_usd").over(w))
              .withColumn("history_days", F.count("spend_usd").over(w))
    )
    return with_baseline.filter(
        (F.col("history_days") == 14) & (F.col("spend_usd") > 1.5 * F.col("baseline"))
    )


def main():
    args = getResolvedOptions(sys.argv, ["PROCESSED_PATH", "REPORTS_PATH"])
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(args["PROCESSED_PATH"])

    for name, check in[
        ("negative_values", check_negative_values),
        ("clicks_exceed_impressions", check_clicks_exceed_impressions),
        ("null_grain", check_nulls_grain),
        ("duplicates", check_duplicates),
        ("silent_spend", check_silent_spend),
        ("missing_days", check_missing_days),
        ("spend_spike", check_spend_spike)  
    ]:
        print(f"{name}: {check(df).count()} rows flagged")
    print(f"reconciliation passes: {check_reconciliation(df)}")

if __name__=="__main__":
    main()