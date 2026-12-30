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

def main():
    args = getResolvedOptions(sys.argv, ["PROCESSED_PATH", "REPORTS_PATH"])
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(args["PROCESSED_PATH"])

    for name, check in[
        ("negative_values", check_negative_values),
        ("clicks_exceed_impressions", check_clicks_exceed_impressions),
        ("null_grain", check_nulls_grain),
        ("duplicates", check_duplicates)  
    ]:
        print(f"{name}: {check(df).count()} rows flagged")

if __name__=="__main__":
    main()