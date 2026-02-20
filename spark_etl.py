from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit, to_date, date_format
import os

# Environment variables for MinIO
MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', 'minio:9000')
MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY', 'minioadmin')

def get_spark_session(app_name="ETLJob"):
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{MINIO_ENDPOINT}") \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()
    return spark

def bronze_to_silver(spark, execution_date):
    bronze_path = f"s3a://bronze/events_{execution_date}.json"
    df = spark.read.json(bronze_path)
    # Basic cleaning and type casting
    df_clean = df \
        .withColumn("event_timestamp", to_date(col("event_timestamp"))) \
        .withColumn("price", col("price").cast("double")) \
        .withColumn("product_id", col("product_id").cast("integer"))
    # Add partition columns
    df_part = df_clean \
        .withColumn("year", date_format(col("event_timestamp"), "yyyy")) \
        .withColumn("month", date_format(col("event_timestamp"), "MM")) \
        .withColumn("day", date_format(col("event_timestamp"), "dd"))
    silver_path = f"s3a://silver/{execution_date}/"
    df_part.write \
        .mode("overwrite") \
        .partitionBy("year", "month", "day") \
        .parquet(silver_path)
    return silver_path

def silver_to_gold(spark, execution_date):
    silver_path = f"s3a://silver/{execution_date}/"
    df = spark.read.parquet(silver_path)
    # Example aggregations
    dau = df.groupBy("event_date").agg({"user_id": "count"}).withColumnRenamed("count(user_id)", "daily_active_users")
    top_products = df.filter(col("event_type") == "purchase") \
        .groupBy("product_id") \
        .agg({"price": "sum"}) \
        .withColumnRenamed("sum(price)", "revenue") \
        .orderBy(col("revenue").desc())
    # Write gold data
    gold_path = f"s3a://gold/{execution_date}/"
    dau.write.mode("overwrite").parquet(gold_path + "dau/")
    top_products.write.mode("overwrite").parquet(gold_path + "top_products/")
    return gold_path

def main():
    import sys
    if len(sys.argv) != 2:
        print("Usage: spark_etl.py <YYYY-MM-DD>")
        sys.exit(1)
    execution_date = sys.argv[1]
    spark = get_spark_session()
    silver_path = bronze_to_silver(spark, execution_date)
    gold_path = silver_to_gold(spark, execution_date)
    print(f"Silver data written to {silver_path}")
    print(f"Gold data written to {gold_path}")
    spark.stop()

if __name__ == "__main__":
    main()
