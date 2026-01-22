from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, sum as _sum
from pyspark.sql.types import StructType, StructField, DoubleType, BooleanType, StringType, TimestampType

KAFKA_BROKER = "kafka:9092"
HDFS_OUT = "hdfs://namenode:9000/user/jovyan/weather_agg_csv"

def main():
    spark = (
        SparkSession.builder
        .appName("WeatherAggregationToHDFS")
        .master("spark://spark-master:7077")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("temperature", DoubleType(), True),
        StructField("windspeed", DoubleType(), True),
        StructField("temp_f", DoubleType(), True),
        StructField("high_wind_alert", BooleanType(), True),
        StructField("time", StringType(), True),
    ])

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", "weather_transformed")
        .option("startingOffsets", "earliest")
        .load()
    )

    json_df = raw_df.selectExpr("CAST(value AS STRING) as json")
    parsed = json_df.select(from_json(col("json"), schema).alias("data")).select("data.*")
    parsed = parsed.withColumn("event_time", col("time").cast(TimestampType()))

    agg = parsed.groupBy(window(col("event_time"), "1 minute")).agg(
        avg("temperature").alias("avg_temp_c"),
        _sum(col("high_wind_alert").cast("int")).alias("alert_count"),
    )

    # Ecriture en fichiers parquet/csv-like en streaming
    # (Parquet est très standard en big data; si ton prof exige CSV, dis-moi et je te fais l'option CSV)
    query = (
        agg.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", HDFS_OUT)
        .option("checkpointLocation", HDFS_OUT + "_checkpoint")
        .start()
    )

    query.awaitTermination()

if __name__ == "__main__":
    main()
