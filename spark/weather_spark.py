from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, sum as _sum
from pyspark.sql.types import StructType, StructField, DoubleType, BooleanType, StringType, TimestampType
from hdfs import InsecureClient
import io
import datetime

KAFKA_BROKER = "kafka:9092"
HDFS_WEB = "http://namenode:9870"
HDFS_DIR = "/user/jovyan/weather_agg_csv"

def main():
    spark = SparkSession.builder \
        .appName("WeatherAggregationToHDFS") \
        .master("spark://spark-master:7077") \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.1"
        ) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("temperature", DoubleType(), True),
        StructField("windspeed", DoubleType(), True),
        StructField("temp_f", DoubleType(), True),
        StructField("high_wind_alert", BooleanType(), True),
        StructField("time", StringType(), True),
    ])

    raw_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", "weather_transformed") \
        .option("startingOffsets", "earliest") \
        .load()

    json_df = raw_df.selectExpr("CAST(value AS STRING) as json")
    parsed = json_df.select(from_json(col("json"), schema).alias("data")).select("data.*")
    parsed = parsed.withColumn("event_time", col("time").cast(TimestampType()))

    agg = parsed.groupBy(window(col("event_time"), "1 minute")).agg(
        avg("temperature").alias("avg_temp_c"),
        _sum(col("high_wind_alert").cast("int")).alias("alert_count")
    )

    client = InsecureClient(HDFS_WEB, user="root")
    client.makedirs(HDFS_DIR)

    def upload_batch(df, batch_id: int):
        pdf = df.toPandas()
        if pdf.empty:
            return
        ts = datetime.datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
        filename = f"agg_{ts}_batch{batch_id}.csv"
        hdfs_path = f"{HDFS_DIR}/{filename}"

        buf = io.StringIO()
        pdf.to_csv(buf, index=False)
        with client.write(hdfs_path, overwrite=False, encoding="utf-8") as w:
            w.write(buf.getvalue())
        print("Wrote CSV to HDFS:", hdfs_path)

    query = agg.writeStream \
        .outputMode("update") \
        .foreachBatch(upload_batch) \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
