from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, max as spark_max, count, when, lit,
    to_timestamp, current_timestamp
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# ───────────────────────────────────────────────
# Spark Session Setup (same as before)
spark = SparkSession.builder \
    .appName("HospitalBatchInsights") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.memory", "2g") \
    .config("spark.cassandra.connection.host", "localhost") \
    .config("spark.cassandra.connection.port", "9042") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "com.datastax.spark:spark-cassandra-connector_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ───────────────────────────────────────────────
# Kafka Message Schema
schema = StructType([
    StructField("id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("ingest_time", StringType(), True),
    StructField("department", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("bed_occupancy", IntegerType(), True),
    StructField("wait_duration", IntegerType(), True),
    StructField("staff_count", IntegerType(), True),
    StructField("patient_load", IntegerType(), True),
    StructField("incident_type", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("equipment_type", StringType(), True),
    StructField("equipment_id", StringType(), True),
    StructField("equipment_status", StringType(), True),
])

# ───────────────────────────────────────────────
# BATCH READ from Kafka (instead of readStream)
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:29092") \
    .option("subscribe", "raw-hospital-data") \
    .option("startingOffsets", "earliest") \
    .option("endingOffsets", "latest") \
    .load()

parsed_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Convert to timestamp + filter invalid
parsed_df = parsed_df.withColumn("event_ts", to_timestamp(col("event_time")))
parsed_df = parsed_df.filter(col("event_ts").isNotNull())

# ───────────────────────────────────────────────
# Sink 1: Raw events to Cassandra (batch write)
print("Writing raw events to Cassandra...")
raw_write_df = parsed_df.select(
    col("id"),
    col("event_ts").alias("event_time"),
    current_timestamp().alias("ingest_time"),
    col("department"),
    col("event_type"),
    col("patient_id"),
    col("bed_occupancy"),
    col("wait_duration"),
    col("staff_count"),
    col("patient_load"),
    col("equipment_type"),
    col("equipment_id"),
    col("equipment_status"),
    col("incident_type"),
    col("severity")
)

raw_write_df.writeStream \
    .format("org.apache.spark.sql.cassandra") \
    .options(table="raw_events", keyspace="hospital") \
    .mode("append") \
    .save()
print("Raw events write completed.")

# ───────────────────────────────────────────────
# Sink 2: Aggregated insights (batch write)
# No watermark needed in batch – use normal window aggregation
windowed_df = parsed_df.groupBy(
    window(col("event_ts"), "30 seconds").alias("window"),
    col("department")
)

insights_df = windowed_df.agg(
    avg("bed_occupancy").alias("avg_occupancy"),
    spark_max("bed_occupancy").alias("max_occupancy"),
    avg(when(col("event_type") == "wait_end", col("wait_duration") / 60.0)).alias("avg_wait_time"),
    avg(when(col("staff_count") > 0, col("patient_load") / col("staff_count"))).alias("staff_ratio"),
    count(when(col("incident_type").isNotNull(), True)).alias("incident_count")
).select(
    col("window.start").alias("window_start"),   # only window_start, as in your Cassandra table
    col("department"),
    col("avg_occupancy"),
    col("max_occupancy"),
    col("avg_wait_time"),
    col("staff_ratio"),
    col("incident_count"),
    current_timestamp().alias("update_time")
).withColumn(
    "alert",
    when(col("avg_occupancy") > 90, lit("Critical - Overcapacity"))
    .when(col("avg_occupancy") > 80, lit("Warning - High Occupancy"))
    .when(col("staff_ratio") > 6, lit("Warning - Poor Staffing Ratio"))
    .when(col("incident_count") > 2, lit("Critical - Multiple Incidents"))
    .otherwise(lit("Normal"))
)

# Cast columns to match Cassandra schema
insights_df = insights_df \
    .withColumn("max_occupancy", col("max_occupancy").cast("double")) \
    .withColumn("incident_count", col("incident_count").cast("int"))

# print("Sample insights (first 5 rows):")
# insights_df.show(5, truncate=False)

print("Writing insights to Cassandra...")
insights_df.writeStream \
    .format("org.apache.spark.sql.cassandra") \
    .options(table="insights_by_department", keyspace="hospital") \
    .mode("append") \
    .save()

# ───────────────────────────────────────────────
print("Streaming queries started. Waiting for data...")
spark.streams.awaitAnyTermination()