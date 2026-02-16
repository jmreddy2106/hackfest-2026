from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, max as spark_max, count, when, lit,
    to_timestamp, current_timestamp
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# ───────────────────────────────────────────────
# Spark Session Setup
spark = SparkSession.builder \
    .appName("HospitalStreamingInsights") \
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
# Kafka Message Schema – includes all fields from data_generator.py
schema = StructType([
    StructField("id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("ingest_time", StringType(), True),
    StructField("department", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("bed_id", StringType(), True),                # added
    StructField("bed_occupancy", IntegerType(), True),
    StructField("wait_duration", IntegerType(), True),
    StructField("staff_id", StringType(), True),              # added
    StructField("staff_count", IntegerType(), True),
    StructField("patient_load", IntegerType(), True),
    StructField("equipment_type", StringType(), True),
    StructField("equipment_id", StringType(), True),
    StructField("equipment_status", StringType(), True),
    StructField("incident_type", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("location", StringType(), True),              # added
    StructField("value", DoubleType(), True),                 # added
    StructField("source_system", StringType(), True)          # added
])

# ───────────────────────────────────────────────
# Read Stream from Kafka (no endingOffsets)
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:29092") \
    .option("subscribe", "raw-hospital-data") \
    .option("startingOffsets", "latest")\
    .option("failOnDataLoss", "false") \
        .load()

parsed_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Convert to timestamp + filter invalid
parsed_df = parsed_df.withColumn("event_ts", to_timestamp(col("event_time")))
parsed_df = parsed_df.filter(col("event_ts").isNotNull())

# ───────────────────────────────────────────────
# Sink 1: Raw events to Cassandra (append mode)
def write_raw(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"[RAW] Batch {batch_id}: empty")
        return
    try:
        print(f"[RAW] Batch {batch_id}: {batch_df.count()} rows")
        # Select all columns expected by raw_events table
        batch_df.select(
            col("id"),
            col("event_ts").alias("event_time"),
            current_timestamp().alias("ingest_time"),
            col("department"),
            col("event_type"),
            col("patient_id"),
            col("bed_id"),
            col("wait_duration"),
            col("bed_occupancy"),
            col("staff_id"),
            col("staff_count"),
            col("patient_load"),
            col("equipment_type"),
            col("equipment_id"),
            col("equipment_status"),
            col("incident_type"),
            col("severity"),
            col("location"),
            col("value"),
            col("source_system")
        ).write \
         .format("org.apache.spark.sql.cassandra") \
         .options(table="raw_events", keyspace="hospital") \
         .mode("append") \
         .save()
        print(f"[RAW] Batch {batch_id}: write successful")
    except Exception as e:
        print(f"[RAW] Batch {batch_id}: FAILED → {str(e)}")
        raise

raw_query = parsed_df.writeStream \
    .foreachBatch(write_raw) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/spark-checkpoint-raw") \
    .trigger(processingTime="10 seconds") \
    .start()

# ───────────────────────────────────────────────
# Sink 2: Aggregated insights (update mode)
watermarked_df = parsed_df.withWatermark("event_ts", "1 minute")

windowed_df = watermarked_df.groupBy(
    window(col("event_ts"), "30 seconds"),
    col("department")
)

agg_df = windowed_df.agg(
    avg("bed_occupancy").alias("avg_occupancy"),
    spark_max("bed_occupancy").alias("max_occupancy"),
    avg(when(col("event_type") == "wait_end", col("wait_duration") / 60.0)).alias("avg_wait_time"),
    avg(when(col("staff_count") > 0, col("patient_load") / col("staff_count"))).alias("staff_ratio"),
    count(when(col("incident_type").isNotNull(), True)).alias("incident_count")
).select(
    col("window.start").alias("window_start"),
    col("department"),
    col("avg_occupancy"),
    col("max_occupancy"),
    col("avg_wait_time"),
    col("staff_ratio"),
    col("incident_count")
)

# Cast to match Cassandra schema
agg_df = agg_df \
    .withColumn("max_occupancy", col("max_occupancy").cast("double")) \
    .withColumn("incident_count", col("incident_count").cast("int"))

def write_insights(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"[INSIGHTS] Batch {batch_id}: empty")
        return
    try:
        print(f"[INSIGHTS] Batch {batch_id}: {batch_df.count()} rows")
        enriched = batch_df.withColumn("update_time", current_timestamp()) \
                           .withColumn(
                               "alert",
                               when(col("avg_occupancy") > 90, lit("Critical - Overcapacity"))
                               .when(col("avg_occupancy") > 80, lit("Warning - High Occupancy"))
                               .when(col("staff_ratio") > 6, lit("Warning - Poor Staffing Ratio"))
                               .when(col("incident_count") > 2, lit("Critical - Multiple Incidents"))
                               .otherwise(lit("Normal"))
                           )
        enriched.show(5, truncate=False)   # preview in console
        enriched.write \
            .format("org.apache.spark.sql.cassandra") \
            .options(table="insights_by_department", keyspace="hospital") \
            .mode("append") \
            .save()
        print(f"[INSIGHTS] Batch {batch_id}: write successful")
    except Exception as e:
        print(f"[INSIGHTS] Batch {batch_id}: FAILED → {str(e)}")
        raise

insights_query = agg_df.writeStream \
    .foreachBatch(write_insights) \
    .outputMode("update") \
    .option("checkpointLocation", "/tmp/spark-checkpoint-insights") \
    .trigger(processingTime="10 seconds") \
    .start()

# ───────────────────────────────────────────────
print("Streaming queries started. Waiting for data...")
spark.streams.awaitAnyTermination()