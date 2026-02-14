from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, max as spark_max, count, when, lit,
    to_timestamp, from_unixtime, unix_timestamp
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

spark = SparkSession.builder \
    .appName("HospitalRealTimeInsights") \
    .config("spark.cassandra.connection.host", "localhost") \
    .config("spark.cassandra.connection.port", "9042") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Schema matches your Kafka producer events
schema = StructType([
    StructField("id", StringType()),
    StructField("event_time", StringType()),
    StructField("ingest_time", StringType()),
    StructField("department", StringType()),
    StructField("event_type", StringType()),
    StructField("patient_id", StringType()),
    StructField("bed_occupancy", IntegerType()),
    StructField("wait_duration", IntegerType()),
    StructField("staff_count", IntegerType()),
    StructField("patient_load", IntegerType()),
    StructField("incident_type", StringType()),
    StructField("severity", StringType()),
    StructField("equipment_status", StringType()),
    # ... add others if needed
])

# Read from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:29092") \
    .option("subscribe", "raw-hospital-data") \
    .load()

parsed_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Convert string timestamps → proper timestamp
parsed_df = parsed_df.withColumn("event_ts", to_timestamp(col("event_time")))

# ───────────────────────────────────────────────
# Windowed aggregations (30-second tumbling window)
windowed = parsed_df.groupBy(
    window(col("event_ts"), "30 seconds").alias("window"),
    col("department")
)

insights_df = windowed.agg(
    # Bed occupancy
    avg("bed_occupancy").alias("avg_occupancy"),
    spark_max("bed_occupancy").alias("max_occupancy"),
    
    # Wait time (only when wait_end events exist)
    (avg(when(col("event_type") == "wait_end", col("wait_duration") / 60.0)).alias("avg_wait_time")),
    
    # Staff ratio (patients per staff – lower is better)
    (avg(when(col("staff_count") > 0, col("patient_load") / col("staff_count"))).alias("staff_ratio")),
    
    # Incident count (any incident event)
    count(when(col("incident_type").isNotNull(), True)).alias("incident_count")
).withColumn("update_time", current_timestamp()) \
 .withColumn(
    "alert",
    when(col("avg_occupancy") > 90, lit("Critical - Overcapacity"))
    .when(col("avg_occupancy") > 80, lit("Warning - High Occupancy"))
    .when(col("staff_ratio") > 6, lit("Warning - Poor Staffing Ratio"))
    .when(col("incident_count") > 2, lit("Critical - Multiple Incidents"))
    .otherwise(lit("Normal"))
 )

# Sink to Cassandra
query = insights_df.writeStream \
    .foreachBatch(lambda batch_df, batch_id: 
        batch_df.write \
            .format("org.apache.spark.sql.cassandra") \
            .options(table="insights", keyspace="hospital") \
            .mode("append") \
            .save()
    ) \
    .outputMode("append") \
    .start()

query.awaitTermination()