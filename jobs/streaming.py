from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

KAFKA_BOOTSTRAP = "kafka:19092"
KAFKA_TOPIC = "transaksi"
CHECKPOINT_DIR = "/tmp/spark_checkpoints/uas_streaming"


def write_to_cassandra(batch_df, batch_id):
    batch_df.persist()
    try:
        cnt = batch_df.count()
        if cnt == 0:
            print(f"[Micro-Batch {batch_id}] Tidak ada data baru.")
            return

        (
            batch_df.write.format("org.apache.spark.sql.cassandra")
            .mode("append")
            .options(table="ringkasan_per_menit", keyspace="uas")
            .save()
        )
        print(f"[Micro-Batch {batch_id}] Upsert {cnt:,} baris ke uas.ringkasan_per_menit")
    finally:
        batch_df.unpersist()


def main():
    spark = (
        SparkSession.builder.appName("UAS-Streaming")
        .config("spark.cassandra.connection.host", "cassandra")
        .config("spark.cassandra.connection.port", "9042")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("id_transaksi", StringType(), True),
        StructField("waktu", StringType(), True),
        StructField("kategori", StringType(), True),
        StructField("nilai", DoubleType(), True),
        StructField("event_type", StringType(), True),
    ])

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "15000")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
        .select("d.*")
        .withColumn("waktu_ts", F.to_timestamp(F.col("waktu"), "yyyy-MM-dd'T'HH:mm:ss"))
        .filter(F.col("waktu_ts").isNotNull() & F.col("kategori").isNotNull())
    )

    agg_per_menit = (
        parsed.withWatermark("waktu_ts", "2 minutes")
        .groupBy(
            F.col("kategori"),
            F.window(F.col("waktu_ts"), "1 minute").alias("w"),
        )
        .agg(
            F.count("*").alias("jumlah"),
            F.round(F.sum("nilai"), 2).alias("total"),
        )
        .select(
            F.col("kategori"),
            F.col("w.start").alias("waktu_mulai"),
            F.col("jumlah"),
            F.col("total"),
        )
    )

    print("=" * 65)
    print("MEMULAI SPARK STRUCTURED STREAMING: Kafka -> Cassandra")
    print(f"Broker : {KAFKA_BOOTSTRAP} | Topic : {KAFKA_TOPIC}")
    print("Sink   : Cassandra uas.ringkasan_per_menit (Window 1m, Watermark 2m)")
    print("=" * 65)

    query = (
        agg_per_menit.writeStream.outputMode("update")
        .foreachBatch(write_to_cassandra)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="5 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()