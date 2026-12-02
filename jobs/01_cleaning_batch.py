from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType
)

HDFS_BASE = "hdfs://namenode:8020/user/hadoop"
RAW_PATH = f"{HDFS_BASE}/raw/*.csv"
CLEAN_PATH = f"{HDFS_BASE}/clean/cosmetics_clean"

# Schema eksplisit: jauh lebih cepat & hemat RAM daripada inferSchema=True
# category_id wajib LongType (19 digit, overflow jika IntegerType)
schema = StructType([
    StructField("event_time", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", LongType(), True),
    StructField("category_id", LongType(), True),
    StructField("category_code", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("user_id", LongType(), True),
    StructField("user_session", StringType(), True),
])

spark = (
    SparkSession.builder
    .appName("UAS-01-Cleaning-Cosmetics")
    .config("spark.sql.shuffle.partitions", "64")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("1. MEMBACA DATA MENTAH DARI HDFS")
print("=" * 60)
df_raw = (
    spark.read
    .option("header", True)
    .schema(schema)
    .csv(RAW_PATH)
)
df_raw.printSchema()

# Audit kualitas data mentah dalam satu kali scan
audit_exprs = [F.count("*").alias("total_rows")]
for col_name in df_raw.columns:
    audit_exprs.append(
        F.sum(
            F.when(
                F.col(col_name).isNull() | (F.trim(F.col(col_name).cast("string")) == ""),
                1
            ).otherwise(0)
        ).alias(f"null_{col_name}")
    )

audit_exprs.extend([
    F.sum(F.when(F.col("price") < 0, 1).otherwise(0)).alias("price_negative"),
    F.sum(F.when(F.col("price") == 0, 1).otherwise(0)).alias("price_zero"),
    F.min("price").alias("min_price_raw"),
    F.max("price").alias("max_price_raw"),
])

audit = df_raw.agg(*audit_exprs).collect()[0].asDict()
total_raw = audit["total_rows"]

print(f"Total baris mentah : {total_raw:,}")
print("\nJumlah nilai kosong (NULL / string kosong) per kolom:")
for col_name in df_raw.columns:
    n_null = audit[f"null_{col_name}"]
    pct = (n_null / total_raw) * 100 if total_raw else 0
    print(f"  - {col_name:<15}: {n_null:>10,} ({pct:6.2f}%)")

print("\nAnomali harga (price):")
print(f"  - price < 0      : {audit['price_negative']:,}")
print(f"  - price == 0     : {audit['price_zero']:,}")
print(f"  - min price raw  : {audit['min_price_raw']}")
print(f"  - max price raw  : {audit['max_price_raw']}")

print("\nDistribusi event_type (mentah):")
df_raw.groupBy("event_type").count().orderBy(F.desc("count")).show(truncate=False)

print("=" * 60)
print("2. PEMBERSIHAN DATA")
print("=" * 60)
# Parse event_time ("2019-10-01 00:00:00 UTC" -> Timestamp)
df_parsed = df_raw.withColumn(
    "event_ts",
    F.to_timestamp(
        F.regexp_replace(F.col("event_time"), " UTC$", ""),
        "yyyy-MM-dd HH:mm:ss"
    )
)

# Filter baris tidak valid: waktu/kolom kunci null, event_type tidak dikenal,
# harga <= 0, atau di luar rentang Okt-Nov 2019
df_valid = (
    df_parsed
    .filter(F.col("event_ts").isNotNull())
    .filter(F.col("event_type").isin("view", "cart", "remove_from_cart", "purchase"))
    .filter(F.col("product_id").isNotNull() & F.col("user_id").isNotNull())
    .filter(F.col("price").isNotNull() & (F.col("price") > 0))
    .filter(
        (F.col("event_ts") >= F.lit("2019-10-01 00:00:00"))
        & (F.col("event_ts") < F.lit("2019-12-01 00:00:00"))
    )
)

total_valid = df_valid.count()
removed_invalid = total_raw - total_valid
print(f"Baris setelah filter validitas (price > 0 & kolom kunci) : {total_valid:,} (dibuang: {removed_invalid:,})")

# Imputasi kolom kategorikal opsional agar tidak membuang mayoritas data
df_filled = (
    df_valid
    .withColumn(
        "brand",
        F.when(F.col("brand").isNull() | (F.trim(F.col("brand")) == ""), F.lit("unknown"))
         .otherwise(F.lower(F.trim(F.col("brand"))))
    )
    .withColumn(
        "category_code",
        F.when(F.col("category_code").isNull() | (F.trim(F.col("category_code")) == ""), F.lit("uncategorized"))
         .otherwise(F.lower(F.trim(F.col("category_code"))))
    )
    .withColumn(
        "user_session",
        F.when(F.col("user_session").isNull() | (F.trim(F.col("user_session")) == ""), F.lit("unknown_session"))
         .otherwise(F.trim(F.col("user_session")))
    )
)

# Hapus duplikat & tambahkan kolom turunan waktu dan kategori utama
df_clean = (
    df_filled
    .dropDuplicates()
    .withColumn("main_category", F.split(F.col("category_code"), r"\.").getItem(0))
    .withColumn("event_date", F.to_date(F.col("event_ts")))
    .withColumn("event_month", F.date_format(F.col("event_ts"), "yyyy-MM"))
    .withColumn("event_hour", F.hour(F.col("event_ts")))
    .withColumn("day_of_week_num", F.dayofweek(F.col("event_ts")))  # 1=Sun .. 7=Sat
    .withColumn("day_of_week", F.date_format(F.col("event_ts"), "E"))
    .drop("event_time")
)

print("\nMenyimpan data bersih ke HDFS (Parquet, dipartisi per event_month)...")
(
    df_clean
    .coalesce(8)
    .write
    .mode("overwrite")
    .partitionBy("event_month")
    .parquet(CLEAN_PATH)
)

print("=" * 60)
print("3. RINGKASAN DATA BERSIH (DARI PARQUET HDFS)")
print("=" * 60)
df_check = spark.read.parquet(CLEAN_PATH)
total_clean = df_check.count()
removed_dup = total_valid - total_clean
removed_total = total_raw - total_clean

print(f"Baris mentah awal      : {total_raw:,}")
print(f"Dibuang (tidak valid)  : {removed_invalid:,}")
print(f"Dibuang (duplikat)     : {removed_dup:,}")
print(f"Total baris bersih     : {total_clean:,} ({(total_clean / total_raw) * 100:.2f}% tersisa)")
print(f"Total baris dibuang    : {removed_total:,} ({(removed_total / total_raw) * 100:.2f}%)")

print("\nRingkasan entitas unik & harga bersih:")
df_check.agg(
    F.countDistinct("user_id").alias("unique_users"),
    F.countDistinct("user_session").alias("unique_sessions"),
    F.countDistinct("product_id").alias("unique_products"),
    F.countDistinct("brand").alias("unique_brands"),
    F.countDistinct("category_id").alias("unique_category_ids"),
    F.min("price").alias("min_price"),
    F.round(F.avg("price"), 2).alias("avg_price"),
    F.max("price").alias("max_price"),
    F.min("event_ts").alias("min_time"),
    F.max("event_ts").alias("max_time"),
).show(truncate=False)

print("Distribusi event_type per bulan (data bersih):")
(
    df_check
    .groupBy("event_month", "event_type")
    .count()
    .orderBy("event_month", F.desc("count"))
    .show(truncate=False)
)

print(f"Selesai! Data bersih tersimpan di: {CLEAN_PATH}")
spark.stop()