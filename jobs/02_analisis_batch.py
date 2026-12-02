import csv
import os
from pyspark.sql import SparkSession, functions as F

HDFS_CLEAN_PATH = "hdfs://namenode:8020/user/hadoop/clean/cosmetics_clean"
HDFS_OUTPUT_BASE = "hdfs://namenode:8020/user/hadoop/output"


def detect_export_dir():
    """Cari folder host-mount ./data (/data), fallback ke /opt/spark/jobs/output_csv."""
    for base in ["/data", "/opt/spark/data"]:
        if os.path.exists(os.path.join(base, "2019-Oct.csv")) or os.path.exists(os.path.join(base, "README_DATA.md")):
            out_dir = os.path.join(base, "output")
            os.makedirs(out_dir, exist_ok=True)
            return out_dir
    fallback = "/opt/spark/jobs/output_csv"
    os.makedirs(fallback, exist_ok=True)
    return fallback


def save_result(df, name, export_dir):
    """Simpan hasil ke HDFS (Parquet) dan ekspor CSV 1 file ke host."""
    hdfs_path = f"{HDFS_OUTPUT_BASE}/{name}"
    df.coalesce(1).write.mode("overwrite").parquet(hdfs_path)

    csv_path = os.path.join(export_dir, f"{name}.csv")
    rows = df.collect()
    with open(csv_path, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(df.columns)
        for row in rows:
            writer.writerow([row[c] for c in df.columns])

    print(f"  [OK] HDFS Parquet : {hdfs_path}")
    print(f"  [OK] Host CSV     : {csv_path} ({len(rows)} baris)")


def ensure_derived_columns(df):
    """Pastikan kolom turunan waktu & kategori tersedia apapun skema 01_cleaning_batch.py."""
    cols = set(df.columns)

    if "event_ts" not in cols:
        if "event_time" in cols:
            df = df.withColumn(
                "event_ts",
                F.to_timestamp(F.regexp_replace(F.col("event_time"), " UTC$", ""), "yyyy-MM-dd HH:mm:ss"),
            )
        else:
            raise ValueError(f"Kolom waktu tidak ditemukan! Kolom tersedia: {df.columns}")

    if "event_date" not in cols:
        df = df.withColumn("event_date", F.to_date("event_ts"))
    if "event_month" not in cols:
        df = df.withColumn("event_month", F.date_format("event_ts", "yyyy-MM"))
    if "event_hour" not in cols:
        df = df.withColumn("event_hour", F.hour("event_ts"))
    if "day_of_week" not in cols:
        df = df.withColumn("day_of_week", F.dayofweek("event_ts"))
    if "main_category" not in cols:
        df = df.withColumn(
            "main_category",
            F.when(
                F.col("category_code").isNull() | (F.col("category_code") == "") | (F.col("category_code") == "uncategorized"),
                F.lit("uncategorized"),
            ).otherwise(F.split(F.col("category_code"), r"\.").getItem(0)),
        )

    return df


def main():
    spark = (
        SparkSession.builder.appName("UAS-02-Analisis-Cosmetics")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    export_dir = detect_export_dir()

    print("=" * 70)
    print("MEMBACA DATA BERSIH PARQUET DARI HDFS")
    print("=" * 70)
    df = spark.read.parquet(HDFS_CLEAN_PATH)
    df = ensure_derived_columns(df)
    df.printSchema()
    print(f"Folder ekspor CSV di container : {export_dir}")

    # Daftarkan TempView untuk PB-1 (Spark SQL wajib)
    df.createOrReplaceTempView("cosmetics")

    # PB-1: Analisis funnel & konversi (Spark SQL wajib)
    print("\n" + "=" * 70)
    print("PB-1: ANALISIS FUNNEL & KONVERSI OKT vs NOV 2019 (SPARK SQL)")
    print("=" * 70)

    pb1_funnel_bulanan = spark.sql("""
        SELECT
            event_month,
            event_type,
            COUNT(*) AS total_events,
            COUNT(DISTINCT user_id) AS unique_users,
            COUNT(DISTINCT CASE WHEN user_session != 'unknown_session' THEN user_session END) AS unique_sessions,
            ROUND(SUM(CASE WHEN event_type = 'purchase' THEN price ELSE 0 END), 2) AS total_revenue
        FROM cosmetics
        GROUP BY event_month, event_type
        ORDER BY
            event_month,
            CASE event_type
                WHEN 'view' THEN 1
                WHEN 'cart' THEN 2
                WHEN 'remove_from_cart' THEN 3
                WHEN 'purchase' THEN 4
                ELSE 5
            END
    """)
    print("\n--- Distribusi Funnel per Bulan (Event, User, Session) ---")
    pb1_funnel_bulanan.show(20, truncate=False)
    save_result(pb1_funnel_bulanan, "pb1_funnel_bulanan", export_dir)

    pb1_konversi_bulanan = spark.sql("""
        WITH event_agg AS (
            SELECT
                event_month,
                SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) AS view_events,
                SUM(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END) AS cart_events,
                SUM(CASE WHEN event_type = 'remove_from_cart' THEN 1 ELSE 0 END) AS remove_events,
                SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchase_events,
                ROUND(SUM(CASE WHEN event_type = 'purchase' THEN price ELSE 0 END), 2) AS total_revenue
            FROM cosmetics
            GROUP BY event_month
        ),
        session_flags AS (
            SELECT
                event_month,
                user_session,
                MAX(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) AS has_view,
                MAX(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END) AS has_cart,
                MAX(CASE WHEN event_type = 'remove_from_cart' THEN 1 ELSE 0 END) AS has_remove,
                MAX(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS has_purchase
            FROM cosmetics
            WHERE user_session != 'unknown_session'
            GROUP BY event_month, user_session
        ),
        session_agg AS (
            SELECT
                event_month,
                COUNT(*) AS total_sessions,
                SUM(has_view) AS view_sessions,
                SUM(has_cart) AS cart_sessions,
                SUM(has_remove) AS remove_sessions,
                SUM(has_purchase) AS purchase_sessions,
                SUM(CASE WHEN has_cart = 1 AND has_purchase = 0 THEN 1 ELSE 0 END) AS abandoned_cart_sessions
            FROM session_flags
            GROUP BY event_month
        ),
        combined AS (
            SELECT
                e.event_month AS periode,
                e.view_events, e.cart_events, e.remove_events, e.purchase_events,
                e.total_revenue,
                s.total_sessions, s.view_sessions, s.cart_sessions, s.purchase_sessions, s.abandoned_cart_sessions
            FROM event_agg e
            JOIN session_agg s ON e.event_month = s.event_month

            UNION ALL

            SELECT
                'TOTAL' AS periode,
                SUM(e.view_events), SUM(e.cart_events), SUM(e.remove_events), SUM(e.purchase_events),
                ROUND(SUM(e.total_revenue), 2),
                SUM(s.total_sessions), SUM(s.view_sessions), SUM(s.cart_sessions), SUM(s.purchase_sessions), SUM(s.abandoned_cart_sessions)
            FROM event_agg e
            JOIN session_agg s ON e.event_month = s.event_month
        )
        SELECT
            periode,
            view_events,
            cart_events,
            remove_events,
            purchase_events,
            total_revenue,
            ROUND(cart_events * 100.0 / NULLIF(view_events, 0), 2) AS event_view_to_cart_pct,
            ROUND(purchase_events * 100.0 / NULLIF(cart_events, 0), 2) AS event_cart_to_purchase_pct,
            ROUND(purchase_events * 100.0 / NULLIF(view_events, 0), 2) AS event_view_to_purchase_pct,
            ROUND(remove_events * 100.0 / NULLIF(cart_events, 0), 2) AS event_remove_to_cart_pct,
            total_sessions,
            view_sessions,
            cart_sessions,
            purchase_sessions,
            ROUND(cart_sessions * 100.0 / NULLIF(view_sessions, 0), 2) AS session_view_to_cart_pct,
            ROUND(purchase_sessions * 100.0 / NULLIF(cart_sessions, 0), 2) AS session_cart_to_purchase_pct,
            ROUND(abandoned_cart_sessions * 100.0 / NULLIF(cart_sessions, 0), 2) AS session_cart_abandonment_pct,
            ROUND(total_revenue / NULLIF(purchase_sessions, 0), 2) AS avg_order_value_usd
        FROM combined
        ORDER BY CASE WHEN periode = 'TOTAL' THEN 2 ELSE 1 END, periode
    """)
    print("\n--- Ringkasan KPI Konversi & Drop-off (Okt vs Nov vs Total) ---")
    pb1_konversi_bulanan.show(10, truncate=False)
    save_result(pb1_konversi_bulanan, "pb1_konversi_bulanan", export_dir)

    # PB-2: Pendapatan & konversi per brand dan kategori (DataFrame API)
    print("\n" + "=" * 70)
    print("PB-2: TOP BRAND & KATEGORI PRODUK (SPARK DATAFRAME API)")
    print("=" * 70)

    total_rev_all = (
        df.filter(F.col("event_type") == "purchase")
        .agg(F.sum("price").alias("rev"))
        .first()["rev"]
    )

    brand_stats = (
        df.groupBy("brand")
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("cart_count"),
            F.sum(F.when(F.col("event_type") == "remove_from_cart", 1).otherwise(0)).alias("remove_count"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.countDistinct(F.when(F.col("event_type") == "purchase", F.col("user_id"))).alias("unique_buyers"),
            F.countDistinct(
                F.when(
                    (F.col("event_type") == "purchase") & (F.col("user_session") != "unknown_session"),
                    F.col("user_session"),
                )
            ).alias("purchase_sessions"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("total_revenue"),
            F.round(F.avg(F.when(F.col("event_type") == "purchase", F.col("price"))), 2).alias("avg_item_price"),
        )
        .withColumn("revenue_share_pct", F.round(F.col("total_revenue") * 100.0 / F.lit(total_rev_all), 2))
        .withColumn("aov_per_session", F.round(F.col("total_revenue") / F.when(F.col("purchase_sessions") > 0, F.col("purchase_sessions")), 2))
        .withColumn("view_to_purchase_pct", F.round(F.col("purchase_count") * 100.0 / F.when(F.col("view_count") > 0, F.col("view_count")), 2))
        .withColumn("cart_to_purchase_pct", F.round(F.col("purchase_count") * 100.0 / F.when(F.col("cart_count") > 0, F.col("cart_count")), 2))
        .orderBy(F.desc("total_revenue"))
    )

    pb2_top_brands = brand_stats.limit(25)
    print("\n--- Top 20 Brand berdasarkan Pendapatan (termasuk 'unknown' untuk transparansi) ---")
    pb2_top_brands.show(20, truncate=False)
    save_result(pb2_top_brands, "pb2_top_brands", export_dir)

    # Top Category ID (0% null — 499 kategori unik)
    cat_id_stats = (
        df.groupBy("category_id")
        .agg(
            F.coalesce(
                F.max(F.when(F.col("category_code") != "uncategorized", F.col("category_code"))),
                F.lit("uncategorized"),
            ).alias("category_code_label"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("cart_count"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.countDistinct("product_id").alias("unique_products"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("total_revenue"),
            F.round(F.avg(F.when(F.col("event_type") == "purchase", F.col("price"))), 2).alias("avg_item_price"),
        )
        .withColumn("revenue_share_pct", F.round(F.col("total_revenue") * 100.0 / F.lit(total_rev_all), 2))
        .withColumn("view_to_purchase_pct", F.round(F.col("purchase_count") * 100.0 / F.when(F.col("view_count") > 0, F.col("view_count")), 2))
        .withColumn("cart_to_purchase_pct", F.round(F.col("purchase_count") * 100.0 / F.when(F.col("cart_count") > 0, F.col("cart_count")), 2))
        .orderBy(F.desc("total_revenue"))
    )

    pb2_top_category_ids = cat_id_stats.limit(25)
    print("\n--- Top 15 Category ID berdasarkan Pendapatan (0% null) ---")
    pb2_top_category_ids.show(15, truncate=False)
    save_result(pb2_top_category_ids, "pb2_top_category_ids", export_dir)

    # Ringkasan main_category (untuk laporan transparansi 98,36% uncategorized)
    pb2_main_category = (
        df.groupBy("main_category")
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("cart_count"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("total_revenue"),
            F.round(F.avg(F.when(F.col("event_type") == "purchase", F.col("price"))), 2).alias("avg_item_price"),
        )
        .withColumn("revenue_share_pct", F.round(F.col("total_revenue") * 100.0 / F.lit(total_rev_all), 2))
        .withColumn("view_to_purchase_pct", F.round(F.col("purchase_count") * 100.0 / F.when(F.col("view_count") > 0, F.col("view_count")), 2))
        .orderBy(F.desc("total_revenue"))
    )
    print("\n--- Ringkasan main_category (category_code) ---")
    pb2_main_category.show(20, truncate=False)
    save_result(pb2_main_category, "pb2_main_category", export_dir)

    # PB-3: Pola waktu belanja (per jam, per hari, heatmap, tren harian)
    print("\n" + "=" * 70)
    print("PB-3: PUNCAK AKTIVITAS BELANJA & DETEKSI LONJAKAN HARIAN (DF API)")
    print("=" * 70)

    # Hitung dayofweek numerik langsung dari event_ts (1=Minggu, 2=Senin, ..., 7=Sabtu)
    df_time = (
        df.withColumn("dow_num", F.dayofweek("event_ts"))
        .withColumn(
            "day_order",
            F.when(F.col("dow_num") == 1, 7).otherwise(F.col("dow_num") - 1),
        )
        .withColumn(
            "day_name",
            F.when(F.col("dow_num") == 2, "Senin")
            .when(F.col("dow_num") == 3, "Selasa")
            .when(F.col("dow_num") == 4, "Rabu")
            .when(F.col("dow_num") == 5, "Kamis")
            .when(F.col("dow_num") == 6, "Jumat")
            .when(F.col("dow_num") == 7, "Sabtu")
            .otherwise("Minggu"),
        )
    )

    # 3A. Per Jam (00-23 UTC)
    pb3_per_jam = (
        df_time.groupBy("event_hour")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("cart_count"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.countDistinct("user_id").alias("unique_users"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("total_revenue"),
        )
        .orderBy("event_hour")
    )
    print("\n--- Aktivitas & Pendapatan per Jam (UTC 00-23) ---")
    pb3_per_jam.show(24, truncate=False)
    save_result(pb3_per_jam, "pb3_per_jam", export_dir)

    # 3B. Per Hari dalam Seminggu (Senin-Minggu)
    pb3_per_hari = (
        df_time.groupBy("day_order", "day_name")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("cart_count"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.countDistinct("user_id").alias("unique_users"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("total_revenue"),
        )
        .orderBy("day_order")
    )
    print("\n--- Aktivitas & Pendapatan per Hari (Senin-Minggu) ---")
    pb3_per_hari.show(7, truncate=False)
    save_result(pb3_per_hari, "pb3_per_hari", export_dir)

    # 3C. Matriks Heatmap (Hari x Jam)
    pb3_heatmap_hari_jam = (
        df_time.groupBy("day_order", "day_name", "event_hour")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("total_revenue"),
        )
        .orderBy("day_order", "event_hour")
    )
    save_result(pb3_heatmap_hari_jam, "pb3_heatmap_hari_jam", export_dir)

    # 3D. Tren Harian (61 hari Okt-Nov 2019 — deteksi Black Friday / promo puncak)
    pb3_tren_harian = (
        df_time.groupBy("event_date", "event_month", "day_name")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("cart_count"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_count"),
            F.countDistinct("user_id").alias("unique_users"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("total_revenue"),
        )
        .orderBy("event_date")
    )
    print("\n--- Top 10 Tanggal dengan Pendapatan Tertinggi (Deteksi Lonjakan/Black Friday) ---")
    pb3_tren_harian.orderBy(F.desc("total_revenue")).show(10, truncate=False)
    save_result(pb3_tren_harian, "pb3_tren_harian", export_dir)

    print("\n" + "=" * 70)
    print("SELESAI! Seluruh output PB-1, PB-2, PB-3 tersimpan di HDFS & CSV Host.")
    print("=" * 70)
    spark.stop()


if __name__ == "__main__":
    main()