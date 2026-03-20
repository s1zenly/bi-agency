#!/usr/bin/env python3
"""
Построение аналитических витрин в Iceberg поверх nyc.taxi.yellow_trips_all.
Создаёт таблицы в namespace marts (одноуровневая схема для совместимости с Trino):
daily_summary, by_pickup_zone, hourly_metrics, monthly_summary,
by_passenger_count, by_dropoff_zone, by_trip_type.
Запуск: ./build_marts.sh  или  spark-submit ... build_marts.py
"""
import os
import sys

if "pyspark" not in sys.modules and "py4j" not in sys.modules:
    from pyspark.sql import SparkSession
else:
    from pyspark.sql import SparkSession

def main():
    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
    iceberg_uri = os.environ.get("ICEBERG_URI", "http://localhost:8181/")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "admin")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "admin123456")

    builder = (
        SparkSession.builder
        .appName("Iceberg-NYC-Taxi-Marts")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.nyc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nyc.type", "rest")
        .config("spark.sql.catalog.nyc.uri", iceberg_uri.rstrip("/"))
        .config("spark.sql.catalog.nyc.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.nyc.s3.endpoint", minio_endpoint)
        .config("spark.sql.catalog.nyc.s3.access-key-id", access_key)
        .config("spark.sql.catalog.nyc.s3.secret-access-key", secret_key)
        .config("spark.sql.catalog.nyc.s3.path-style-access", "true")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "60000")
        .config("spark.hadoop.fs.s3a.connection.timeout", "60000")
        .config("spark.hadoop.fs.s3a.connection.request.timeout", "60000")
        .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")
        .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400")
    )
    spark = builder.getOrCreate()

    # Исходная таблица
    spark.sql("USE nyc.taxi")
    # Проверяем наличие таблицы
    try:
        spark.table("nyc.taxi.trips_all_v3").limit(1).count()
    except Exception as e:
        print("Таблица nyc.taxi.trips_all_v3 не найдена. Сначала выполните загрузку: ./load_minio_to_iceberg.sh")
        spark.stop()
        sys.exit(1)

    # Namespace для витрин (одноуровневый marts — Trino показывает схему iceberg.marts без кавычек)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS marts")

    # 1) Ежедневная сводка: дата, число поездок, сумма выручки, средний чек
    spark.sql("DROP TABLE IF EXISTS marts.daily_summary PURGE")
    spark.sql("""
        CREATE TABLE marts.daily_summary
        USING iceberg
        AS
        SELECT
            CAST(lpep_pickup_datetime AS DATE) AS trip_date,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(total_amount), 2) AS avg_fare
        FROM nyc.taxi.trips_all_v3
        WHERE total_amount IS NOT NULL AND total_amount >= 0
        GROUP BY CAST(lpep_pickup_datetime AS DATE)
        ORDER BY trip_date
    """)
    print("Витрина marts.daily_summary создана.")

    # 2) Агрегаты по зоне посадки (PULocationID)
    spark.sql("DROP TABLE IF EXISTS marts.by_pickup_zone PURGE")
    spark.sql("""
        CREATE TABLE marts.by_pickup_zone
        USING iceberg
        AS
        SELECT
            PULocationID AS pickup_location_id,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_amount,
            ROUND(AVG(total_amount), 2) AS avg_amount
        FROM nyc.taxi.trips_all_v3
        WHERE PULocationID IS NOT NULL AND total_amount IS NOT NULL AND total_amount >= 0
        GROUP BY PULocationID
        ORDER BY total_amount DESC
    """)
    print("Витрина marts.by_pickup_zone создана.")

    # 3) Агрегаты по часу: количество поездок, сумма total_amount, средняя длительность (минуты)
    spark.sql("DROP TABLE IF EXISTS marts.hourly_metrics PURGE")
    spark.sql("""
        CREATE TABLE marts.hourly_metrics
        USING iceberg
        PARTITIONED BY (hour_of_day)
        AS
        SELECT
            HOUR(lpep_pickup_datetime) AS hour_of_day,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_amount,
            ROUND(AVG(
                CASE
                    WHEN lpep_dropoff_datetime IS NOT NULL AND lpep_pickup_datetime IS NOT NULL
                    THEN (UNIX_TIMESTAMP(lpep_dropoff_datetime) - UNIX_TIMESTAMP(lpep_pickup_datetime)) / 60.0
                    ELSE NULL
                END
            ), 2) AS avg_duration_minutes
        FROM nyc.taxi.trips_all_v3
        WHERE total_amount IS NOT NULL AND total_amount >= 0
        GROUP BY HOUR(lpep_pickup_datetime)
        ORDER BY hour_of_day
    """)
    print("Витрина marts.hourly_metrics создана.")

    # 4) Агрегация по месяцам: число поездок, сумма и средний чек
    spark.sql("DROP TABLE IF EXISTS marts.monthly_summary PURGE")
    spark.sql("""
        CREATE TABLE marts.monthly_summary
        USING iceberg
        PARTITIONED BY (year_month)
        AS
        SELECT
            DATE_FORMAT(lpep_pickup_datetime, 'yyyy-MM') AS year_month,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(total_amount), 2) AS avg_fare
        FROM nyc.taxi.trips_all_v3
        WHERE lpep_pickup_datetime IS NOT NULL
          AND total_amount IS NOT NULL
          AND total_amount >= 0
        GROUP BY DATE_FORMAT(lpep_pickup_datetime, 'yyyy-MM')
        ORDER BY year_month
    """)
    print("Витрина marts.monthly_summary создана.")

    # 5) Агрегация по количеству пассажиров
    spark.sql("DROP TABLE IF EXISTS marts.by_passenger_count PURGE")
    spark.sql("""
        CREATE TABLE marts.by_passenger_count
        USING iceberg
        AS
        SELECT
            CAST(passenger_count AS INT) AS passenger_count,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_amount,
            ROUND(AVG(total_amount), 2) AS avg_amount
        FROM nyc.taxi.trips_all_v3
        WHERE passenger_count IS NOT NULL
          AND passenger_count >= 0
          AND total_amount IS NOT NULL
          AND total_amount >= 0
        GROUP BY CAST(passenger_count AS INT)
        ORDER BY passenger_count
    """)
    print("Витрина marts.by_passenger_count создана.")

    # 6) Агрегация по зоне высадки (DOLocationID)
    spark.sql("DROP TABLE IF EXISTS marts.by_dropoff_zone PURGE")
    spark.sql("""
        CREATE TABLE marts.by_dropoff_zone
        USING iceberg
        AS
        SELECT
            DOLocationID AS dropoff_location_id,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_amount,
            ROUND(AVG(total_amount), 2) AS avg_amount
        FROM nyc.taxi.trips_all_v3
        WHERE DOLocationID IS NOT NULL
          AND total_amount IS NOT NULL
          AND total_amount >= 0
        GROUP BY DOLocationID
        ORDER BY total_amount DESC
    """)
    print("Витрина marts.by_dropoff_zone создана.")

    # 7) Агрегация по типу поездки (trip_type)
    spark.sql("DROP TABLE IF EXISTS marts.by_trip_type PURGE")
    spark.sql("""
        CREATE TABLE marts.by_trip_type
        USING iceberg
        AS
        SELECT
            COALESCE(CAST(trip_type AS STRING), 'unknown') AS trip_type,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_amount,
            ROUND(AVG(total_amount), 2) AS avg_amount
        FROM nyc.taxi.trips_all_v3
        WHERE total_amount IS NOT NULL
          AND total_amount >= 0
        GROUP BY COALESCE(CAST(trip_type AS STRING), 'unknown')
        ORDER BY total_amount DESC
    """)
    print("Витрина marts.by_trip_type создана.")

    # 8) Агрегация по дням недели
    spark.sql("DROP TABLE IF EXISTS marts.by_weekday PURGE")
    spark.sql("""
        CREATE TABLE marts.by_weekday
        USING iceberg
        AS
        SELECT
            day_of_week,
            CASE day_of_week
                WHEN 1 THEN 'Sunday'
                WHEN 2 THEN 'Monday'
                WHEN 3 THEN 'Tuesday'
                WHEN 4 THEN 'Wednesday'
                WHEN 5 THEN 'Thursday'
                WHEN 6 THEN 'Friday'
                WHEN 7 THEN 'Saturday'
                ELSE 'Unknown'
            END AS day_name,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_amount,
            ROUND(AVG(total_amount), 2) AS avg_amount
        FROM (
            SELECT
                DAYOFWEEK(lpep_pickup_datetime) AS day_of_week,
                total_amount
            FROM nyc.taxi.trips_all_v3
            WHERE lpep_pickup_datetime IS NOT NULL
              AND total_amount IS NOT NULL
              AND total_amount >= 0
        ) src
        GROUP BY day_of_week
        ORDER BY day_of_week
    """)
    print("Витрина marts.by_weekday создана.")

    print("Все витрины построены в marts.")
    spark.stop()

if __name__ == "__main__":
    main()
