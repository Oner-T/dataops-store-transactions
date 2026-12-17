import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


def get_spark_session() -> SparkSession:
    rustfs_endpoint = os.environ.get("RUSTFS_ENDPOINT", "http://rustfs:9000")
    rustfs_access_key = os.environ["RUSTFS_ACCESS_KEY"]
    rustfs_secret_key = os.environ["RUSTFS_SECRET_KEY"]

    return (
        SparkSession.builder
        .appName("CleanStoreTransactions")
        # Spark 4.x varsayilan ANSI modunda hatali metin cast/to_date islemleri exception firlatir
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint", rustfs_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", rustfs_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", rustfs_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .getOrCreate()
    )


def clean_data(df):
    # Basliklardaki olasi bas/son bosluklarini temizle
    df = df.toDF(*[c.strip() for c in df.columns])

    # Tum string kolonlari kirp
    for col_name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(col_name, F.trim(F.col(col_name)))

    # STORE_LOCATION: harf ve bosluk disindaki noktalama/ozel karakterleri temizle
    if "STORE_LOCATION" in df.columns:
        df = df.withColumn(
            "STORE_LOCATION",
            F.trim(
                F.regexp_replace(
                    F.regexp_replace(F.col("STORE_LOCATION"), r"[^\p{L}\s]", ""),
                    r"\s+",
                    " ",
                )
            ),
        )

    # PRODUCT_ID: sadece rakamlari birak
    if "PRODUCT_ID" in df.columns:
        df = df.withColumn(
            "PRODUCT_ID",
            F.regexp_replace(F.col("PRODUCT_ID"), r"[^0-9]", ""),
        )

    # Parasal kolonlar: '$' ve metin karakterlerini temizleyip Double tipine cevir
    for col_name in ["MRP", "CP", "DISCOUNT", "SP"]:
        if col_name in df.columns:
            cleaned = F.regexp_replace(F.col(col_name), r"[^0-9.\-]", "")
            df = df.withColumn(
                col_name,
                F.when(cleaned == "", F.lit(None)).otherwise(cleaned).cast(DoubleType()),
            )

    # Tarih kolonunu yaygin bicimlere gore Date tipine cevir
    if "Date" in df.columns:
        df = df.withColumn(
            "Date",
            F.coalesce(
                F.to_date(F.col("Date"), "yyyy-MM-dd"),
                F.to_date(F.col("Date"), "dd-MM-yyyy"),
                F.to_date(F.col("Date"), "dd/MM/yyyy"),
                F.to_date(F.col("Date"), "MM/dd/yyyy"),
            ),
        )

    # Kritik kolonlardaki null ve bos string satirlarini cikar
    critical_cols = [c for c in ["STORE_ID", "PRODUCT_ID", "Date", "SP"] if c in df.columns]
    if critical_cols:
        df = df.dropna(subset=critical_cols)
    for col_name in [c for c in ["STORE_ID", "PRODUCT_ID", "STORE_LOCATION"] if c in df.columns]:
        df = df.filter(F.col(col_name) != "")

    # Temizlik sonrasi mukerrer satirlari kaldir
    df = df.dropDuplicates()

    # PostgreSQL icin kucuk harf kolon isimleri
    df = df.toDF(*[c.lower() for c in df.columns])
    return df


def main():
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    source_path = os.environ.get(
        "SOURCE_S3_PATH", "s3a://dataops-bronze/raw/dirty_store_transactions.csv"
    )
    df_raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(source_path)
    )
    print(f"Ham kolonlar: {df_raw.columns}")
    raw_count = df_raw.count()

    df_clean = clean_data(df_raw).cache()
    clean_count = df_clean.count()
    print(f"Ham satir: {raw_count} -> Temiz satir: {clean_count}")

    pg_host = os.environ.get("PG_HOST", "postgresql")
    pg_port = os.environ.get("PG_PORT", "5432")
    pg_db = os.environ.get("PG_DB", "traindb")
    pg_user = os.environ["PG_USER"]
    pg_password = os.environ["PG_PASSWORD"]

    jdbc_url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}"

    # Full Load: ilk calismada tabloyu olusturur, sonraki calismalarda truncate + overwrite yapar
    (
        df_clean.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "public.clean_data_transactions")
        .option("user", pg_user)
        .option("password", pg_password)
        .option("driver", "org.postgresql.Driver")
        .option("truncate", "true")
        .mode("overwrite")
        .save()
    )

    df_clean.unpersist()
    print("public.clean_data_transactions tablosuna full load tamamlandi.")
    spark.stop()


if __name__ == "__main__":
    main()