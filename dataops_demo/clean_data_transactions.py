import os
import tempfile

import boto3
from botocore.config import Config

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# Source configuration
S3_ENDPOINT = "http://rustfs:9000"
S3_BUCKET = "dataops-bronze"
S3_OBJECT = "raw/dirty_store_transactions.csv"

# Target configuration
JDBC_URL = "jdbc:postgresql://postgres_target:5432/traindb"
JDBC_TABLE = "public.clean_data_transactions"
JDBC_DRIVER = "org.postgresql.Driver"

REQUIRED_COLUMNS = [
    "store_id",
    "store_location",
    "product_category",
    "product_id",
    "mrp",
    "cp",
    "discount",
    "sp",
    "date",
]


def create_spark_session():
    """Initialize the Spark session."""

    spark = (
        SparkSession.builder
        .appName("DataOpsCleanTransactions")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark


def download_dataset(file_path):
    """Download the raw dataset from RustFS."""

    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"}
        )
    )

    s3.download_file(
        S3_BUCKET,
        S3_OBJECT,
        file_path
    )

    print("Dataset downloaded successfully from RustFS")


def extract_data(spark, file_path):
    """Read the CSV dataset into a Spark DataFrame."""

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "FAILFAST")
        .csv(file_path)
    )

    return df


def transform_data(df):
    """Clean and transform the raw transaction data."""

    raw_count = df.count()

    print(f"Raw record count: {raw_count}")

    # Standardize column names
    df = df.toDF(*[
        column.strip().lower()
        for column in df.columns
    ])

    # Validate required columns
    missing_columns = set(REQUIRED_COLUMNS) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    df = df.select(*REQUIRED_COLUMNS)

    # Remove whitespace and convert empty strings to null
    for column in df.columns:
        df = df.withColumn(
            column,
            F.when(
                F.trim(F.col(column)) == "",
                None
            ).otherwise(F.trim(F.col(column)))
        )

    # Remove unwanted characters from store location
    df = df.withColumn(
        "store_location",
        F.trim(
            F.regexp_replace(
                F.col("store_location"),
                r"[^a-zA-Z\s]",
                ""
            )
        )
    )

    # Clean product ID
    df = df.withColumn(
        "product_id",
        F.regexp_replace(
            F.col("product_id"),
            r"[^0-9]",
            ""
        )
    )

    df = df.withColumn(
        "product_id",
        F.expr("try_cast(product_id AS INT)")
    )

    # Clean monetary columns
    monetary_columns = [
        "mrp",
        "cp",
        "discount",
        "sp"
    ]

    for column in monetary_columns:
        df = df.withColumn(
            column,
            F.regexp_replace(
                F.col(column),
                r"[$,]",
                ""
            )
        )

        df = df.withColumn(
            column,
            F.expr(
                f"try_cast({column} AS DECIMAL(12,2))"
            )
        )

    # Convert date column
    df = df.withColumn(
        "date",
        F.expr("try_cast(date AS DATE)")
    )

    # Convert locations that became empty after cleaning to null
    df = df.withColumn(
        "store_location",
        F.when(
            F.col("store_location") == "",
            None
        ).otherwise(F.col("store_location"))
    )

    # Remove records containing missing or invalid values
    before_null_removal = df.count()

    df = df.dropna(subset=REQUIRED_COLUMNS)

    after_null_removal = df.count()

    print(
        "Missing or invalid records removed:",
        before_null_removal - after_null_removal
    )

    # Remove invalid monetary values and product IDs
    df = df.filter(
        (F.col("product_id") > 0) &
        (F.col("mrp") >= 0) &
        (F.col("cp") >= 0) &
        (F.col("discount") >= 0) &
        (F.col("sp") >= 0)
    )

    after_validation = df.count()

    print(
        "Invalid numeric records removed:",
        after_null_removal - after_validation
    )

    # Remove duplicate records after cleaning
    df = df.dropDuplicates()

    clean_count = df.count()

    print(
        "Duplicate records removed:",
        after_validation - clean_count
    )

    print(f"Clean record count: {clean_count}")
    print(f"Total records removed: {raw_count - clean_count}")

    # Prevent an empty dataset from being loaded
    if clean_count == 0:
        raise ValueError(
            "No valid records remain after cleaning"
        )

    return df


def load_data(df):
    """Write cleaned transactions to PostgreSQL."""

    (
        df.coalesce(1)
        .write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", JDBC_TABLE)
        .option("user", os.environ["TARGET_POSTGRES_USER"])
        .option("password", os.environ["TARGET_POSTGRES_PASSWORD"])
        .option("driver", JDBC_DRIVER)
        .mode("overwrite")
        .save()
    )

    print("Data successfully loaded into PostgreSQL")
    print(f"Target table: {JDBC_TABLE}")


def main():
    """Execute the complete ETL pipeline."""

    spark = create_spark_session()

    try:
        with tempfile.TemporaryDirectory() as temp_dir:

            file_path = os.path.join(
                temp_dir,
                "dirty_store_transactions.csv"
            )

            # Extract
            download_dataset(file_path)

            raw_df = extract_data(spark, file_path)

            # Transform
            clean_df = transform_data(raw_df)

            print("Cleaned data schema:")
            clean_df.printSchema()

            print("Sample cleaned records:")
            clean_df.show(10, truncate=False)

            # Load
            load_data(clean_df)

            print("ETL pipeline completed successfully")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()