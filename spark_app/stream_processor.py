"""PySpark Structured Streaming job for real-time PaySim1 fraud risk scoring."""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "paysim-transactions"
OUTPUT_PATH = "/opt/data/parquet/scored_transactions"
CHECKPOINT_PATH = "/opt/data/checkpoint/scored_transactions"

PAYSIM_SCHEMA = StructType(
    [
        StructField("step", IntegerType(), True),
        StructField("type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("nameOrig", StringType(), True),
        StructField("oldbalanceOrg", DoubleType(), True),
        StructField("newbalanceOrig", DoubleType(), True),
        StructField("nameDest", StringType(), True),
        StructField("oldbalanceDest", DoubleType(), True),
        StructField("newbalanceDest", DoubleType(), True),
        StructField("isFraud", IntegerType(), True),
        StructField("isFlaggedFraud", IntegerType(), True),
    ]
)


def build_spark_session() -> SparkSession:
    """Create and configure the SparkSession for streaming execution."""
    spark = (
        SparkSession.builder.appName("PaySim1RealTimeFraudDetection")
        .config("spark.sql.shuffle.partitions", "6")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def score_transactions(df):
    """Apply rule-based fraud risk scoring without post-transaction balance leakage."""
    is_risky_type = F.col("type").isin("TRANSFER", "CASH_OUT")
    is_full_drain = (F.col("oldbalanceOrg") > 0) & (
        F.col("amount") >= F.col("oldbalanceOrg") * 0.99
    )
    is_large_tx = F.col("amount") >= 200000.0
    is_zero_dest = (F.col("oldbalanceDest") == 0) & (F.col("amount") > 0)

    risky_score = (
        F.lit(20)
        + F.when(is_full_drain, F.lit(50)).otherwise(F.lit(0))
        + F.when(is_large_tx, F.lit(25)).otherwise(F.lit(0))
        + F.when(is_zero_dest, F.lit(5)).otherwise(F.lit(0))
    )

    risk_score_col = F.when(~is_risky_type, F.lit(5)).otherwise(risky_score)

    return (
        df.withColumn("processed_at", F.current_timestamp())
        .withColumn("is_risky_type", is_risky_type)
        .withColumn("is_full_drain", is_full_drain)
        .withColumn("is_large_tx", is_large_tx)
        .withColumn("risk_score", risk_score_col.cast(IntegerType()))
        .withColumn(
            "predicted_fraud",
            F.when(F.col("risk_score") >= 70, F.lit(1)).otherwise(F.lit(0)),
        )
        .withColumn(
            "recommended_action",
            F.when(F.col("risk_score") >= 70, F.lit("AUTO-HOLD & VERIFIKASI OTP"))
            .when(F.col("risk_score") >= 45, F.lit("FLAG REVIEW ANALIS"))
            .otherwise(F.lit("LOLOS OTOMATIS")),
        )
    )


def main() -> None:
    spark = build_spark_session()

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 5000)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_stream = (
        raw_stream.selectExpr("CAST(value AS STRING) AS json_payload")
        .select(F.from_json(F.col("json_payload"), PAYSIM_SCHEMA).alias("data"))
        .select("data.*")
        .filter(F.col("type").isNotNull() & F.col("amount").isNotNull())
    )

    scored_stream = score_transactions(parsed_stream)

    query = (
        scored_stream.writeStream.format("parquet")
        .outputMode("append")
        .partitionBy("type")
        .option("path", OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="3 seconds")
        .start()
    )

    print(
        f"[Spark] Streaming aktif: topic='{KAFKA_TOPIC}' -> '{OUTPUT_PATH}' (trigger=3s)",
        flush=True,
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
