"""
streaming_consumer.py
======================
Big Data Essentials Course Project - Jimmy Group
Real-Time E-Commerce Order Fraud Detection & Analytics

Reads real-time order events from the Kafka topic "ecommerce-orders" using
PySpark Structured Streaming, applies feature engineering identical to
training, loads the pre-trained MLlib PipelineModel (see train_model.py),
scores each incoming order for fraud probability, and writes the enriched
predictions to MySQL / AWS RDS in micro-batches via foreachBatch + JDBC.

Run with spark-submit, including the Kafka + MySQL connector packages:

    spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,mysql:mysql-connector-java:8.0.33 \
      streaming_consumer.py \
      --model hdfs:///user/jimmy_group/ecommerce_project/models/fraud_rf_model \
      --kafka-broker localhost:9092 \
      --topic ecommerce-orders \
      --checkpoint hdfs:///user/jimmy_group/ecommerce_project/checkpoints \
      --db-host <rds-endpoint-or-localhost> \
      --db-name jimmy_ecommerce \
      --db-user jimmy_user \
      --db-password <password>
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, DoubleType, StringType
)
from pyspark.ml import PipelineModel


ORDER_EVENT_SCHEMA = StructType([
    StructField("order_id", IntegerType()),
    StructField("customer_id", IntegerType()),
    StructField("customer_age", IntegerType()),
    StructField("customer_country", StringType()),
    StructField("product_category", StringType()),
    StructField("product_price", DoubleType()),
    StructField("quantity", IntegerType()),
    StructField("total_amount", DoubleType()),
    StructField("payment_method", StringType()),
    StructField("device_type", StringType()),
    StructField("shipping_distance_km", DoubleType()),
    StructField("num_previous_orders", IntegerType()),
    StructField("is_new_customer", IntegerType()),
    StructField("order_timestamp", StringType()),
    StructField("hour_of_day", IntegerType()),
    StructField("day_of_week", IntegerType()),
])


def make_foreach_batch_writer(jdbc_url, db_properties, table_name):
    """Returns a function suitable for `.foreachBatch(...)` that writes each
    streaming micro-batch of scored predictions to MySQL/RDS via JDBC."""

    def write_batch(batch_df, batch_id):
        count = batch_df.count()
        print(f"[batch {batch_id}] writing {count} scored orders to {table_name}")
        if count == 0:
            return
        (
            batch_df
            .withColumn("fraud_probability", F.round(F.col("fraud_probability"), 4))
            .write
            .jdbc(url=jdbc_url, table=table_name, mode="append", properties=db_properties)
        )

    return write_batch


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", type=str, required=True)
    parser.add_argument("--kafka-broker", type=str, default="localhost:9092")
    parser.add_argument("--topic", type=str, default="ecommerce-orders")
    parser.add_argument("--checkpoint", type=str, required=True)
    parser.add_argument("--db-host", type=str, required=True)
    parser.add_argument("--db-port", type=str, default="3306")
    parser.add_argument("--db-name", type=str, required=True)
    parser.add_argument("--db-user", type=str, required=True)
    parser.add_argument("--db-password", type=str, required=True)
    parser.add_argument("--db-table", type=str, default="order_predictions")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("JimmyGroup-FraudStreamingScorer")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"Loading trained MLlib pipeline model from: {args.model}")
    model = PipelineModel.load(args.model)

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_broker)
        .option("subscribe", args.topic)
        .option("startingOffsets", "latest")
        .load()
    )

    # Kafka messages arrive as (key, value) byte columns -- parse the JSON value
    parsed = (
        raw_stream
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(F.from_json("json_str", ORDER_EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_received_at", F.current_timestamp())
    )

    # Apply the SAME trained pipeline used in training (feature engineering +
    # model are bundled together, so this guarantees train/serve consistency)
    scored = model.transform(parsed)

    # Extract probability of the positive (fraud) class from the ML Vector column
    extract_fraud_prob = F.udf(lambda v: float(v[1]), DoubleType())

    result = (
        scored
        .withColumn("fraud_probability", extract_fraud_prob(F.col("probability")))
        .withColumn("is_predicted_fraud", F.col("prediction").cast("int"))
        .select(
            "order_id", "customer_id", "customer_country", "product_category",
            "total_amount", "payment_method", "device_type", "order_timestamp",
            "fraud_probability", "is_predicted_fraud", "event_received_at",
        )
    )

    jdbc_url = f"jdbc:mysql://{args.db_host}:{args.db_port}/{args.db_name}"
    db_properties = {
        "user": args.db_user,
        "password": args.db_password,
        "driver": "com.mysql.cj.jdbc.Driver",
    }

    query = (
        result.writeStream
        .foreachBatch(make_foreach_batch_writer(jdbc_url, db_properties, args.db_table))
        .option("checkpointLocation", args.checkpoint)
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("Streaming query started. Awaiting termination (Ctrl+C to stop)...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
