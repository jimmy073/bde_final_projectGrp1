"""
train_model.py
===============
Big Data Essentials Course Project - Jimmy Group
Real-Time E-Commerce Order Fraud Detection & Analytics

Trains a fraud-classification model on the historical order data stored in
HDFS using Apache Spark's MLlib, evaluates it, and saves the fitted pipeline
so the streaming consumer (streaming_consumer.py) can load and reuse it for
real-time predictions.

Usage:
    spark-submit train_model.py \
        --input hdfs:///user/jimmy_group/ecommerce_project/raw/ecommerce_orders.csv \
        --model-out hdfs:///user/jimmy_group/ecommerce_project/models/fraud_rf_model

For local testing without a Hadoop cluster, --input/--model-out can point to
local paths instead of hdfs:// URIs.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator


CATEGORICAL_COLS = ["customer_country", "product_category", "payment_method", "device_type"]
NUMERIC_COLS = [
    "customer_age", "product_price", "quantity", "total_amount",
    "shipping_distance_km", "num_previous_orders", "is_new_customer",
    "hour_of_day", "day_of_week",
]
LABEL_COL = "is_fraud"


def build_pipeline(algorithm: str):
    indexers = [
        StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
        for c in CATEGORICAL_COLS
    ]
    encoders = [
        OneHotEncoder(inputCol=f"{c}_idx", outputCol=f"{c}_ohe")
        for c in CATEGORICAL_COLS
    ]
    assembler = VectorAssembler(
        inputCols=NUMERIC_COLS + [f"{c}_ohe" for c in CATEGORICAL_COLS],
        outputCol="features",
    )

    if algorithm == "logreg":
        clf = LogisticRegression(featuresCol="features", labelCol=LABEL_COL, maxIter=50)
    else:
        clf = RandomForestClassifier(
            featuresCol="features", labelCol=LABEL_COL,
            numTrees=150, maxDepth=8, seed=42,
        )

    return Pipeline(stages=indexers + encoders + [assembler, clf])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=str, required=True)
    parser.add_argument("--model-out", type=str, required=True)
    parser.add_argument("--algorithm", choices=["random_forest", "logreg"], default="random_forest")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("JimmyGroup-FraudModelTraining")
        .getOrCreate()
    )

    print(f"Reading training data from: {args.input}")
    df = spark.read.csv(args.input, header=True, inferSchema=True)
    df = df.dropna()
    print(f"Training rows: {df.count():,}")
    print("Fraud rate:", df.select(F.mean(LABEL_COL)).first()[0])

    train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)

    pipeline = build_pipeline(args.algorithm)
    print(f"Training {args.algorithm} model...")
    model = pipeline.fit(train_df)

    predictions = model.transform(test_df)

    auc_eval = BinaryClassificationEvaluator(
        labelCol=LABEL_COL, rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    f1_eval = MulticlassClassificationEvaluator(
        labelCol=LABEL_COL, predictionCol="prediction", metricName="f1"
    )
    acc_eval = MulticlassClassificationEvaluator(
        labelCol=LABEL_COL, predictionCol="prediction", metricName="accuracy"
    )
    precision_eval = MulticlassClassificationEvaluator(
        labelCol=LABEL_COL, predictionCol="prediction", metricName="weightedPrecision"
    )
    recall_eval = MulticlassClassificationEvaluator(
        labelCol=LABEL_COL, predictionCol="prediction", metricName="weightedRecall"
    )

    print("\n===== Test Set Evaluation =====")
    print(f"AUC-ROC          : {auc_eval.evaluate(predictions):.4f}")
    print(f"Accuracy         : {acc_eval.evaluate(predictions):.4f}")
    print(f"Weighted Precision: {precision_eval.evaluate(predictions):.4f}")
    print(f"Weighted Recall  : {recall_eval.evaluate(predictions):.4f}")
    print(f"F1-score         : {f1_eval.evaluate(predictions):.4f}")

    print("\nConfusion matrix:")
    predictions.groupBy(LABEL_COL, "prediction").count().orderBy(LABEL_COL, "prediction").show()

    print(f"\nSaving model to: {args.model_out}")
    model.write().overwrite().save(args.model_out)

    spark.stop()


if __name__ == "__main__":
    main()
