#!/bin/bash
# ==============================================================================
# hdfs_setup.sh
# Big Data Essentials Course Project - Jimmy Group
# Real-Time E-Commerce Order Fraud Detection & Analytics
#
# Uploads the generated order dataset into HDFS so it can be:
#   (a) used as the historical/training data source for MLlib model training
#   (b) read by the Kafka producer to simulate a real-time order stream
#
# Prerequisites: a running Hadoop cluster (or pseudo-distributed single-node
# setup) with HDFS started (start-dfs.sh) and $HADOOP_HOME/bin on your PATH.
# ==============================================================================

set -e

HDFS_BASE_DIR="/user/jimmy_group/ecommerce_project"
LOCAL_DATA_FILE="../data/ecommerce_orders.csv"

echo "== Creating HDFS directory structure =="
hdfs dfs -mkdir -p "${HDFS_BASE_DIR}/raw"
hdfs dfs -mkdir -p "${HDFS_BASE_DIR}/models"
hdfs dfs -mkdir -p "${HDFS_BASE_DIR}/checkpoints"

echo "== Uploading dataset to HDFS =="
hdfs dfs -put -f "${LOCAL_DATA_FILE}" "${HDFS_BASE_DIR}/raw/ecommerce_orders.csv"

echo "== Verifying upload =="
hdfs dfs -ls -h "${HDFS_BASE_DIR}/raw/"
hdfs dfs -du -h "${HDFS_BASE_DIR}/raw/ecommerce_orders.csv"

echo "== Done. HDFS path for training script: hdfs://<namenode>:9000${HDFS_BASE_DIR}/raw/ecommerce_orders.csv =="
