#!/bin/bash
# ==============================================================================
# create_topic.sh
# Big Data Essentials Course Project - Jimmy Group
#
# Creates the Kafka topic that will carry the real-time e-commerce order
# event stream. Run this once, after ZooKeeper and the Kafka broker are up.
# ==============================================================================

set -e

KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
TOPIC_NAME="ecommerce-orders"
BROKER="localhost:9092"

echo "== Creating Kafka topic: ${TOPIC_NAME} =="
"${KAFKA_HOME}/bin/kafka-topics.sh" \
    --create \
    --topic "${TOPIC_NAME}" \
    --bootstrap-server "${BROKER}" \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

echo "== Topic list =="
"${KAFKA_HOME}/bin/kafka-topics.sh" --list --bootstrap-server "${BROKER}"

echo "== Describe topic =="
"${KAFKA_HOME}/bin/kafka-topics.sh" --describe --topic "${TOPIC_NAME}" --bootstrap-server "${BROKER}"
