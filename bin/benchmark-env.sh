#!/usr/bin/env bash

# Please set these variables before running this Flink benchmark.
# Environment variables take precedence over the defaults below.

FLINK_HOME=${FLINK_HOME:-/opt/flink}

JAVA_HOME=${JAVA_HOME:-/opt/java}

# Optional: Kafka home for kafka-topics.sh (topic cleanup).
# If unset, kafka-topics.sh must be on PATH.
# KAFKA_HOME=/opt/kafka

