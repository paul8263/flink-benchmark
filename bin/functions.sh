#!/usr/bin/env bash

FLINK_JOB_JAR_NAME="benchmark-*.jar"
KAFKA_DATAGEN_JAR_NAME="kafka-datagen-*.jar"
KAFKA_RESULT_ANALYZER_JAR_NAME="kafka-result-analyzer-*.jar"

CURRENT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)

JOB_ID_FILE="${JOB_ID_FILE:-$CURRENT_DIR/.last-job-id}"
APP_PREFIX_FILE="${APP_PREFIX_FILE:-$CURRENT_DIR/.last-app-prefix}"

LAST_JOB_ID=""
LAST_APP_PREFIX=""

command_exists() {
  command -v "$1" >/dev/null 2>&1
}

resolve_path() {
  local target=$1
  if command_exists realpath; then
    realpath "$target"
  elif readlink -f / >/dev/null 2>&1; then
    readlink -f "$target"
  else
    local dir
    dir=$(cd "$(dirname "$target")" && pwd -P) || return 1
    echo "$dir/$(basename "$target")"
  fi
}

resolve_jar() {
  local pattern=$1
  local matches=()
  shopt -s nullglob
  matches=("$CURRENT_DIR/../"$pattern)
  shopt -u nullglob

  if (( ${#matches[@]} == 0 )); then
    echo ""
    return 1
  fi
  if (( ${#matches[@]} > 1 )); then
    echo "Warning: multiple jars match $pattern; using ${matches[0]}" >&2
  fi
  resolve_path "${matches[0]}"
}

FLINK_JOB_JAR_PATH=$(resolve_jar "$FLINK_JOB_JAR_NAME")
KAFKA_DATAGEN_JAR_PATH=$(resolve_jar "$KAFKA_DATAGEN_JAR_NAME")
KAFKA_RESULT_ANALYZER_JAR_PATH=$(resolve_jar "$KAFKA_RESULT_ANALYZER_JAR_NAME")

KAFKA_TOPICS_CMD=""
if [[ -n "${KAFKA_HOME:-}" && -x "$KAFKA_HOME/bin/kafka-topics.sh" ]]; then
  KAFKA_TOPICS_CMD="$KAFKA_HOME/bin/kafka-topics.sh"
elif command_exists kafka-topics.sh; then
  KAFKA_TOPICS_CMD="kafka-topics.sh"
fi

welcome() {
  echo "=============================================="
  echo "======                                  ======"
  echo "======  Flink benchmark project v1.2.0  ======"
  echo "======      Author: Paul Zhang          ======"
  echo "======                                  ======"
  echo "=============================================="
  echo -e "\n"
}

display_path() {
  echo "Found jar files location:"
  echo "  Flink job:       ${FLINK_JOB_JAR_PATH:-<not found>}"
  echo "  Kafka datagen:   ${KAFKA_DATAGEN_JAR_PATH:-<not found>}"
  echo "  Result analyzer: ${KAFKA_RESULT_ANALYZER_JAR_PATH:-<not found>}"
}

set_java_command() {
  if [[ -n "${JAVA_HOME:-}" && -x "$JAVA_HOME/bin/java" ]]; then
    JAVA_COMMAND="$JAVA_HOME/bin/java"
  elif command_exists java; then
    JAVA_COMMAND="java"
  fi

  if [[ -z "${JAVA_COMMAND:-}" ]]; then
    echo "Error: Cannot locate Java. Set JAVA_HOME or add java to PATH."
    exit 1
  fi
}

validate_flink_home() {
  if [[ -z "${FLINK_HOME:-}" || ! -x "$FLINK_HOME/bin/flink" ]]; then
    echo "Error: Cannot find \$FLINK_HOME/bin/flink. Set FLINK_HOME in benchmark-env.sh."
    exit 1
  fi
}

check_jar_file_exists() {
  if [[ -z "$1" || ! -e "$1" ]]; then
    echo "Cannot locate jar file in: ${1:-<empty>}"
    exit 1
  fi
}

prompt_var() {
  local var_name=$1
  local prompt_text=$2
  local default_value=${3:-}
  local current_value=${!var_name:-}
  local input

  if [[ "${NON_INTERACTIVE:-0}" == "1" ]]; then
    printf -v "$var_name" '%s' "${current_value:-$default_value}"
  else
    read -r -p "$prompt_text" input
    printf -v "$var_name" '%s' "${input:-${current_value:-$default_value}}"
  fi
}

prompt_yes_no() {
  local prompt_text=$1
  local default_answer=${2:-N}

  if [[ "${NON_INTERACTIVE:-0}" == "1" ]]; then
    [[ "${AUTO_CONFIRM:-0}" == "1" ]]
    return
  fi

  local answer
  read -r -p "$prompt_text" answer
  [[ "${answer:-$default_answer}" =~ ^[Yy]$ ]]
}

cleanup_topics() {
  local bootstrap=$1
  shift

  if [[ -z "$KAFKA_TOPICS_CMD" ]]; then
    echo "Error: kafka-topics.sh not found. Set KAFKA_HOME or add Kafka bin to PATH."
    return 1
  fi

  local topic
  for topic in "$@"; do
    echo "Deleting topic: $topic"
    "$KAFKA_TOPICS_CMD" --bootstrap-server "$bootstrap" \
      --delete --if-exists --topic "$topic"
  done
}

save_job_context() {
  local job_id=$1
  local app_prefix=$2

  LAST_JOB_ID=$job_id
  LAST_APP_PREFIX=$app_prefix

  if [[ -n "$job_id" ]]; then
    printf '%s\n' "$job_id" > "$JOB_ID_FILE"
  fi
  if [[ -n "$app_prefix" ]]; then
    printf '%s\n' "$app_prefix" > "$APP_PREFIX_FILE"
  fi
}

extract_job_id() {
  sed -n 's/.*JobID \([0-9a-fA-F]\{32\}\).*/\1/p' | tail -n 1
}

submit_flink_job() {
  local app_prefix=$1
  shift

  rm -f "$JOB_ID_FILE" "$APP_PREFIX_FILE"

  local output
  local status
  output=$("$FLINK_HOME/bin/flink" run "$@" 2>&1)
  status=$?
  printf '%s\n' "$output"

  if (( status != 0 )); then
    return "$status"
  fi

  local job_id
  job_id=$(printf '%s\n' "$output" | extract_job_id)
  save_job_context "$job_id" "$app_prefix"

  if [[ -n "$job_id" ]]; then
    echo "Submitted job ID: $job_id"
    echo "Stored job ID in: $JOB_ID_FILE"
  else
    echo "Warning: could not parse JobID from flink output."
  fi
}

find_yarn_app_id() {
  local app_prefix=$1
  [[ -z "$app_prefix" ]] && return 1
  command_exists yarn || return 1
  yarn application -list -appStates RUNNING,ACCEPTED 2>/dev/null \
    | awk -v prefix="$app_prefix" 'index($0, prefix) {print $1; exit}'
}

cancel_last_job() {
  local job_id=${1:-}
  local app_prefix=${2:-}

  if [[ -z "$job_id" && -f "$JOB_ID_FILE" ]]; then
    job_id=$(cat "$JOB_ID_FILE")
  fi
  if [[ -z "$app_prefix" && -f "$APP_PREFIX_FILE" ]]; then
    app_prefix=$(cat "$APP_PREFIX_FILE")
  fi

  local canceled=0
  if [[ -n "$job_id" && -x "${FLINK_HOME:-}/bin/flink" ]]; then
    if "$FLINK_HOME/bin/flink" cancel "$job_id" 2>/dev/null; then
      canceled=1
    fi
  fi

  if (( ! canceled )) && [[ -n "$app_prefix" ]]; then
    local app_id
    app_id=$(find_yarn_app_id "$app_prefix" || true)
    if [[ -n "$app_id" ]] && command_exists yarn; then
      if yarn application -kill "$app_id"; then
        canceled=1
      fi
    fi
  fi

  if (( canceled )); then
    echo "Canceled job ${job_id:-$app_prefix}."
    rm -f "$JOB_ID_FILE" "$APP_PREFIX_FILE"
    return 0
  fi

  echo "Could not cancel job ${job_id:-$app_prefix}; cancel it manually."
  return 1
}

wait_for_yarn_application() {
  local app_prefix=$1
  local timeout_seconds=${2:-300}
  local waited=0

  if [[ -z "$app_prefix" ]]; then
    echo "Warning: no YARN application prefix; cannot wait for the job state."
    return 1
  fi

  if ! command_exists yarn; then
    echo "Warning: 'yarn' command not found; cannot wait for the job state."
    return 1
  fi

  echo "Waiting for YARN application '$app_prefix' to be RUNNING (timeout ${timeout_seconds}s)..."
  while (( waited < timeout_seconds )); do
    if yarn application -list -appStates RUNNING 2>/dev/null | grep -Fq -- "$app_prefix"; then
      echo "YARN application is RUNNING: $app_prefix"
      return 0
    fi
    sleep 5
    waited=$((waited + 5))
  done

  echo "Warning: timed out waiting for YARN application '$app_prefix'."
  return 1
}

run_kafka_datagen() {
  local default_bootstrap=${1:-}
  local default_topic=${2:-}

  echo "Run Kafka datagen"
  check_jar_file_exists "$KAFKA_DATAGEN_JAR_PATH"

  if [[ -n "$default_bootstrap" ]]; then
    BOOTSTRAP_SERVER=$default_bootstrap
  else
    prompt_var BOOTSTRAP_SERVER "Kafka bootstrap server: "
  fi

  if [[ -n "$default_topic" ]]; then
    INPUT_TOPIC=$default_topic
  else
    prompt_var INPUT_TOPIC "Input topic: " "input"
  fi

  prompt_var ACKS "Acks (default 0; use all when pre-loading a backlog): " "0"
  prompt_var THREADS "Number of sender threads (default 1): " "1"
  prompt_var INTERVAL "Message send interval in ms (default 10): " "10"
  prompt_var MESSAGE_COUNT_PER_BATCH "Messages per interval (default 5): " "5"
  prompt_var PAYLOAD_TYPE "Payload type uuid/1kb (default uuid): " "uuid"
  prompt_var STOP_AFTER_TIME "Stop after seconds (empty = default 60): " ""
  prompt_var STOP_AFTER_COUNT "Stop after message count (empty = no limit): " ""

  if [[ -z "${BOOTSTRAP_SERVER:-}" || -z "${INPUT_TOPIC:-}" ]]; then
    echo "Error: Kafka bootstrap server and topic are required."
    return 1
  fi

  if [[ -n "$STOP_AFTER_TIME" && -n "$STOP_AFTER_COUNT" ]]; then
    echo "Both -s and -m were provided; -m takes precedence."
  fi

  local args=(
    -b "$BOOTSTRAP_SERVER"
    -t "$INPUT_TOPIC"
    -a "$ACKS"
    -n "$THREADS"
    -i "$INTERVAL"
    -c "$MESSAGE_COUNT_PER_BATCH"
    -p "$PAYLOAD_TYPE"
  )
  if [[ -n "$STOP_AFTER_TIME" ]]; then
    args+=(-s "$STOP_AFTER_TIME")
  fi
  if [[ -n "$STOP_AFTER_COUNT" ]]; then
    args+=(-m "$STOP_AFTER_COUNT")
  fi

  "$JAVA_COMMAND" -jar "$KAFKA_DATAGEN_JAR_PATH" "${args[@]}"
}

run_kafka_result_analyzer() {
  echo "Run Kafka result analyzer"
  check_jar_file_exists "$KAFKA_RESULT_ANALYZER_JAR_PATH"

  prompt_var BOOTSTRAP_SERVER "Kafka bootstrap server: "
  prompt_var OUTPUT_TOPIC "Output topic: " "output"

  local default_group="result-analyzer-$(date +%s)"
  prompt_var GROUP_ID "Kafka group id (default $default_group): " "$default_group"
  prompt_var ANALYZER_OFFSET "Offset reset earliest/latest (default earliest): " "earliest"
  prompt_var ANALYZER_DURATION "Analysis duration in seconds (default 60): " "60"

  if [[ -z "${BOOTSTRAP_SERVER:-}" || -z "${OUTPUT_TOPIC:-}" ]]; then
    echo "Error: Kafka bootstrap server and output topic are required."
    return 1
  fi

  "$JAVA_COMMAND" -jar "$KAFKA_RESULT_ANALYZER_JAR_PATH" \
    -b "$BOOTSTRAP_SERVER" -t "$OUTPUT_TOPIC" -g "$GROUP_ID" \
    --offset "$ANALYZER_OFFSET" --duration "$ANALYZER_DURATION"
}

submit_window_benchmark() {
  validate_flink_home
  check_jar_file_exists "$FLINK_JOB_JAR_PATH"

  prompt_var BOOTSTRAP_SERVER "kafka bootstrap server: "
  prompt_var INPUT_TOPIC "Input topic (must be pre-loaded with backlog): " "input"
  prompt_var OUTPUT_TOPIC "Output topic: " "output"
  prompt_var PARALLELISM "Parallelism (should match input partitions): " "4"
  prompt_var WINDOW_SIZE "Window size(seconds): " "60"

  if [[ -z "${BOOTSTRAP_SERVER:-}" ]]; then
    echo "Error: Kafka bootstrap server is required."
    return 1
  fi

  echo "Note: this job starts from the earliest offset. Pre-load the input topic first."
  export HADOOP_CLASSPATH=$(hadoop classpath 2>/dev/null || true)
  submit_flink_job "" \
    -m yarn-cluster -d -c com.paultech.WindowThroughput "$FLINK_JOB_JAR_PATH" \
    --parallelism "$PARALLELISM" \
    --input-topic "$INPUT_TOPIC" --output-topic "$OUTPUT_TOPIC" \
    --bootstrap-server "$BOOTSTRAP_SERVER" \
    --offset earliest --windowSize "$WINDOW_SIZE"
}

submit_latency_benchmark() {
  validate_flink_home
  check_jar_file_exists "$FLINK_JOB_JAR_PATH"

  prompt_var BOOTSTRAP_SERVER "kafka bootstrap server: "
  prompt_var INPUT_TOPIC "Input topic: " "input"
  prompt_var OUTPUT_TOPIC "Output topic: " "output"
  prompt_var PARALLELISM "Parallelism: " "4"
  prompt_var BUFFER_TIMEOUT "Buffer timeout in ms (default 0 for latency): " "0"

  if [[ -z "${BOOTSTRAP_SERVER:-}" ]]; then
    echo "Error: Kafka bootstrap server is required."
    return 1
  fi

  local app_prefix="fb-lat-$(date +%s)"
  local app_name="${app_prefix}-$$"
  export HADOOP_CLASSPATH=$(hadoop classpath 2>/dev/null || true)
  submit_flink_job "$app_prefix" \
    -Dyarn.application.name="$app_name" \
    -m yarn-cluster -d -c com.paultech.Latency "$FLINK_JOB_JAR_PATH" \
    --parallelism "$PARALLELISM" \
    --input-topic "$INPUT_TOPIC" --output-topic "$OUTPUT_TOPIC" \
    --bootstrap-server "$BOOTSTRAP_SERVER" \
    --offset latest --bufferTimeout "$BUFFER_TIMEOUT"
}

run_benchmark() {
  echo "Run benchmark"

  local benchmark_type=${BENCHMARK_TYPE:-}
  if [[ -z "$benchmark_type" ]]; then
    if [[ "${NON_INTERACTIVE:-0}" == "1" ]]; then
      echo "Error: set BENCHMARK_TYPE=window or BENCHMARK_TYPE=latency in non-interactive mode."
      return 1
    fi

    echo "Type of benchmark:"
    echo "1) Window Throughput"
    echo "2) Latency and Throughput"

    local choice
    read -r -p "Your choice(0 to exit): " choice
    case "$choice" in
      1) benchmark_type=window ;;
      2) benchmark_type=latency ;;
      0) return 0 ;;
      *) echo "Invalid choice. Exit."; return 1 ;;
    esac
  fi

  case "$benchmark_type" in
    window)
      submit_window_benchmark || return 1
      echo "The window job keeps running after the backlog is drained."
      echo "Use './run.sh cancel' when the output stops changing."
      ;;
    latency)
      submit_latency_benchmark || return 1

      if [[ "${NON_INTERACTIVE:-0}" == "1" ]]; then
        if [[ "${START_DATAGEN:-0}" == "1" ]]; then
          if [[ "${WAIT_FOR_JOB:-1}" == "1" ]]; then
            wait_for_yarn_application "$LAST_APP_PREFIX" || true
          fi
          run_kafka_datagen "$BOOTSTRAP_SERVER" "$INPUT_TOPIC"
          local datagen_status=$?
          if [[ "${AUTO_CANCEL:-0}" == "1" ]]; then
            cancel_last_job
          fi
          return "$datagen_status"
        fi
      else
        if prompt_yes_no "Wait for the job to be RUNNING and start datagen now? (y/N): " N; then
          if wait_for_yarn_application "$LAST_APP_PREFIX"; then
            run_kafka_datagen "$BOOTSTRAP_SERVER" "$INPUT_TOPIC"
            if prompt_yes_no "Datagen finished. Cancel the benchmark job now? (y/N): " Y; then
              cancel_last_job
            fi
          else
            echo "Start datagen manually after the job is RUNNING."
          fi
        else
          echo "Start datagen manually after the job is RUNNING (menu option 1)."
          echo "Use './run.sh cancel' to cancel the job when finished."
        fi
      fi
      ;;
    *)
      echo "Error: BENCHMARK_TYPE must be window or latency."
      return 1
      ;;
  esac
}

run_latency_all() {
  submit_latency_benchmark || return 1

  if [[ "${WAIT_FOR_JOB:-1}" == "1" ]]; then
    wait_for_yarn_application "$LAST_APP_PREFIX" || {
      echo "Job state unknown; start datagen manually if needed."
    }
  fi

  run_kafka_datagen "$BOOTSTRAP_SERVER" "$INPUT_TOPIC"
  local datagen_status=$?

  if [[ "${AUTO_CANCEL:-1}" == "1" ]]; then
    cancel_last_job
  fi

  return "$datagen_status"
}

run_window_all() {
  run_kafka_datagen "$BOOTSTRAP_SERVER" "$INPUT_TOPIC" || return 1
  submit_window_benchmark || return 1
}

run_cleanup() {
  prompt_var BOOTSTRAP_SERVER "Kafka bootstrap server: "
  prompt_var INPUT_TOPIC "Input topic: " "input"
  prompt_var OUTPUT_TOPIC "Output topic: " "output"

  if [[ -z "${BOOTSTRAP_SERVER:-}" ]]; then
    echo "Error: Kafka bootstrap server is required."
    return 1
  fi

  if [[ "${NON_INTERACTIVE:-0}" == "1" ]]; then
    if [[ "${CONFIRM_CLEANUP:-0}" != "1" ]]; then
      echo "Set CONFIRM_CLEANUP=1 to delete topics in non-interactive mode."
      return 1
    fi
  else
    if ! prompt_yes_no "Delete topics '$INPUT_TOPIC' and '$OUTPUT_TOPIC'? (y/N): " N; then
      return 0
    fi
  fi

  cleanup_topics "$BOOTSTRAP_SERVER" "$INPUT_TOPIC" "$OUTPUT_TOPIC"
}
