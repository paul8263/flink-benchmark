#!/usr/bin/env bash

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
. "$SCRIPT_DIR/benchmark-env.sh"
. "$SCRIPT_DIR/functions.sh"

usage() {
  cat <<EOF
Usage: $0 [OPTIONS] [COMMAND]

Commands:
  datagen        Run Kafka datagen
  benchmark      Submit Window or Latency benchmark
  analyzer       Run Kafka result analyzer
  latency-all    Submit latency job, wait for RUNNING, run datagen, cancel job
  window-all     Run datagen to build the backlog, then submit Window benchmark
  cancel [id]    Cancel the last submitted job or the given job ID
  cleanup        Delete input/output Kafka topics
  interactive    Show the interactive menu (default)

Options:
  -n, --non-interactive  Read parameters from environment variables
  -h, --help             Show this help

Environment variables for non-interactive mode:
  BOOTSTRAP_SERVER, INPUT_TOPIC, OUTPUT_TOPIC, PARALLELISM, WINDOW_SIZE,
  BUFFER_TIMEOUT, ACKS, THREADS, INTERVAL, MESSAGE_COUNT_PER_BATCH,
  PAYLOAD_TYPE, STOP_AFTER_TIME, STOP_AFTER_COUNT, GROUP_ID,
  ANALYZER_OFFSET, ANALYZER_DURATION, BENCHMARK_TYPE (window|latency),
  WAIT_FOR_JOB (1|0), START_DATAGEN (1|0), AUTO_CANCEL (1|0),
  CONFIRM_CLEANUP (1|0), KAFKA_HOME.
EOF
}

NON_INTERACTIVE=${NON_INTERACTIVE:-0}
COMMAND=""
CANCEL_JOB_ID=""

while (( $# > 0 )); do
  case "$1" in
    -n|--non-interactive)
      NON_INTERACTIVE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    datagen|benchmark|analyzer|cancel|cleanup|latency-all|window-all|interactive)
      COMMAND=$1
      shift
      ;;
    *)
      if [[ "$COMMAND" == "cancel" && -z "$CANCEL_JOB_ID" ]]; then
        CANCEL_JOB_ID=$1
        shift
      else
        echo "Unknown argument: $1"
        usage
        exit 1
      fi
      ;;
  esac
done

export NON_INTERACTIVE

case "$COMMAND" in
  cancel)
    cancel_last_job "$CANCEL_JOB_ID"
    exit $?
    ;;
  cleanup)
    run_cleanup
    exit $?
    ;;
  datagen)
    set_java_command
    run_kafka_datagen
    exit $?
    ;;
  analyzer)
    set_java_command
    run_kafka_result_analyzer
    exit $?
    ;;
  benchmark)
    set_java_command
    run_benchmark
    exit $?
    ;;
  latency-all)
    set_java_command
    run_latency_all
    exit $?
    ;;
  window-all)
    set_java_command
    run_window_all
    exit $?
    ;;
  interactive|"")
    ;;
  *)
    echo "Unknown command: $COMMAND"
    usage
    exit 1
    ;;
esac

if [[ "$NON_INTERACTIVE" == "1" ]]; then
  echo "Error: a command is required in non-interactive mode."
  usage
  exit 1
fi

set_java_command
welcome
display_path

echo "1) Run Kafka datagen"
echo "2) Run Benchmark"
echo "3) Run Kafka result analyzer"
echo "4) Clean up Kafka topics"
echo -e "\n"

read -r -p "Please input your choice(0 to exit): " CHOICE

case "$CHOICE" in
  1)
    run_kafka_datagen
    ;;
  2)
    run_benchmark
    ;;
  3)
    run_kafka_result_analyzer
    ;;
  4)
    run_cleanup
    ;;
  0)
    echo "Bye"
    exit 0
    ;;
  *)
    echo "Invalid choice"
    exit 1
    ;;
esac
