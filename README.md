# Flink benchmark

This project is targeted to test Flink data throughput and latency with Kafka data source.

# Author

Paul Zhang

# Environment Requirement

* Flink 1.20.5
* Hadoop Yarn cluster
* Kafka 2.2 or above (3.x recommended)

If you have deployed a different Flink or Kafka version, update `flink.version` and `flink.connector.kafka.version` in `benchmark/pom.xml`, and `kafka.version` in `kafka-datagen/pom.xml` and `kafka-result-analyzer/pom.xml`, before compilation.

# Compilation

```shell
mvn clean package
```

The binary distribution locates in `benchmark-dist/target/dist/flink-benchmark`.

# Run benchmarks

## Data feeding strategy

Latency and throughput need different data feeding strategies:

* **Latency**: start the Flink job first, then run datagen. The job consumes fresh records, so the measured latency is the pipeline latency. Do not pre-load a backlog for this test; otherwise the measured latency includes the time each record waited in Kafka.
* **Throughput**: pre-load a backlog with datagen, let datagen finish (or stop it), then start the Flink job with `--offset earliest` so it drains the backlog from the beginning. The per-window counts then show the job's processing capacity. If datagen runs concurrently with the job at a fixed rate, the result is the offered load, not the maximum throughput.

## Latency benchmark

### 1. Create Kafka topic

If the input/output topic already exist, please delete them first.

```shell
./kafka-topics.sh --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 --delete --if-exists --topic input
./kafka-topics.sh --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 --delete --if-exists --topic output
```

Create input/output topic with designated number of partitions.
```shell
# Create topic with designated partitions
./kafka-topics.sh --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 --create --if-not-exists --replication-factor 1 --partitions 4 --topic output
./kafka-topics.sh --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 --create --if-not-exists --replication-factor 1 --partitions 4 --topic input
```

### 2. Start Flink job

```shell
# Latency and Throughput benchmark
./bin/flink run -m yarn-cluster -c com.paultech.Latency /path/to/benchmark/benchmark-1.2.0.jar --parallelism 4 --output-topic output --input-topic input --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667
```

> Start the job before datagen so it consumes fresh records. Do not pre-load a backlog for the latency test; see [Data feeding strategy](#data-feeding-strategy).

### 3. Start Kafka datagen

```shell
java -jar /path/to/benchmark/kafka-datagen-1.2.0.jar -t input -b kafka01:6667,kafka02:6667,kafka03:6667 -i 100 -c 5 -n 1
```

### 4. Get result

Your need to run result analyzer to calculate the histogram of latency.

```shell script
java -jar /path/to/benchmark/kafka-result-analyzer-1.2.0.jar -b kafka01:6667,kafka02:6667,kafka03:6667 -t output -g analyzer --offset earliest --duration 60
```

> Run the analyzer after the Flink job has finished, or use a `--duration` large enough to cover the output. The analyzer defaults to `latest`; the command above passes `--offset earliest` to read the result topic from the beginning. The analyzer does not commit offsets, so use a unique `-g` group if the group already has committed offsets from an older run.
>
> The analyzer's `Throughput` value is an end-to-end estimate. It is only meaningful when datagen and the job run concurrently at a stable rate. Do not use it with a pre-loaded backlog; in that case the value includes the time records spent waiting in Kafka. Use the [Window throughput benchmark](#window-throughput-benchmark) to measure processing capacity.

## Window throughput benchmark

This benchmark uses `windowAll`, which is a **non-parallel** operator: all input records are shuffled to one subtask, and the count is computed with an incremental `AggregateFunction` that keeps only a `Long` accumulator per window. As a result:

* `--parallelism` only increases the parallelism of the Kafka source; the window aggregation and the Kafka sink both run on a single subtask.
* The reported count per window is the throughput of that single window task, not the throughput of the whole cluster.
* Because the aggregation is incremental, the window state is a `Long` accumulator per window, not the raw records. Increasing `--windowSize` does not cause full-window buffering.

To measure processing capacity rather than the datagen's input rate, pre-load a backlog and then drain it.

### 1. Create Kafka topics

Create fresh input/output topics. The input topic partition count determines the maximum source parallelism; the window operator remains single-parallel.

```shell
./kafka-topics.sh --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 --delete --if-exists --topic input
./kafka-topics.sh --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 --delete --if-exists --topic output
./kafka-topics.sh --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 --create --if-not-exists --replication-factor 1 --partitions 4 --topic input
./kafka-topics.sh --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 --create --if-not-exists --replication-factor 1 --partitions 4 --topic output
```

> Topic deletion is asynchronous. If the create step reports that the topic still exists, wait a few seconds and retry, or use fresh topic names.

### 2. Pre-load the input topic (build the backlog)

Run datagen until the backlog is large enough. Use `-m` for a fixed record count or `-s` for a fixed duration, and use `-a all` so the records are persisted before the benchmark starts:

```shell
java -jar /path/to/benchmark/kafka-datagen-1.2.0.jar \
  -t input -b kafka01:6667,kafka02:6667,kafka03:6667 \
  -a all -i 1 -c 100 -n 8 -m 10000000 -p uuid
```

* Adjust `-i`, `-c`, and `-n` to build the backlog at a rate your Kafka cluster can sustain. Smaller `-i` and larger `-c`/`-n` build it faster.
* Datagen stops when `-m` is reached (or after `-s` seconds). If neither `-s` nor `-m` is given, it stops after 60 seconds by default.
* Wait for datagen to finish before starting the Flink job.
* Size the backlog to keep the job busy for at least 2-3 full windows: `backlog >= expected throughput × windowSize × 3`. If the backlog drains in less than one full window, you are measuring a partial window or the input rate.
* Use `-p 1kb` instead of `-p uuid` to test with larger records.
* Verify the stocked record count with `GetOffsetShell`; the sum of the latest offsets is the number of records in the topic (assuming no retention deletion):

```shell
./kafka-run-class.sh kafka.tools.GetOffsetShell \
  --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 \
  --topic input --time -1
```

### 3. Start the Flink job to drain the backlog

```shell
./bin/flink run -m yarn-cluster -c com.paultech.WindowThroughput \
  /path/to/benchmark/benchmark-1.2.0.jar \
  --parallelism 4 \
  --input-topic input --output-topic output \
  --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 \
  --offset earliest --windowSize 60
```

* `--offset earliest` is required. With the default `latest`, the job skips the pre-loaded backlog and may process nothing.
* Set `--parallelism` to the input topic partition count so every source subtask has work; the window and sink subtasks are still 1.
* The job keeps running after the backlog is drained. Stop it manually when the output stops changing.
* Use a fresh input/output topic for each run. With `--offset earliest`, restarting the job re-reads the whole backlog and produces duplicate window counts.

> **Note**: the count is computed with an incremental `AggregateFunction`, so the window state is only a `Long` accumulator per window; increasing `--windowSize` does not buffer the raw records. The single `windowAll` subtask remains the bottleneck. If you replace the aggregation with a function that needs all elements, then task manager memory and window size matter.

### 4. Read the result

```shell
./kafka-console-consumer.sh \
  --bootstrap-server kafka01:6667,kafka02:6667,kafka03:6667 \
  --topic output --from-beginning
```

Each output record is the number of records processed in one processing-time window.

* The first window is partial because of job startup; the last window is partial because the backlog is exhausted. Use the stable, full windows in between.
* The throughput in records/second is `count / windowSizeInSeconds`.
* If the count drops to 0, the backlog has been drained.
* The value is the throughput of the single `windowAll` subtask, not the cluster's parallel throughput.
* If the input topic has too few partitions or the Kafka broker is the bottleneck, the counts may reflect the source rate instead of the window operator. Make sure the source can feed the single window subtask faster than it can process.

# Command options

## Flink job command options

* --parallelism: Parallelism for Flink Stream Execution Environment. The Kafka source is capped by the input topic partition count; the `windowAll` operator in the window benchmark always runs with parallelism 1.
* --input-topic: Kafka topic where Flink reads data
* --output-topic: Kafka topic where Flink writes data
* --bootstrap-server: Addresses and ports for kafka brokers
* --consumer-group: Kafka consumer group id for the source. Default: `flink-bench`. With `--offset earliest`, the source starts from the earliest offset regardless of committed offsets.
* --offset: Consume kafka topic from latest offset or earliest offset. Use `earliest` when draining a pre-loaded backlog. Valid options: latest, earliest
* --bufferTimeout: Network buffer timeout in milliseconds. If omitted, Flink's default (100 ms) is used. Set `0` for the latency benchmark if you want to minimize buffering delay.
* --windowSize: Window size in seconds (window benchmark only)

## Kafka datagen command options

* -b: Kafka bootstrap server (required)
* -t: Output Kafka topic (required)
* -a: Kafka acks (default: 0). Use `all` (or `1`) when pre-loading a backlog; `0` does not wait for broker acknowledgement.
* -n: Number of sender threads (default: 1)
* -i: Interval between batches in milliseconds (default: 10). Each batch sends `-c` messages.
* -c: Number of messages sent per interval (default: 5). Each message is generated independently; timestamps have millisecond resolution.
* -p: Payload type: `uuid` (36-byte UUID string) or `1kb` (fixed 1024-byte Lorem ipsum string). Default: `uuid`. The `1kb` payload is a constant string, not random data.
* -s: Stop datagen after this many seconds. Values <= 0 use the default of 60 seconds. Ignored if `-m` is set.
* -m: Stop datagen after sending this many messages. Takes precedence over `-s`. The count is checked every 100 ms, so the actual count may overshoot slightly.
* -h: Get help message

Examples:

```shell
java -jar kafka-datagen-1.2.0.jar -b kafka01:6667,kafka02:6667,kafka03:6667 -t input -a all -n 12
```

## Kafka result analyzer command options


* -b: Kafka bootstrap server
* -t: Output Kafka topic
* -g: Kafka consumer group
* --offset: Offset reset: `earliest` or `latest` (default: `latest`)
* --duration: Analysis duration in seconds (default: 60)

Examples:

```shell script
java -jar kafka-result-analyzer-1.2.0.jar -b kafka01:6667,kafka02:6667,kafka03:6667 -t output -g analyzer --offset earliest --duration 60
```

# Appendix

## Non-interactive/CI usage

`run.sh` can run without prompts:

```shell
./run.sh -n datagen
./run.sh -n benchmark
./run.sh -n analyzer
./run.sh -n latency-all
./run.sh -n window-all
./run.sh -n cancel [job-id]
./run.sh -n cleanup
```

Parameters are read from environment variables, for example:

```shell
BOOTSTRAP_SERVER=kafka01:6667,kafka02:6667,kafka03:6667 \
INPUT_TOPIC=input OUTPUT_TOPIC=output PARALLELISM=4 \
BENCHMARK_TYPE=window ./run.sh -n benchmark
```

Run `./run.sh --help` for the full list. `cleanup` requires `CONFIRM_CLEANUP=1`.

## Start benchmark via step-by-step guide

1. Enter `benchmark-dist/target/dist/flink-benchmark/bin`.
2. Update `benchmark-env.sh` by setting `FLINK_HOME` and `JAVA_HOME` (optional). Set `KAFKA_HOME` if `kafka-topics.sh` is not on `PATH`.
3. Execute `run.sh` for the interactive menu, or `run.sh -n <command>` with environment variables for non-interactive/CI use. Run `run.sh --help` for the command list.
