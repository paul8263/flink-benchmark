package com.paultech;

import com.codahale.metrics.Histogram;
import com.codahale.metrics.Snapshot;
import com.codahale.metrics.UniformReservoir;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Latency and Throughput Analyzer
 */
public class KafkaResultAnalyzer {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaResultAnalyzer.class);
    private static final Histogram histogram = new Histogram(new UniformReservoir(1000000));

    public static void main(String[] args) {
        ResultCommandOpt resultCommandOpt = ResultCommandOpt.parseCommandLine(args);
        LOGGER.info(resultCommandOpt.toString());

        int numberOfAnalyzers = getNumberOfAnalyzers(resultCommandOpt);
        if (numberOfAnalyzers == 0) {
            LOGGER.error("Cannot get number of partitions for topic: {}. Exit.", resultCommandOpt.getTopic());
            System.exit(-1);
        }

        ExecutorService executorService = Executors.newFixedThreadPool(numberOfAnalyzers);
        List<AnalyzerTask> analyzerGroup = createAnalyzerGroup(resultCommandOpt, numberOfAnalyzers);

        for (AnalyzerTask analyzerTask : analyzerGroup) {
            executorService.submit(analyzerTask);
        }

        executorService.shutdown();

        logInfo(resultCommandOpt, numberOfAnalyzers);
        long durationSeconds = resultCommandOpt.getDurationSeconds();
        try {
            if (!executorService.awaitTermination(durationSeconds, TimeUnit.SECONDS)) {
                LOGGER.info("Result analysis completed after {} seconds. Generating report.", durationSeconds);
                executorService.shutdownNow();
                closeAnalyzerGroup(analyzerGroup);
            }
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        Long throughput = AnalyzerResult.calculateThroughput(analyzerGroup.stream().map(AnalyzerTask::getAnalyzerResult).collect(Collectors.toList()));
        Snapshot snapshot = histogram.getSnapshot();
        printReport(snapshot, throughput);
    }

    private static List<AnalyzerTask> createAnalyzerGroup(ResultCommandOpt resultCommandOpt, int numberOfAnalyzers) {
        List<AnalyzerTask> analyzerTaskList = new ArrayList<>(numberOfAnalyzers);
        for (int i = 0; i < numberOfAnalyzers; i++) {
            analyzerTaskList.add(new AnalyzerTask(resultCommandOpt, histogram));
        }
        return analyzerTaskList;
    }

    private static void closeAnalyzerGroup(List<AnalyzerTask> analyzerTaskList) {
        for (AnalyzerTask analyzerTask : analyzerTaskList) {
            analyzerTask.close();
        }
    }

    private static int getNumberOfAnalyzers(ResultCommandOpt resultCommandOpt) {
        try (KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(resultCommandOpt.buildKafkaProperties())) {
            List<PartitionInfo> partitions = kafkaConsumer.partitionsFor(resultCommandOpt.getTopic());
            if (partitions == null || partitions.isEmpty()) {
                LOGGER.error("Cannot get partitions for topic: {}. Check that the topic exists.", resultCommandOpt.getTopic());
                return 0;
            }
            return partitions.size();
        } catch (Exception e) {
            LOGGER.error("Cannot get number of partitions for topic: {}", resultCommandOpt.getTopic(), e);
            return 0;
        }
    }

    private static void logInfo(ResultCommandOpt resultCommandOpt, int numOfPartitions) {
        LOGGER.info("------ Kafka Result Analyzer ------");
        LOGGER.info(" Bootstrap Servers: {}", resultCommandOpt.getBootstrapServers());
        LOGGER.info(" Kafka Topic: {}", resultCommandOpt.getTopic());
        LOGGER.info(" Number of Partitions: {}", numOfPartitions);
        LOGGER.info(" Kafka Group ID: {}", resultCommandOpt.getGroupId());
        LOGGER.info(" Offset Reset: {}", resultCommandOpt.getOffset());
        LOGGER.info(" Duration: {}s", resultCommandOpt.getDurationSeconds());
    }

    private static void printReport(Snapshot snapshot, Long throughput) {
        LOGGER.info("---------------------------------------------------------");
        LOGGER.info("Report");
        LOGGER.info("75 Percentile: {}ms", snapshot.get75thPercentile());
        LOGGER.info("95 Percentile: {}ms", snapshot.get95thPercentile());
        LOGGER.info("99 Percentile: {}ms", snapshot.get99thPercentile());
        LOGGER.info("999 Percentile: {}ms", snapshot.get999thPercentile());
        LOGGER.info("Median: {}ms", snapshot.getMedian());
        LOGGER.info("MAX: {}ms", snapshot.getMax());
        LOGGER.info("MIN: {}ms", snapshot.getMin());
        LOGGER.info("Throughput: {} records/s", throughput);
        LOGGER.info("---------------------------------------------------------");
    }
}
