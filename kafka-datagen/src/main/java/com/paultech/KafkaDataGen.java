package com.paultech;

import com.paultech.stopper.Stopper;
import com.paultech.stopper.StopperBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Generate Kafka test data
 */
public class KafkaDataGen {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaDataGen.class);

    public static void main(String[] args) {
        CommandLineOpt commandLineOpt = CommandLineOpt.parseCommandLine(args);
        LOGGER.info(commandLineOpt.toString());

        List<KafkaMessageSender> kafkaMessageSenders = generateKafkaMessageSenders(commandLineOpt);
        ScheduledExecutorService scheduledExecutorService = Executors.newScheduledThreadPool(commandLineOpt.getNumberOfThreads());
        ScheduledExecutorService metricsExecutorService = Executors.newScheduledThreadPool(1);

        try {
            for (KafkaMessageSender kafkaMessageSender : kafkaMessageSenders) {
                scheduledExecutorService.scheduleWithFixedDelay(kafkaMessageSender, 0, commandLineOpt.getMessageSendInterval(), TimeUnit.MILLISECONDS);
            }
            logInfo(commandLineOpt);

            metricsExecutorService.scheduleWithFixedDelay(new MetricsCollector(kafkaMessageSenders), 0, MetricsCollector.METRICS_COLLECTOR_INTERVAL_MS, TimeUnit.MILLISECONDS);

            StopperBuilder.build(commandLineOpt, scheduledExecutorService, metricsExecutorService).stop();
        } finally {
            scheduledExecutorService.shutdownNow();
            metricsExecutorService.shutdownNow();
            try {
                scheduledExecutorService.awaitTermination(Stopper.AWAIT_TIME_OUT, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            closeKafkaMessageSenders(kafkaMessageSenders);
        }

        LOGGER.info("Data Generator exited");
    }

    private static List<KafkaMessageSender> generateKafkaMessageSenders(CommandLineOpt commandLineOpt) {
        int numberOfThreads = commandLineOpt.getNumberOfThreads();
        List<KafkaMessageSender> kafkaMessageSenderList = new ArrayList<>(numberOfThreads);
        try {
            for (int i = 0; i < numberOfThreads; i++) {
                kafkaMessageSenderList.add(new KafkaMessageSender(commandLineOpt));
            }
            return kafkaMessageSenderList;
        } catch (RuntimeException e) {
            closeKafkaMessageSenders(kafkaMessageSenderList);
            throw e;
        }
    }

    private static void closeKafkaMessageSenders(List<KafkaMessageSender> kafkaMessageSenderList) {
        for (KafkaMessageSender kafkaMessageSender : kafkaMessageSenderList) {
            try {
                kafkaMessageSender.close();
            } catch (Exception e) {
                LOGGER.error("Failed to close Kafka producer", e);
            }
        }
    }

    private static void logInfo(CommandLineOpt commandLineOpt) {
        long messageSendInterval = commandLineOpt.getMessageSendInterval();
        int messageCountPerBatch = commandLineOpt.getMessageCountPerBatch();
        LOGGER.info("------ Flink Benchmark Data Generator ------");
        LOGGER.info(" Bootstrap Servers: {}", commandLineOpt.getBootstrapServers());
        LOGGER.info(" Kafka Topic: {}", commandLineOpt.getTopic());
        LOGGER.info(" Number of Partitions: {}", commandLineOpt.getNumberOfThreads());
        LOGGER.info(" Interval: {}ms", messageSendInterval);
        LOGGER.info(" Message count per batch: {}", messageCountPerBatch);
        LOGGER.info(" Payload: {}", commandLineOpt.getPayloadType());
        LOGGER.info(" Estimated speed: {} records/s", commandLineOpt.getNumberOfThreads() * messageCountPerBatch * 1000L / messageSendInterval);
    }
}
