package com.paultech;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class MetricsCollector implements Runnable {
    private static final Logger LOGGER = LoggerFactory.getLogger(MetricsCollector.class);

    public static final long METRICS_COLLECTOR_INTERVAL_MS = 100L;
    public static final long METRICS_LOG_INTERVAL_MS = 10_000L;

    private final List<KafkaMessageSender> kafkaMessageSenderList;

    private static volatile long messagesCountAcc = 0L;
    private static volatile long messagesInBytesAcc = 0L;

    private long lastLogTimestamp = 0L;

    public MetricsCollector(List<KafkaMessageSender> kafkaMessageSenderList) {
        this.kafkaMessageSenderList = kafkaMessageSenderList;
    }

    public static long getMessagesCountAcc() {
        return messagesCountAcc;
    }

    public static long getMessagesInBytesAcc() {
        return messagesInBytesAcc;
    }

    @Override
    public void run() {
        long messagesInBytesAcc = 0;
        long messagesCountAcc = 0;
        for (KafkaMessageSender kafkaMessageSender : kafkaMessageSenderList) {
            long messagesSentTotal = kafkaMessageSender.getMessagesSentTotal().get();
            long messagesSendInBytes = kafkaMessageSender.getMessagesSentInBytes().get();
            messagesCountAcc += messagesSentTotal;
            messagesInBytesAcc += messagesSendInBytes;
        }

        MetricsCollector.messagesCountAcc = messagesCountAcc;
        MetricsCollector.messagesInBytesAcc = messagesInBytesAcc;

        long now = System.currentTimeMillis();
        if (now - lastLogTimestamp >= METRICS_LOG_INTERVAL_MS) {
            LOGGER.info("Messages sent in count: {} messages", messagesCountAcc);
            LOGGER.info("Messages sent in bytes: {} bytes", messagesInBytesAcc);
            lastLogTimestamp = now;
        }
    }
}
