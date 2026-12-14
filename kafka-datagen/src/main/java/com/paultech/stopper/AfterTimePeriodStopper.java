package com.paultech.stopper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

public class AfterTimePeriodStopper implements Stopper {
    public static final Logger LOGGER = LoggerFactory.getLogger(AfterTimePeriodStopper.class);

    public static final long DEFAULT_RUNNING_DURATION_SEC = 60L;

    private final long runningDurationSec;
    private final ExecutorService messageSenderExecutorService;
    private final ExecutorService metricsExecutorService;

    public AfterTimePeriodStopper(long runningDurationSec, ExecutorService messageSenderExecutorService, ExecutorService metricsExecutorService) {
        this.runningDurationSec = runningDurationSec;
        this.messageSenderExecutorService = messageSenderExecutorService;
        this.metricsExecutorService = metricsExecutorService;
    }

    @Override
    public void stop() {
        long durationSec = runningDurationSec <= 0 ? DEFAULT_RUNNING_DURATION_SEC : runningDurationSec;
        long sleepingTimeInMs = durationSec * 1000;
        try {
            LOGGER.info("Data Generator will be running for {} secs", durationSec);
            Thread.sleep(sleepingTimeInMs);
            LOGGER.info("Data Generator has been running for {} secs. Now stop datagen.", durationSec);
            messageSenderExecutorService.shutdown();
            metricsExecutorService.shutdown();
            if (!messageSenderExecutorService.awaitTermination(AWAIT_TIME_OUT, TimeUnit.MILLISECONDS)) {
                messageSenderExecutorService.shutdownNow();
                metricsExecutorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            LOGGER.error("Interrupted while running datagen for {} secs. Stopping datagen.", durationSec, e);
            messageSenderExecutorService.shutdownNow();
            metricsExecutorService.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
