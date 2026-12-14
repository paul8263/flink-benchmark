package com.paultech;

import org.apache.commons.cli.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class ResultCommandOpt {
    private static final Logger LOGGER = LoggerFactory.getLogger(ResultCommandOpt.class);

    // Command line options
    private static final String BOOTSTRAP_SERVERS = "bootstrap-servers";
    private static final String TOPIC = "topic";
    private static final String GROUP_ID = "group-id";
    private static final String OFFSET = "offset";
    private static final String DURATION = "duration";
    public static final String HELP = "help";
    // Kafka properties
    private String bootstrapServers;
    private String topic;
    private String groupId;
    private String offset = "earliest";
    private long durationSeconds = 60L;
    private String keyDeserializer = "org.apache.kafka.common.serialization.StringDeserializer";
    private String valueDeserializer = "org.apache.kafka.common.serialization.StringDeserializer";

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public void setBootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public String getGroupId() {
        return groupId;
    }

    public void setGroupId(String groupId) {
        this.groupId = groupId;
    }

    public String getOffset() {
        return offset;
    }

    public void setOffset(String offset) {
        this.offset = offset;
    }

    public long getDurationSeconds() {
        return durationSeconds;
    }

    public void setDurationSeconds(long durationSeconds) {
        this.durationSeconds = durationSeconds;
    }

    public String getKeyDeserializer() {
        return keyDeserializer;
    }

    public void setKeyDeserializer(String keyDeserializer) {
        this.keyDeserializer = keyDeserializer;
    }

    public String getValueDeserializer() {
        return valueDeserializer;
    }

    public void setValueDeserializer(String valueDeserializer) {
        this.valueDeserializer = valueDeserializer;
    }

    private static Options buildOptions() {
        Options options = new Options();

        options.addOption("b", BOOTSTRAP_SERVERS, true, "Bootstrap servers");
        options.addOption("t", TOPIC, true, "Topic");
        options.addOption("g", GROUP_ID, true, "Group ID");
        options.addOption(null, OFFSET, true, "Offset reset: earliest or latest (default: earliest)");
        options.addOption(null, DURATION, true, "Analysis duration in seconds (default: 60)");
        options.addOption("h", HELP, false, "Get help message");
        return options;
    }

    public static ResultCommandOpt parseCommandLine(String[] args) {
        CommandLineParser commandLineParser = new DefaultParser();
        ResultCommandOpt resultCommandOpt = new ResultCommandOpt();
        try {
            Options buildOptions = buildOptions();
            CommandLine commandLine = commandLineParser.parse(buildOptions, args);
            if (commandLine.hasOption("h")) {
                HelpFormatter helpFormatter = new HelpFormatter();
                helpFormatter.printHelp("-b -t -g [--offset earliest|latest] [--duration seconds]", buildOptions);
                System.exit(0);
            }
            resultCommandOpt.bootstrapServers = commandLine.getOptionValue("bootstrap-servers");
            resultCommandOpt.topic = commandLine.getOptionValue("topic");
            resultCommandOpt.groupId = commandLine.getOptionValue("group-id", "result-analyzer-group");
            resultCommandOpt.offset = commandLine.getOptionValue(OFFSET, "earliest").toLowerCase();
            resultCommandOpt.durationSeconds = Long.parseLong(commandLine.getOptionValue(DURATION, "60"));
        } catch (ParseException | NumberFormatException e) {
            LOGGER.error(e.getMessage());
            System.exit(-1);
        }
        checkParameters(resultCommandOpt);
        return resultCommandOpt;
    }

    private static void checkParameters(ResultCommandOpt resultCommandOpt) {
        if (null == resultCommandOpt.getBootstrapServers()) {
            LOGGER.error("Option bootstrap servers is required. Exit");
            System.exit(-1);
        }

        if (null == resultCommandOpt.getTopic()) {
            LOGGER.error("Option topic is required. Exit");
            System.exit(-1);
        }

        if (!"earliest".equals(resultCommandOpt.getOffset())
                && !"latest".equals(resultCommandOpt.getOffset())) {
            LOGGER.error("Option offset must be earliest or latest. Exit");
            System.exit(-1);
        }

        if (resultCommandOpt.getDurationSeconds() <= 0) {
            LOGGER.error("Option duration must be greater than 0. Exit");
            System.exit(-1);
        }
    }

    public Properties buildKafkaProperties() {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", bootstrapServers);
        props.setProperty("group.id", groupId);
        props.setProperty("key.deserializer", keyDeserializer);
        props.setProperty("value.deserializer", valueDeserializer);
        props.setProperty("session.timeout.ms", "30000");
        props.setProperty("auto.offset.reset", offset);
        props.setProperty("enable.auto.commit", "false");
        return props;
    }

    @Override
    public String toString() {
        return "ResultCommandOpt{" +
            "bootstrapServers='" + bootstrapServers + '\'' +
            ", topic='" + topic + '\'' +
            ", groupId='" + groupId + '\'' +
            ", offset='" + offset + '\'' +
            ", durationSeconds=" + durationSeconds +
            ", keyDeserializer='" + keyDeserializer + '\'' +
            ", valueDeserializer='" + valueDeserializer + '\'' +
            '}';
    }
}
