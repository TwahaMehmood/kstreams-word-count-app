package com.kstreams;


import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;

import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import static org.apache.kafka.common.serialization.Serdes.String;

public class WordCountApp {

    static Topology buildTopology() {
        StreamsBuilder streamsBuilder = new StreamsBuilder();
        streamsBuilder.<String, String>stream("sentences")
                .flatMapValues((key, value) -> Arrays.asList(value.toLowerCase().split(" ")))
                .groupBy((key, value) -> value)
                .count(Materialized.with(Serdes.String(), Serdes.Long()))
                .toStream()
                .to("word-count", Produced.with(Serdes.String(), Serdes.Long()));
        return streamsBuilder.build();
    }

    public static void main(String args[]) {
        System.out.println("Running ...");
        Properties props = getConfig();

        // Create the Kafka Streams Application
        CountDownLatch latch = new CountDownLatch(1);
        try (KafkaStreams kafkaStreams = new KafkaStreams(buildTopology(), props)) {
            Runtime.getRuntime().addShutdownHook(new Thread(latch::countDown));
            kafkaStreams.start();
            latch.await(); // Blocks main thread until shutdown signal arrives
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        System.out.println("Exiting ...");
    }

    private static Properties getConfig() {
        Properties properties = new Properties();
        String bootstrapServers = System.getenv().getOrDefault("BOOTSTRAP_SERVERS", "localhost:29092");
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "word-count-app");
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, String().getClass());
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, String().getClass());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, "0");
        return properties;
    }
}