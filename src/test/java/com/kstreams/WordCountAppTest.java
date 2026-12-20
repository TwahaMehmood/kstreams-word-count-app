package com.kstreams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.junit.jupiter.api.*;

import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class WordCountAppTest {
    private TopologyTestDriver testDriver;
    private TestInputTopic<String, String> inputTopic;
    private TestOutputTopic<String, Long> outputTopic;

    @BeforeEach
    void setUp() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "word-count-app-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        testDriver = new TopologyTestDriver(WordCountApp.buildTopology(), props);
        inputTopic = testDriver.createInputTopic(
                "sentences", Serdes.String().serializer(), Serdes.String().serializer());
        outputTopic = testDriver.createOutputTopic(
                "word-count", Serdes.String().deserializer(), Serdes.Long().deserializer());
    }

    @AfterEach
    void tearDown() {
        testDriver.close();
    }

    @Test
    void countsWordsAcrossSentencesCaseInsensitively() {
        inputTopic.pipeInput("key1", "Hello world");
        inputTopic.pipeInput("key2", "hello Kafka");

        // readKeyValuesToMap() returns the latest count per word
        Map<String, Long> counts = outputTopic.readKeyValuesToMap();

        assertEquals(2L, counts.get("hello"));
        assertEquals(1L, counts.get("world"));
        assertEquals(1L, counts.get("kafka"));
    }
}