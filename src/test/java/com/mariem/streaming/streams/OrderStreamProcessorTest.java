package com.mariem.streaming.streams;

import com.mariem.streaming.model.OrderEvent;
import com.mariem.streaming.model.RevenueWindow;
import com.mariem.streaming.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrderStreamProcessorTest {

    private TopologyTestDriver testDriver;
    private TestInputTopic<String, OrderEvent> inputTopic;
    private TestOutputTopic<String, RevenueWindow> outputTopic;

    @BeforeEach
    void setUp() {
        Properties props = new Properties();
        props.put(org.apache.kafka.streams.StreamsConfig.APPLICATION_ID_CONFIG, "test-app");
        props.put(org.apache.kafka.streams.StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");

        testDriver = new TopologyTestDriver(OrderStreamProcessor.buildTopology(), props);

        inputTopic = testDriver.createInputTopic(
                OrderStreamProcessor.INPUT_TOPIC,
                Serdes.String().serializer(),
                new JsonSerde<>(OrderEvent.class).serializer());

        outputTopic = testDriver.createOutputTopic(
                OrderStreamProcessor.OUTPUT_TOPIC,
                Serdes.String().deserializer(),
                new JsonSerde<>(RevenueWindow.class).deserializer());
    }

    @AfterEach
    void tearDown() {
        testDriver.close();
    }

    @Test
    void aggregatesRevenuePerCategoryWithinSameWindow() {
        Instant base = Instant.parse("2026-08-06T10:00:00Z");

        inputTopic.pipeInput("o1", new OrderEvent("o1", "electronics", 100.0, 2, base));
        inputTopic.pipeInput("o2", new OrderEvent("o2", "electronics", 50.0, 1, base.plusSeconds(10)));
        inputTopic.pipeInput("o3", new OrderEvent("o3", "books", 20.0, 3, base.plusSeconds(5)));

        List<RevenueWindow> results = outputTopic.readValuesToList();

        assertTrue(results.size() >= 3, "chaque nouvel événement doit émettre une mise à jour de la fenêtre");

        RevenueWindow lastElectronics = results.stream()
                .filter(r -> r.getCategory().equals("electronics"))
                .reduce((first, second) -> second)
                .orElseThrow();

        // (100 * 2) + (50 * 1) = 250
        assertEquals(250.0, lastElectronics.getTotalRevenue(), 0.001);
        assertEquals(2, lastElectronics.getOrderCount());
    }

    @Test
    void separatesCategoriesIntoDistinctAggregates() {
        Instant base = Instant.parse("2026-08-06T10:00:00Z");

        inputTopic.pipeInput("o1", new OrderEvent("o1", "books", 20.0, 1, base));

        RevenueWindow result = outputTopic.readValuesToList().get(0);

        assertEquals("books", result.getCategory());
        assertEquals(20.0, result.getTotalRevenue(), 0.001);
        assertEquals(1, result.getOrderCount());
    }
}
