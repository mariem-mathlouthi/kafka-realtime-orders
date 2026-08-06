package com.mariem.streaming.streams;

import com.mariem.streaming.model.OrderEvent;
import com.mariem.streaming.model.RevenueAggregate;
import com.mariem.streaming.model.RevenueWindow;
import com.mariem.streaming.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;

import java.time.Duration;
import java.util.Properties;

/**
 * Topologie Kafka Streams : agrège le chiffre d'affaires et le nombre de commandes par
 * catégorie de produit, sur des fenêtres tumbling d'une minute.
 *
 * orders (topic d'entrée) -> group by category -> fenêtre 1 min -> agrégation
 *      -> orders-revenue-per-minute (topic de sortie)
 */
public class OrderStreamProcessor {

    public static final String INPUT_TOPIC = "orders";
    public static final String OUTPUT_TOPIC = "orders-revenue-per-minute";
    private static final Duration WINDOW_SIZE = Duration.ofMinutes(1);

    /**
     * Construit la topologie, indépendamment de toute configuration runtime.
     * Séparé de `main` pour permettre les tests avec `TopologyTestDriver`.
     */
    public static Topology buildTopology() {
        StreamsBuilder builder = new StreamsBuilder();

        JsonSerde<OrderEvent> orderSerde = new JsonSerde<>(OrderEvent.class);
        JsonSerde<RevenueAggregate> aggregateSerde = new JsonSerde<>(RevenueAggregate.class);
        JsonSerde<RevenueWindow> windowSerde = new JsonSerde<>(RevenueWindow.class);

        KStream<String, OrderEvent> orders =
                builder.stream(INPUT_TOPIC, Consumed.with(Serdes.String(), orderSerde));

        KTable<Windowed<String>, RevenueAggregate> revenueByCategory = orders
                .groupBy((key, order) -> order.getProductCategory(), Grouped.with(Serdes.String(), orderSerde))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(WINDOW_SIZE))
                .aggregate(
                        RevenueAggregate::new,
                        (category, order, aggregate) -> aggregate.add(order),
                        Materialized.with(Serdes.String(), aggregateSerde));

        revenueByCategory
                .toStream()
                .map((windowedKey, aggregate) -> KeyValue.pair(
                        windowedKey.key(),
                        new RevenueWindow(
                                windowedKey.key(),
                                windowedKey.window().startTime(),
                                windowedKey.window().endTime(),
                                aggregate.getTotalRevenue(),
                                aggregate.getOrderCount())))
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), windowSerde));

        return builder.build();
    }

    public static void main(String[] args) {
        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "kafka-realtime-orders");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        KafkaStreams streams = new KafkaStreams(buildTopology(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        System.out.println("Démarrage de la topologie Kafka Streams vers " + bootstrapServers + "...");
        streams.start();
    }
}
