package com.mariem.streaming.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.mariem.streaming.model.OrderEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Simule un flux de commandes e-commerce et les publie en continu sur le topic Kafka "orders".
 *
 * Usage : mvn exec:java -Dexec.mainClass=com.mariem.streaming.producer.OrderEventProducer
 * (ou via le jar shadé : java -jar target/kafka-realtime-orders-1.0.0.jar)
 */
public class OrderEventProducer {

    public static final String TOPIC = "orders";

    private static final List<String> CATEGORIES =
            List.of("electronics", "books", "clothing", "home", "sports");

    public static void main(String[] args) throws InterruptedException {
        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        long intervalMs = Long.parseLong(System.getenv().getOrDefault("PRODUCE_INTERVAL_MS", "500"));

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        try (KafkaProducer<String, OrderEvent> producer =
                     new KafkaProducer<>(props, new StringSerializer(), new OrderEventJsonSerializer())) {
            System.out.println("Démarrage du producteur de commandes vers " + bootstrapServers + "...");
            while (true) {
                OrderEvent order = randomOrder();
                producer.send(new ProducerRecord<>(TOPIC, order.getOrderId(), order));
                System.out.println("Envoyé : " + order);
                Thread.sleep(intervalMs);
            }
        }
    }

    private static OrderEvent randomOrder() {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        String category = CATEGORIES.get(rnd.nextInt(CATEGORIES.size()));
        double price = Math.round(rnd.nextDouble(5.0, 500.0) * 100.0) / 100.0;
        int quantity = rnd.nextInt(1, 5);
        return new OrderEvent(UUID.randomUUID().toString(), category, price, quantity, Instant.now());
    }

    /** Sérialiseur JSON minimal (Jackson) pour publier des OrderEvent sur Kafka. */
    static class OrderEventJsonSerializer implements Serializer<OrderEvent> {
        private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());

        @Override
        public byte[] serialize(String topic, OrderEvent data) {
            if (data == null) {
                return null;
            }
            try {
                return mapper.writeValueAsBytes(data);
            } catch (Exception e) {
                throw new RuntimeException("Erreur de sérialisation JSON pour le topic " + topic, e);
            }
        }
    }
}
