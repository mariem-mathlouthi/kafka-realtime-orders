# 🛒 kafka-realtime-orders

Simulateur d'événements e-commerce (commandes) et pipeline de traitement en temps réel avec Kafka Streams
pour calculer des agrégations en continu : chiffre d'affaires et nombre de commandes par catégorie,
sur des fenêtres tumbling d'une minute.

## Objectif
Démontrer la maîtrise du traitement de flux (stream processing) en Java.

## Architecture
```
Producteur Java (simule des commandes JSON, ~2/s) → topic Kafka "orders"
        → Kafka Streams : groupBy(catégorie) → fenêtre tumbling 1 min → agrégation (CA, nb commandes)
        → topic Kafka "orders-revenue-per-minute"
```

## Fonctionnalités clés
- Producteur simulant un flux réaliste de commandes (catégorie, prix, quantité, timestamp)
- Topologie Kafka Streams avec fenêtrage temporel (`TimeWindows`, tumbling 1 min)
- Sérialisation JSON custom réutilisable (`JsonSerde<T>` générique, via Jackson)
- Tests de la topologie avec `TopologyTestDriver` (sans cluster Kafka réel)
- Docker Compose : Kafka + Zookeeper + Kafka UI (visualisation des topics)
- CI GitHub Actions (Maven test)

## Structure du projet
```
kafka-realtime-orders/
├── src/main/java/com/mariem/streaming/
│   ├── model/          # OrderEvent, RevenueAggregate, RevenueWindow
│   ├── serde/           # JsonSerde<T> générique (Jackson)
│   ├── producer/         # OrderEventProducer (simulateur)
│   └── streams/          # OrderStreamProcessor (topologie Kafka Streams)
├── src/test/java/...      # tests TopologyTestDriver
├── docker-compose.yml      # Kafka + Zookeeper + Kafka UI
└── .github/workflows/ci.yml
```

## Lancer en local

### Tests (aucun cluster Kafka requis, TopologyTestDriver simule tout)
```bash
mvn test
```

### Pipeline complet avec Docker
```bash
docker compose up -d
# Kafka UI : http://localhost:8080

mvn package
java -cp target/kafka-realtime-orders-1.0.0.jar com.mariem.streaming.streams.OrderStreamProcessor
# dans un autre terminal :
java -cp target/kafka-realtime-orders-1.0.0.jar com.mariem.streaming.producer.OrderEventProducer
```

## Stack technique
Java 17 · Apache Kafka · Kafka Streams · Maven · Jackson · Docker Compose · JUnit 5

## Compétences démontrées
Stream processing, architecture événementielle, fenêtrage temporel, Java, tests de topologies de streaming.

## Statut
✅ Fonctionnel — topologie testée avec `TopologyTestDriver` (tests verts), à connecter à un vrai
cluster Kafka via Docker pour une exécution end-to-end.
