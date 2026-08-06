# 🛒 kafka-realtime-orders

Simulateur d'événements e-commerce (commandes) et pipeline de traitement en temps réel avec Kafka Streams
pour calculer des agrégations en continu (chiffre d'affaires par minute, top produits).

## Objectif
Démontrer la maîtrise du traitement de flux (stream processing) en Java.

## Architecture
```
Producteur Java (simule des commandes JSON) → topic Kafka "orders"
        → Kafka Streams (fenêtrage temporel, agrégations)
        → topic Kafka "orders-revenue-per-minute" → consommateur/visualisation
```

## Fonctionnalités clés
- Producteur simulant un flux réaliste de commandes (prix, produit, quantité, timestamp)
- Topologie Kafka Streams avec fenêtrage (tumbling windows) pour CA/minute
- Calcul du top produits sur fenêtre glissante
- Sérialisation JSON custom (Serde Jackson)
- Tests avec `TopologyTestDriver`

## Stack technique
Java · Apache Kafka · Kafka Streams · Maven · Jackson · Docker Compose (Kafka + Zookeeper)

## Compétences démontrées
Stream processing, architecture événementielle, Java, tests de topologies de streaming.

## Statut
🚧 À développer — spécification initiale.
