package com.mariem.streaming.model;

/**
 * Accumulateur utilisé pendant l'agrégation Kafka Streams : chiffre d'affaires
 * cumulé et nombre de commandes sur une fenêtre temporelle donnée.
 */
public class RevenueAggregate {

    private double totalRevenue;
    private long orderCount;

    public RevenueAggregate() {
        this.totalRevenue = 0.0;
        this.orderCount = 0L;
    }

    /** Ajoute une commande à l'accumulateur et retourne `this` (API fluide pour Kafka Streams). */
    public RevenueAggregate add(OrderEvent order) {
        this.totalRevenue += order.getRevenue();
        this.orderCount += 1;
        return this;
    }

    public double getTotalRevenue() {
        return Math.round(totalRevenue * 100.0) / 100.0;
    }

    public void setTotalRevenue(double totalRevenue) {
        this.totalRevenue = totalRevenue;
    }

    public long getOrderCount() {
        return orderCount;
    }

    public void setOrderCount(long orderCount) {
        this.orderCount = orderCount;
    }
}
