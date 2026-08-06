package com.mariem.streaming.model;

import com.fasterxml.jackson.annotation.JsonIgnore;

import java.time.Instant;
import java.util.Objects;

/**
 * Représente une commande e-commerce simulée, sérialisée en JSON sur le topic Kafka "orders".
 */
public class OrderEvent {

    private String orderId;
    private String productCategory;
    private double price;
    private int quantity;
    private Instant timestamp;

    /** Constructeur vide requis par Jackson pour la désérialisation. */
    public OrderEvent() {
    }

    public OrderEvent(String orderId, String productCategory, double price, int quantity, Instant timestamp) {
        this.orderId = orderId;
        this.productCategory = productCategory;
        this.price = price;
        this.quantity = quantity;
        this.timestamp = timestamp;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getProductCategory() {
        return productCategory;
    }

    public void setProductCategory(String productCategory) {
        this.productCategory = productCategory;
    }

    public double getPrice() {
        return price;
    }

    public void setPrice(double price) {
        this.price = price;
    }

    public int getQuantity() {
        return quantity;
    }

    public void setQuantity(int quantity) {
        this.quantity = quantity;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    /** Montant total de la commande (price * quantity), utilisé pour l'agrégation du CA. */
    @JsonIgnore
    public double getRevenue() {
        return price * quantity;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof OrderEvent)) return false;
        OrderEvent that = (OrderEvent) o;
        return Double.compare(price, that.price) == 0
                && quantity == that.quantity
                && Objects.equals(orderId, that.orderId)
                && Objects.equals(productCategory, that.productCategory)
                && Objects.equals(timestamp, that.timestamp);
    }

    @Override
    public int hashCode() {
        return Objects.hash(orderId, productCategory, price, quantity, timestamp);
    }

    @Override
    public String toString() {
        return "OrderEvent{orderId='%s', productCategory='%s', price=%.2f, quantity=%d, timestamp=%s}"
                .formatted(orderId, productCategory, price, quantity, timestamp);
    }
}
