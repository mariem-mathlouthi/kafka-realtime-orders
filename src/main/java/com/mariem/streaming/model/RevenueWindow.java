package com.mariem.streaming.model;

import java.time.Instant;

/**
 * Résultat publié sur le topic de sortie "orders-revenue-per-minute" : le chiffre
 * d'affaires et le nombre de commandes pour une catégorie sur une fenêtre d'une minute.
 */
public class RevenueWindow {

    private String category;
    private Instant windowStart;
    private Instant windowEnd;
    private double totalRevenue;
    private long orderCount;

    public RevenueWindow() {
    }

    public RevenueWindow(String category, Instant windowStart, Instant windowEnd,
                          double totalRevenue, long orderCount) {
        this.category = category;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.totalRevenue = totalRevenue;
        this.orderCount = orderCount;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public Instant getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(Instant windowStart) {
        this.windowStart = windowStart;
    }

    public Instant getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(Instant windowEnd) {
        this.windowEnd = windowEnd;
    }

    public double getTotalRevenue() {
        return totalRevenue;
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

    @Override
    public String toString() {
        return "RevenueWindow{category='%s', window=[%s, %s], totalRevenue=%.2f, orderCount=%d}"
                .formatted(category, windowStart, windowEnd, totalRevenue, orderCount);
    }
}
