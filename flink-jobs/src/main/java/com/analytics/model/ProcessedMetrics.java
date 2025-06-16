package com.analytics.model;

import java.util.HashMap;
import java.util.Map;

/**
 * Model class representing processed and aggregated metrics
 */
public class ProcessedMetrics {
    
    private String metricType;
    private Long windowStart;
    private Long windowEnd;
    private Long count;
    private Map<String, Double> aggregatedValues;
    private Long processedTimestamp;
    
    // Constructors
    public ProcessedMetrics() {
        this.aggregatedValues = new HashMap<>();
        this.processedTimestamp = System.currentTimeMillis();
    }
    
    public ProcessedMetrics(String metricType) {
        this();
        this.metricType = metricType;
    }
    
    // Getters and Setters
    public String getMetricType() {
        return metricType;
    }
    
    public void setMetricType(String metricType) {
        this.metricType = metricType;
    }
    
    public Long getWindowStart() {
        return windowStart;
    }
    
    public void setWindowStart(Long windowStart) {
        this.windowStart = windowStart;
    }
    
    public Long getWindowEnd() {
        return windowEnd;
    }
    
    public void setWindowEnd(Long windowEnd) {
        this.windowEnd = windowEnd;
    }
    
    public Long getCount() {
        return count;
    }
    
    public void setCount(Long count) {
        this.count = count;
    }
    
    public Map<String, Double> getAggregatedValues() {
        return aggregatedValues;
    }
    
    public void setAggregatedValues(Map<String, Double> aggregatedValues) {
        this.aggregatedValues = aggregatedValues;
    }
    
    public Long getProcessedTimestamp() {
        return processedTimestamp;
    }
    
    public void setProcessedTimestamp(Long processedTimestamp) {
        this.processedTimestamp = processedTimestamp;
    }
    
    // Helper methods
    public void addAggregatedValue(String key, Double value) {
        if (this.aggregatedValues == null) {
            this.aggregatedValues = new HashMap<>();
        }
        this.aggregatedValues.put(key, value);
    }
    
    public Double getAggregatedValue(String key) {
        return aggregatedValues != null ? aggregatedValues.get(key) : null;
    }
    
    public void incrementCount() {
        this.count = (this.count == null ? 0 : this.count) + 1;
    }
    
    public void addToCount(long addition) {
        this.count = (this.count == null ? 0 : this.count) + addition;
    }
    
    @Override
    public String toString() {
        return "ProcessedMetrics{" +
                "metricType='" + metricType + '\'' +
                ", windowStart=" + windowStart +
                ", windowEnd=" + windowEnd +
                ", count=" + count +
                ", aggregatedValues=" + aggregatedValues +
                ", processedTimestamp=" + processedTimestamp +
                '}';
    }
} 