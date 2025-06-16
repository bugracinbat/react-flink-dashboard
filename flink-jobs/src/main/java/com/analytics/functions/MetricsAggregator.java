package com.analytics.functions;

import com.analytics.model.EventData;
import com.analytics.model.ProcessedMetrics;
import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * Aggregate function to process events and calculate metrics
 */
public class MetricsAggregator implements AggregateFunction<EventData, MetricsAggregator.MetricsAccumulator, ProcessedMetrics> {
    
    private final String metricType;
    
    public MetricsAggregator(String metricType) {
        this.metricType = metricType;
    }
    
    /**
     * Accumulator class to store intermediate aggregation results
     */
    public static class MetricsAccumulator {
        public long count = 0;
        public double sum = 0.0;
        public double min = Double.MAX_VALUE;
        public double max = Double.MIN_VALUE;
        public long firstTimestamp = Long.MAX_VALUE;
        public long lastTimestamp = Long.MIN_VALUE;
        
        // Specific fields for different event types
        public double totalRevenue = 0.0;
        public int uniqueUsers = 0;
        public int totalTransactions = 0;
        public double totalPageViews = 0.0;
        public double totalCpuUsage = 0.0;
        public double totalMemoryUsage = 0.0;
        
        // For tracking unique users (simplified)
        public java.util.Set<String> userIds = new java.util.HashSet<>();
    }
    
    @Override
    public MetricsAccumulator createAccumulator() {
        return new MetricsAccumulator();
    }
    
    @Override
    public MetricsAccumulator add(EventData event, MetricsAccumulator accumulator) {
        if (event == null) return accumulator;
        
        accumulator.count++;
        
        // Update timestamps
        Long eventTimestamp = event.getTimestamp();
        if (eventTimestamp != null) {
            accumulator.firstTimestamp = Math.min(accumulator.firstTimestamp, eventTimestamp);
            accumulator.lastTimestamp = Math.max(accumulator.lastTimestamp, eventTimestamp);
        }
        
        // Track unique users
        if (event.getUserId() != null) {
            accumulator.userIds.add(event.getUserId());
        }
        
        // Process based on event type
        switch (event.getEventType()) {
            case "sales":
                processSalesEvent(event, accumulator);
                break;
            case "user_activity":
                processUserActivityEvent(event, accumulator);
                break;
            case "page_view":
                processPageViewEvent(event, accumulator);
                break;
            case "system":
                processSystemEvent(event, accumulator);
                break;
        }
        
        return accumulator;
    }
    
    private void processSalesEvent(EventData event, MetricsAccumulator accumulator) {
        Double revenue = event.getPropertyAsDouble("revenue");
        if (revenue != null) {
            accumulator.totalRevenue += revenue;
            accumulator.sum += revenue;
            accumulator.min = Math.min(accumulator.min, revenue);
            accumulator.max = Math.max(accumulator.max, revenue);
        }
        
        Integer transactions = event.getPropertyAsInteger("transactions");
        if (transactions != null) {
            accumulator.totalTransactions += transactions;
        }
    }
    
    private void processUserActivityEvent(EventData event, MetricsAccumulator accumulator) {
        Integer activeUsers = event.getPropertyAsInteger("active_users");
        if (activeUsers != null) {
            accumulator.sum += activeUsers;
            accumulator.min = Math.min(accumulator.min, activeUsers);
            accumulator.max = Math.max(accumulator.max, activeUsers);
        }
        
        Integer newUsers = event.getPropertyAsInteger("new_users");
        if (newUsers != null) {
            accumulator.uniqueUsers += newUsers;
        }
    }
    
    private void processPageViewEvent(EventData event, MetricsAccumulator accumulator) {
        Double pageViews = event.getPropertyAsDouble("page_views");
        if (pageViews != null) {
            accumulator.totalPageViews += pageViews;
            accumulator.sum += pageViews;
            accumulator.min = Math.min(accumulator.min, pageViews);
            accumulator.max = Math.max(accumulator.max, pageViews);
        }
    }
    
    private void processSystemEvent(EventData event, MetricsAccumulator accumulator) {
        Double cpuUsage = event.getPropertyAsDouble("cpu_usage");
        if (cpuUsage != null) {
            accumulator.totalCpuUsage += cpuUsage;
            accumulator.sum += cpuUsage;
            accumulator.min = Math.min(accumulator.min, cpuUsage);
            accumulator.max = Math.max(accumulator.max, cpuUsage);
        }
        
        Double memoryUsage = event.getPropertyAsDouble("memory_usage");
        if (memoryUsage != null) {
            accumulator.totalMemoryUsage += memoryUsage;
        }
    }
    
    @Override
    public ProcessedMetrics getResult(MetricsAccumulator accumulator) {
        ProcessedMetrics result = new ProcessedMetrics(metricType);
        
        result.setCount(accumulator.count);
        
        // Set window timestamps if available
        if (accumulator.firstTimestamp != Long.MAX_VALUE) {
            result.setWindowStart(accumulator.firstTimestamp);
        }
        if (accumulator.lastTimestamp != Long.MIN_VALUE) {
            result.setWindowEnd(accumulator.lastTimestamp);
        }
        
        // Calculate and add aggregated values based on metric type
        if (accumulator.count > 0) {
            double average = accumulator.sum / accumulator.count;
            result.addAggregatedValue("average", average);
            result.addAggregatedValue("sum", accumulator.sum);
            
            if (accumulator.min != Double.MAX_VALUE) {
                result.addAggregatedValue("min", accumulator.min);
            }
            if (accumulator.max != Double.MIN_VALUE) {
                result.addAggregatedValue("max", accumulator.max);
            }
            
            // Add specific metrics based on type
            switch (metricType) {
                case "sales":
                    result.addAggregatedValue("revenue", accumulator.totalRevenue);
                    result.addAggregatedValue("transactions", (double) accumulator.totalTransactions);
                    break;
                case "users":
                    result.addAggregatedValue("active_users", average);
                    result.addAggregatedValue("unique_users", (double) accumulator.userIds.size());
                    break;
                case "metrics":
                    result.addAggregatedValue("page_views", accumulator.totalPageViews);
                    break;
                case "system":
                    result.addAggregatedValue("cpu_usage", average);
                    result.addAggregatedValue("memory_usage", accumulator.totalMemoryUsage / accumulator.count);
                    break;
            }
        }
        
        return result;
    }
    
    @Override
    public MetricsAccumulator merge(MetricsAccumulator acc1, MetricsAccumulator acc2) {
        MetricsAccumulator merged = new MetricsAccumulator();
        
        merged.count = acc1.count + acc2.count;
        merged.sum = acc1.sum + acc2.sum;
        merged.min = Math.min(acc1.min, acc2.min);
        merged.max = Math.max(acc1.max, acc2.max);
        merged.firstTimestamp = Math.min(acc1.firstTimestamp, acc2.firstTimestamp);
        merged.lastTimestamp = Math.max(acc1.lastTimestamp, acc2.lastTimestamp);
        
        // Merge specific fields
        merged.totalRevenue = acc1.totalRevenue + acc2.totalRevenue;
        merged.uniqueUsers = acc1.uniqueUsers + acc2.uniqueUsers;
        merged.totalTransactions = acc1.totalTransactions + acc2.totalTransactions;
        merged.totalPageViews = acc1.totalPageViews + acc2.totalPageViews;
        merged.totalCpuUsage = acc1.totalCpuUsage + acc2.totalCpuUsage;
        merged.totalMemoryUsage = acc1.totalMemoryUsage + acc2.totalMemoryUsage;
        
        // Merge user sets
        merged.userIds.addAll(acc1.userIds);
        merged.userIds.addAll(acc2.userIds);
        
        return merged;
    }
} 