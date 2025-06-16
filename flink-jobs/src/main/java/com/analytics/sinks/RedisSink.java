package com.analytics.sinks;

import com.analytics.model.ProcessedMetrics;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Custom sink to write processed metrics to Redis
 */
public class RedisSink extends RichSinkFunction<ProcessedMetrics> {
    
    private transient JedisPool jedisPool;
    private transient ObjectMapper objectMapper;
    
    private final String redisHost;
    private final int redisPort;
    private final int redisDatabase;
    
    public RedisSink() {
        this("localhost", 6379, 0);
    }
    
    public RedisSink(String redisHost, int redisPort, int redisDatabase) {
        this.redisHost = redisHost;
        this.redisPort = redisPort;
        this.redisDatabase = redisDatabase;
    }
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        // Initialize Jackson ObjectMapper
        this.objectMapper = new ObjectMapper();
        
        // Initialize Redis connection pool
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(10);
        poolConfig.setMaxIdle(5);
        poolConfig.setMinIdle(1);
        poolConfig.setTestOnBorrow(true);
        poolConfig.setTestOnReturn(true);
        poolConfig.setTestWhileIdle(true);
        
        try {
            this.jedisPool = new JedisPool(poolConfig, redisHost, redisPort, 2000);
            
            // Test connection
            try (Jedis jedis = jedisPool.getResource()) {
                jedis.select(redisDatabase);
                jedis.ping();
                System.out.println("Successfully connected to Redis at " + redisHost + ":" + redisPort);
            }
        } catch (Exception e) {
            System.err.println("Failed to connect to Redis: " + e.getMessage());
            // For demo purposes, continue without Redis
            this.jedisPool = null;
        }
    }
    
    @Override
    public void invoke(ProcessedMetrics metrics, Context context) throws Exception {
        if (jedisPool == null || metrics == null) {
            return; // Skip if Redis is not available
        }
        
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.select(redisDatabase);
            
            // Create the key for this metric type
            String key = "flink:metrics:" + metrics.getMetricType();
            
            // Convert metrics to JSON
            String jsonValue = objectMapper.writeValueAsString(metrics);
            
            // Store the latest metrics with expiration (60 seconds)
            jedis.setex(key, 60, jsonValue);
            
            // Also store in a time-series list for historical data (keep last 100 entries)
            String timeSeriesKey = key + ":timeseries";
            jedis.lpush(timeSeriesKey, jsonValue);
            jedis.ltrim(timeSeriesKey, 0, 99); // Keep only last 100 entries
            jedis.expire(timeSeriesKey, 300); // Expire after 5 minutes
            
            // Publish to a channel for real-time updates
            String channelKey = "flink:updates:" + metrics.getMetricType();
            jedis.publish(channelKey, jsonValue);
            
            // Store summary statistics
            if (metrics.getAggregatedValues() != null) {
                for (String statKey : metrics.getAggregatedValues().keySet()) {
                    Double value = metrics.getAggregatedValues().get(statKey);
                    if (value != null) {
                        String summaryKey = "flink:summary:" + metrics.getMetricType() + ":" + statKey;
                        jedis.setex(summaryKey, 60, value.toString());
                    }
                }
            }
            
        } catch (Exception e) {
            System.err.println("Error writing to Redis: " + e.getMessage());
            // Don't throw exception to avoid failing the job
        }
    }
    
    @Override
    public void close() throws Exception {
        super.close();
        if (jedisPool != null) {
            jedisPool.close();
        }
    }
} 