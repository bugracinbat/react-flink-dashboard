package com.analytics;

import com.analytics.model.EventData;
import com.analytics.model.ProcessedMetrics;
import com.analytics.functions.MetricsAggregator;
import com.analytics.sinks.RedisSink;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

/**
 * Main Flink job for real-time analytics processing
 * 
 * This job:
 * 1. Consumes events from Kafka
 * 2. Processes them in real-time windows
 * 3. Calculates aggregated metrics
 * 4. Outputs results to Redis for the dashboard
 */
public class RealtimeAnalyticsJob {
    
    private static final String KAFKA_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String KAFKA_TOPIC = "analytics-events";
    private static final String JOB_NAME = "realtime-analytics-job";
    
    public static void main(String[] args) throws Exception {
        // Set up the streaming execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // Enable checkpointing for fault tolerance
        env.enableCheckpointing(30000); // checkpoint every 30 seconds
        
        // Set parallelism
        env.setParallelism(2);
        
        // Create Kafka source
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
                .setTopics(KAFKA_TOPIC)
                .setGroupId("flink-analytics-group")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
        
        // Create main data stream from Kafka
        DataStream<String> rawEvents = env
                .fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source");
        
        // Parse JSON events
        DataStream<EventData> events = rawEvents
                .map(new JsonParserFunction())
                .name("Parse JSON Events");
        
        // Process sales events
        DataStream<ProcessedMetrics> salesMetrics = events
                .filter(event -> "sales".equals(event.getEventType()))
                .keyBy(event -> "sales")
                .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                .aggregate(new MetricsAggregator("sales"))
                .name("Sales Metrics Aggregation");
        
        // Process user activity events
        DataStream<ProcessedMetrics> userMetrics = events
                .filter(event -> "user_activity".equals(event.getEventType()))
                .keyBy(event -> "users")
                .window(TumblingProcessingTimeWindows.of(Time.seconds(15)))
                .aggregate(new MetricsAggregator("users"))
                .name("User Metrics Aggregation");
        
        // Process page view events
        DataStream<ProcessedMetrics> pageViewMetrics = events
                .filter(event -> "page_view".equals(event.getEventType()))
                .keyBy(event -> "metrics")
                .window(TumblingProcessingTimeWindows.of(Time.seconds(20)))
                .aggregate(new MetricsAggregator("metrics"))
                .name("Page View Metrics Aggregation");
        
        // Process system events
        DataStream<ProcessedMetrics> systemMetrics = events
                .filter(event -> "system".equals(event.getEventType()))
                .keyBy(event -> "system")
                .window(TumblingProcessingTimeWindows.of(Time.seconds(25)))
                .aggregate(new MetricsAggregator("system"))
                .name("System Metrics Aggregation");
        
        // Union all metrics streams
        DataStream<ProcessedMetrics> allMetrics = salesMetrics
                .union(userMetrics, pageViewMetrics, systemMetrics);
        
        // Output to Redis (or console for debugging)
        allMetrics.addSink(new RedisSink()).name("Redis Sink");
        
        // Also print to console for debugging
        allMetrics.print("Processed Metrics");
        
        // Execute the job
        env.execute(JOB_NAME);
    }
    
    /**
     * Function to parse JSON strings into EventData objects
     */
    public static class JsonParserFunction implements MapFunction<String, EventData> {
        private final ObjectMapper objectMapper = new ObjectMapper();
        
        @Override
        public EventData map(String jsonString) throws Exception {
            try {
                return objectMapper.readValue(jsonString, EventData.class);
            } catch (Exception e) {
                // Return a default/error event for invalid JSON
                EventData errorEvent = new EventData();
                errorEvent.setEventType("error");
                errorEvent.setTimestamp(System.currentTimeMillis());
                return errorEvent;
            }
        }
    }
} 