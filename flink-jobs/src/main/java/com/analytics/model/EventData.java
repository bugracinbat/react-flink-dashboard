package com.analytics.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;

/**
 * Model class representing raw event data from Kafka
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class EventData {
    
    @JsonProperty("event_type")
    private String eventType;
    
    @JsonProperty("timestamp")
    private Long timestamp;
    
    @JsonProperty("user_id")
    private String userId;
    
    @JsonProperty("session_id")
    private String sessionId;
    
    @JsonProperty("properties")
    private Map<String, Object> properties;
    
    // Constructors
    public EventData() {}
    
    public EventData(String eventType, Long timestamp) {
        this.eventType = eventType;
        this.timestamp = timestamp;
    }
    
    // Getters and Setters
    public String getEventType() {
        return eventType;
    }
    
    public void setEventType(String eventType) {
        this.eventType = eventType;
    }
    
    public Long getTimestamp() {
        return timestamp;
    }
    
    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }
    
    public String getUserId() {
        return userId;
    }
    
    public void setUserId(String userId) {
        this.userId = userId;
    }
    
    public String getSessionId() {
        return sessionId;
    }
    
    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }
    
    public Map<String, Object> getProperties() {
        return properties;
    }
    
    public void setProperties(Map<String, Object> properties) {
        this.properties = properties;
    }
    
    // Helper methods
    public Object getProperty(String key) {
        return properties != null ? properties.get(key) : null;
    }
    
    public Double getPropertyAsDouble(String key) {
        Object value = getProperty(key);
        if (value instanceof Number) {
            return ((Number) value).doubleValue();
        }
        return null;
    }
    
    public Integer getPropertyAsInteger(String key) {
        Object value = getProperty(key);
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }
        return null;
    }
    
    public String getPropertyAsString(String key) {
        Object value = getProperty(key);
        return value != null ? value.toString() : null;
    }
    
    @Override
    public String toString() {
        return "EventData{" +
                "eventType='" + eventType + '\'' +
                ", timestamp=" + timestamp +
                ", userId='" + userId + '\'' +
                ", sessionId='" + sessionId + '\'' +
                ", properties=" + properties +
                '}';
    }
} 