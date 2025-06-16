import { Kafka } from "kafkajs";
import { faker } from "@faker-js/faker";

// Kafka configuration
const kafka = Kafka({
  clientId: "analytics-data-generator",
  brokers: [process.env.KAFKA_BOOTSTRAP_SERVERS || "localhost:9092"],
  retry: {
    initialRetryTime: 100,
    retries: 8,
  },
});

const producer = kafka.producer();
const TOPIC_NAME = "analytics-events";

// Data generation rates (events per minute)
const EVENT_RATES = {
  sales: 30,
  user_activity: 45,
  page_view: 120,
  system: 20,
};

class AnalyticsDataGenerator {
  constructor() {
    this.isRunning = false;
    this.intervals = [];
    this.userIds = this.generateUserIds(100); // 100 sample users
    this.sessionIds = new Map();
  }

  generateUserIds(count) {
    return Array.from({ length: count }, () => faker.string.uuid());
  }

  getRandomUserId() {
    return this.userIds[Math.floor(Math.random() * this.userIds.length)];
  }

  getSessionId(userId) {
    if (!this.sessionIds.has(userId) || Math.random() < 0.1) {
      // 10% chance of new session
      this.sessionIds.set(userId, faker.string.uuid());
    }
    return this.sessionIds.get(userId);
  }

  generateSalesEvent() {
    const userId = this.getRandomUserId();
    return {
      event_type: "sales",
      timestamp: Date.now(),
      user_id: userId,
      session_id: this.getSessionId(userId),
      properties: {
        revenue: Math.round((Math.random() * 500 + 50) * 100) / 100, // $50-$550
        transactions: Math.floor(Math.random() * 5) + 1,
        product_category: faker.commerce.department(),
        payment_method: faker.helpers.arrayElement([
          "credit_card",
          "paypal",
          "bank_transfer",
        ]),
        currency: "USD",
      },
    };
  }

  generateUserActivityEvent() {
    const userId = this.getRandomUserId();
    return {
      event_type: "user_activity",
      timestamp: Date.now(),
      user_id: userId,
      session_id: this.getSessionId(userId),
      properties: {
        active_users: Math.floor(Math.random() * 50) + 100, // 100-150 active users
        new_users: Math.floor(Math.random() * 10) + 1,
        action: faker.helpers.arrayElement([
          "login",
          "logout",
          "click",
          "scroll",
          "search",
        ]),
        device_type: faker.helpers.arrayElement([
          "desktop",
          "mobile",
          "tablet",
        ]),
        browser: faker.helpers.arrayElement([
          "chrome",
          "firefox",
          "safari",
          "edge",
        ]),
        location: faker.location.country(),
      },
    };
  }

  generatePageViewEvent() {
    const userId = this.getRandomUserId();
    return {
      event_type: "page_view",
      timestamp: Date.now(),
      user_id: userId,
      session_id: this.getSessionId(userId),
      properties: {
        page_views: Math.floor(Math.random() * 20) + 1,
        url: faker.internet.url(),
        referrer: faker.internet.url(),
        bounce_rate: Math.random() * 0.3 + 0.2, // 20-50%
        session_duration: Math.random() * 300 + 60, // 1-6 minutes
        page_load_time: Math.random() * 3 + 0.5, // 0.5-3.5 seconds
      },
    };
  }

  generateSystemEvent() {
    return {
      event_type: "system",
      timestamp: Date.now(),
      user_id: null,
      session_id: null,
      properties: {
        cpu_usage: Math.random() * 40 + 30, // 30-70%
        memory_usage: Math.random() * 30 + 40, // 40-70%
        disk_usage: Math.random() * 20 + 30, // 30-50%
        network_io: Math.random() * 1000 + 100, // 100-1100 MB/s
        active_connections: Math.floor(Math.random() * 1000) + 500,
        response_time: Math.random() * 200 + 50, // 50-250ms
        server_id: faker.helpers.arrayElement([
          "server-01",
          "server-02",
          "server-03",
        ]),
      },
    };
  }

  async sendEvent(eventType) {
    let event;

    switch (eventType) {
      case "sales":
        event = this.generateSalesEvent();
        break;
      case "user_activity":
        event = this.generateUserActivityEvent();
        break;
      case "page_view":
        event = this.generatePageViewEvent();
        break;
      case "system":
        event = this.generateSystemEvent();
        break;
      default:
        console.warn(`Unknown event type: ${eventType}`);
        return;
    }

    try {
      await producer.send({
        topic: TOPIC_NAME,
        messages: [
          {
            key: event.user_id || "system",
            value: JSON.stringify(event),
            timestamp: event.timestamp.toString(),
          },
        ],
      });

      console.log(`✓ Sent ${eventType} event:`, {
        type: event.event_type,
        timestamp: new Date(event.timestamp).toISOString(),
        user: event.user_id ? event.user_id.substring(0, 8) : "system",
        properties: Object.keys(event.properties || {}).length,
      });
    } catch (error) {
      console.error(`Error sending ${eventType} event:`, error.message);
    }
  }

  startEventGeneration(eventType, eventsPerMinute) {
    const intervalMs = (60 * 1000) / eventsPerMinute;

    const interval = setInterval(() => {
      this.sendEvent(eventType);
    }, intervalMs);

    this.intervals.push(interval);
    console.log(
      `🚀 Started generating ${eventType} events at ${eventsPerMinute}/min (${intervalMs}ms interval)`
    );
  }

  async start() {
    if (this.isRunning) {
      console.log("Data generator is already running");
      return;
    }

    try {
      console.log("🔌 Connecting to Kafka...");
      await producer.connect();
      console.log("✅ Connected to Kafka");

      this.isRunning = true;

      // Start generating different types of events
      for (const [eventType, rate] of Object.entries(EVENT_RATES)) {
        this.startEventGeneration(eventType, rate);
      }

      console.log("🎯 Data generator started successfully!");
      console.log("📊 Event generation rates:");
      Object.entries(EVENT_RATES).forEach(([type, rate]) => {
        console.log(`   ${type}: ${rate} events/min`);
      });
    } catch (error) {
      console.error("❌ Failed to start data generator:", error);
      process.exit(1);
    }
  }

  async stop() {
    if (!this.isRunning) return;

    console.log("🛑 Stopping data generator...");

    // Clear all intervals
    this.intervals.forEach((interval) => clearInterval(interval));
    this.intervals = [];

    // Disconnect from Kafka
    await producer.disconnect();

    this.isRunning = false;
    console.log("✅ Data generator stopped");
  }
}

// Handle graceful shutdown
const generator = new AnalyticsDataGenerator();

process.on("SIGTERM", async () => {
  console.log("Received SIGTERM, shutting down gracefully...");
  await generator.stop();
  process.exit(0);
});

process.on("SIGINT", async () => {
  console.log("Received SIGINT, shutting down gracefully...");
  await generator.stop();
  process.exit(0);
});

// Start the generator
generator.start().catch(console.error);
