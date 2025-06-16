import express from "express";
import { createServer } from "http";
import { Server } from "socket.io";
import cors from "cors";
import { createClient } from "redis";
import pkg from "pg";
import dotenv from "dotenv";

const { Pool } = pkg;

dotenv.config();

const app = express();
const server = createServer(app);

// Configure CORS for Socket.IO
const io = new Server(server, {
  cors: {
    origin: "http://localhost:3000",
    methods: ["GET", "POST"],
    credentials: true,
  },
});

app.use(
  cors({
    origin: "http://localhost:3000",
    credentials: true,
  })
);

app.use(express.json());

// Database connections
const redisClient = createClient({
  host: process.env.REDIS_HOST || "localhost",
  port: process.env.REDIS_PORT || 6379,
});

const pgPool = new Pool({
  user: process.env.POSTGRES_USER || "analytics_user",
  host: process.env.POSTGRES_HOST || "localhost",
  database: process.env.POSTGRES_DB || "analytics",
  password: process.env.POSTGRES_PASSWORD || "analytics_pass",
  port: process.env.POSTGRES_PORT || 5434,
});

// Data simulation for demo purposes
class DataSimulator {
  constructor() {
    this.baseMetrics = {
      revenue: 1000,
      active_users: 150,
      page_views: 500,
      cpu_usage: 45,
    };
    this.trends = {
      revenue: 1,
      active_users: 1,
      page_views: 1,
      cpu_usage: 1,
    };
  }

  generateSalesData() {
    // Simulate revenue with some randomness and trends
    const change = (Math.random() - 0.5) * 0.1; // ±5% change
    this.trends.revenue *= 1 + change;
    const revenue = Math.max(
      0,
      this.baseMetrics.revenue * this.trends.revenue +
        (Math.random() - 0.5) * 100
    );

    return {
      revenue: Math.round(revenue),
      transactions: Math.floor(Math.random() * 20) + 5,
      timestamp: Date.now(),
    };
  }

  generateUserData() {
    const change = (Math.random() - 0.5) * 0.05; // ±2.5% change
    this.trends.active_users *= 1 + change;
    const active_users = Math.max(
      0,
      this.baseMetrics.active_users * this.trends.active_users +
        (Math.random() - 0.5) * 10
    );

    return {
      active_users: Math.round(active_users),
      new_users: Math.floor(Math.random() * 10) + 1,
      timestamp: Date.now(),
    };
  }

  generateMetricsData() {
    const change = (Math.random() - 0.5) * 0.08; // ±4% change
    this.trends.page_views *= 1 + change;
    const page_views = Math.max(
      0,
      this.baseMetrics.page_views * this.trends.page_views +
        (Math.random() - 0.5) * 50
    );

    return {
      page_views: Math.round(page_views),
      bounce_rate: Math.random() * 0.3 + 0.2, // 20-50%
      session_duration: Math.random() * 300 + 60, // 1-6 minutes
      timestamp: Date.now(),
    };
  }

  generateSystemData() {
    const change = (Math.random() - 0.5) * 0.1; // ±5% change
    this.trends.cpu_usage *= 1 + change;
    let cpu_usage =
      this.baseMetrics.cpu_usage * this.trends.cpu_usage +
      (Math.random() - 0.5) * 10;
    cpu_usage = Math.max(0, Math.min(100, cpu_usage)); // Clamp between 0-100%

    return {
      cpu_usage: Math.round(cpu_usage * 100) / 100,
      memory_usage: Math.random() * 30 + 40, // 40-70%
      disk_usage: Math.random() * 20 + 30, // 30-50%
      timestamp: Date.now(),
    };
  }
}

const dataSimulator = new DataSimulator();

// Store for connected clients
const connectedClients = new Set();

io.on("connection", (socket) => {
  console.log(
    `✅ Client connected: ${socket.id} (Total: ${connectedClients.size + 1})`
  );
  connectedClients.add(socket);

  socket.on("disconnect", () => {
    console.log(
      `❌ Client disconnected: ${socket.id} (Total: ${
        connectedClients.size - 1
      })`
    );
    connectedClients.delete(socket);
  });

  // Send initial data burst
  socket.emit("sales_update", dataSimulator.generateSalesData());
  socket.emit("user_activity", dataSimulator.generateUserData());
  socket.emit("metrics_update", dataSimulator.generateMetricsData());
  socket.emit("system_metrics", dataSimulator.generateSystemData());
});

// Simulate real-time data streams
function startDataStreams() {
  // Sales data every 2 seconds
  setInterval(async () => {
    const salesData = dataSimulator.generateSalesData();
    io.emit("sales_update", salesData);

    // Store in Redis for real-time access (with error handling)
    try {
      if (redisClient.isOpen) {
        await redisClient.setEx("latest:sales", 60, JSON.stringify(salesData));
      }
    } catch (error) {
      console.log("Redis not available for sales data");
    }
  }, 2000);

  // User activity every 3 seconds
  setInterval(async () => {
    const userData = dataSimulator.generateUserData();
    io.emit("user_activity", userData);

    try {
      if (redisClient.isOpen) {
        await redisClient.setEx("latest:users", 60, JSON.stringify(userData));
      }
    } catch (error) {
      console.log("Redis not available for user data");
    }
  }, 3000);

  // Page metrics every 4 seconds
  setInterval(async () => {
    const metricsData = dataSimulator.generateMetricsData();
    io.emit("metrics_update", metricsData);

    try {
      if (redisClient.isOpen) {
        await redisClient.setEx(
          "latest:metrics",
          60,
          JSON.stringify(metricsData)
        );
      }
    } catch (error) {
      console.log("Redis not available for metrics data");
    }
  }, 4000);

  // System metrics every 5 seconds
  setInterval(async () => {
    const systemData = dataSimulator.generateSystemData();
    io.emit("system_metrics", systemData);

    try {
      if (redisClient.isOpen) {
        await redisClient.setEx(
          "latest:system",
          60,
          JSON.stringify(systemData)
        );
      }
    } catch (error) {
      console.log("Redis not available for system data");
    }
  }, 5000);
}

// API Routes
app.get("/api/health", (req, res) => {
  res.json({
    status: "healthy",
    timestamp: new Date().toISOString(),
    connections: connectedClients.size,
  });
});

app.get("/api/metrics/latest", async (req, res) => {
  try {
    const [sales, users, metrics, system] = await Promise.all([
      redisClient.get("latest:sales"),
      redisClient.get("latest:users"),
      redisClient.get("latest:metrics"),
      redisClient.get("latest:system"),
    ]);

    res.json({
      sales: sales ? JSON.parse(sales) : null,
      users: users ? JSON.parse(users) : null,
      metrics: metrics ? JSON.parse(metrics) : null,
      system: system ? JSON.parse(system) : null,
    });
  } catch (error) {
    console.error("Error fetching latest metrics:", error);
    res.status(500).json({ error: "Failed to fetch metrics" });
  }
});

// Initialize connections and start server
async function startServer() {
  try {
    // Connect to Redis (with error handling for demo)
    try {
      await redisClient.connect();
      console.log("Connected to Redis");
    } catch (error) {
      console.warn(
        "Redis connection failed (using in-memory fallback):",
        error.message
      );
    }

    // Test PostgreSQL connection
    try {
      await pgPool.query("SELECT NOW()");
      console.log("Connected to PostgreSQL");
    } catch (error) {
      console.warn("PostgreSQL connection failed:", error.message);
    }

    // Start data simulation
    startDataStreams();

    const PORT = process.env.PORT || 8000;
    server.listen(PORT, () => {
      console.log(`Server running on port ${PORT}`);
      console.log(`Dashboard available at: http://localhost:3000`);
      console.log(`API available at: http://localhost:${PORT}/api`);
    });
  } catch (error) {
    console.error("Failed to start server:", error);
    process.exit(1);
  }
}

// Graceful shutdown
process.on("SIGTERM", async () => {
  console.log("SIGTERM received, shutting down gracefully...");
  server.close(() => {
    redisClient.quit();
    pgPool.end();
    process.exit(0);
  });
});

startServer();
