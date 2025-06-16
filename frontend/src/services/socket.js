import { io } from "socket.io-client";

class SocketService {
  constructor() {
    this.socket = null;
    this.listeners = new Map();
  }

  connect() {
    console.log("🔗 Socket connect() called");
    console.log("🔍 Current socket state:", this.socket?.connected);

    if (this.socket?.connected) {
      console.log("✅ Socket already connected");
      return;
    }

    if (this.socket && !this.socket.connected) {
      console.log("🔄 Reusing existing socket");
      this.socket.connect();
      return;
    }

    console.log("🆕 Creating new socket connection to http://localhost:8000");
    this.socket = io("http://localhost:8000", {
      autoConnect: true,
      reconnection: true,
      reconnectionDelay: 2000,
      reconnectionAttempts: 3,
      timeout: 10000,
      transports: ["websocket", "polling"],
    });

    this.socket.on("connect", () => {
      console.log("✅ Connected to WebSocket server");
    });

    this.socket.on("disconnect", (reason) => {
      console.log("❌ Disconnected from WebSocket server:", reason);
    });

    this.socket.on("reconnect", (attemptNumber) => {
      console.log(
        "🔄 Reconnected to WebSocket server after",
        attemptNumber,
        "attempts"
      );
    });

    this.socket.on("connect_error", (error) => {
      console.error("💥 Connection error:", error.message);
    });

    // Set up event listeners
    this.setupEventListeners();
  }

  setupEventListeners() {
    // Real-time metrics
    this.socket.on("metrics_update", (data) => {
      this.emit("metrics", data);
    });

    // Sales data
    this.socket.on("sales_update", (data) => {
      this.emit("sales", data);
    });

    // User activity
    this.socket.on("user_activity", (data) => {
      this.emit("users", data);
    });

    // System metrics
    this.socket.on("system_metrics", (data) => {
      this.emit("system", data);
    });

    // Alerts
    this.socket.on("alert", (data) => {
      this.emit("alert", data);
    });

    // Geographic data
    this.socket.on("geo_data", (data) => {
      this.emit("geo", data);
    });
  }

  disconnect() {
    if (this.socket) {
      this.socket.disconnect();
      this.socket = null;
    }
    this.listeners.clear();
  }

  // Event emitter pattern
  on(event, callback) {
    if (!this.listeners.has(event)) {
      this.listeners.set(event, []);
    }
    this.listeners.get(event).push(callback);

    // Return unsubscribe function
    return () => {
      const callbacks = this.listeners.get(event);
      if (callbacks) {
        const index = callbacks.indexOf(callback);
        if (index > -1) {
          callbacks.splice(index, 1);
        }
      }
    };
  }

  off(event, callback) {
    const callbacks = this.listeners.get(event);
    if (callbacks) {
      const index = callbacks.indexOf(callback);
      if (index > -1) {
        callbacks.splice(index, 1);
      }
    }
  }

  emit(event, data) {
    const callbacks = this.listeners.get(event);
    if (callbacks) {
      callbacks.forEach((callback) => callback(data));
    }
  }

  // Get connection status
  get isConnected() {
    return this.socket?.connected || false;
  }

  // Send data to server
  send(event, data) {
    if (this.socket?.connected) {
      this.socket.emit(event, data);
    }
  }
}

// Create singleton instance
const socketService = new SocketService();

export default socketService;
