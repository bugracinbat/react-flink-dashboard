# Real-time Analytics Dashboard

A modern real-time analytics dashboard built with **React** and **Apache Flink**, featuring live data visualization, stream processing, and interactive metrics.

## Current scope

This is a local streaming architecture prototype. The Node backend includes a data simulator for demonstration; charts receiving simulated events do not establish that every metric has passed through Flink. The Compose configuration defines Flink, Kafka, Redis, PostgreSQL and a data generator. End-to-end stream integration and repeatable automated tests remain validation tasks. Local Compose credentials and exposed ports are for development only; do not reuse this configuration for a public deployment.

## 🏗️ Architecture

```
Data Generator → Kafka → Apache Flink → Redis/PostgreSQL → WebSocket Server → React Dashboard
```

### Components:

- **Frontend**: React with Chart.js for real-time visualizations
- **Stream Processing**: Apache Flink for real-time data processing
- **Message Queue**: Apache Kafka for data streaming
- **Cache**: Redis for real-time data sharing
- **Database**: PostgreSQL for historical data storage
- **WebSocket Server**: Node.js server for real-time frontend updates

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- Node.js 18+
- npm or yarn

### 1. Install Dependencies

```bash
npm run install:all
```

### 2. Start Infrastructure

```bash
npm run docker:up
```

### 3. Start Development Servers

```bash
npm run dev
```

### 4. Submit Flink Jobs

```bash
npm run flink:submit
```

## 📊 Features

- **Real-time Metrics**: Live charts updating every second
- **Multiple Data Sources**: Sales, user activity, system metrics
- **Interactive Dashboard**: Responsive design with filtering capabilities
- **Historical Data**: View trends over time
- **Alert System**: Real-time notifications for anomalies
- **Flink Job Monitoring**: Built-in Flink cluster management

## 🌐 Access Points

- **React Dashboard**: http://localhost:3000
- **Flink Web UI**: http://localhost:8081
- **Backend API**: http://localhost:8000

## 📈 Sample Metrics

The dashboard displays:

- Sales revenue (real-time)
- User registrations
- Page views
- System performance
- Geographic distribution
- Error rates

## 🛠️ Development

### Frontend Development

```bash
cd frontend
npm run dev
```

### Backend Development

```bash
cd backend
npm run dev
```

### Flink Job Development

```bash
cd flink-jobs
mvn clean package
```

## 🐳 Docker Commands

```bash
# Start all services
npm run docker:up

# Stop all services
npm run docker:down

# View logs
docker-compose logs -f [service-name]
```

## 📝 Data Flow

1. **Data Generator** produces sample events to Kafka
2. **Flink Jobs** process streams and calculate metrics
3. **Processed data** is stored in Redis (real-time) and PostgreSQL (historical)
4. **WebSocket Server** pushes updates to connected clients
5. **React Frontend** displays live visualizations

## 🔧 Configuration

Edit `config/application.conf` to customize:

- Data generation rates
- Processing window sizes
- Alert thresholds
- Visualization settings
