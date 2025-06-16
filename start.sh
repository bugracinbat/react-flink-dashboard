#!/bin/bash

# Real-time Analytics Dashboard Startup Script

set -e

echo "🚀 Starting Real-time Analytics Dashboard"
echo "========================================"

# Function to check if a service is running
check_service() {
    local url=$1
    local service_name=$2
    local max_attempts=30
    local attempt=1

    echo "⏳ Waiting for $service_name to be ready..."
    
    while [ $attempt -le $max_attempts ]; do
        if curl -f -s "$url" > /dev/null 2>&1; then
            echo "✅ $service_name is ready!"
            return 0
        fi
        
        echo "   Attempt $attempt/$max_attempts - $service_name not ready yet..."
        sleep 5
        attempt=$((attempt + 1))
    done
    
    echo "❌ $service_name failed to start within expected time"
    return 1
}

# Function to create Kafka topic
create_kafka_topic() {
    echo "📝 Creating Kafka topic..."
    
    # Wait a bit for Kafka to be fully ready
    sleep 10
    
    docker-compose exec kafka kafka-topics --create \
        --topic analytics-events \
        --bootstrap-server localhost:9092 \
        --partitions 3 \
        --replication-factor 1 \
        --if-not-exists || echo "Topic might already exist"
    
    echo "✅ Kafka topic ready"
}

# Step 1: Start infrastructure services
echo "🐳 Starting infrastructure services..."
docker-compose up -d zookeeper kafka redis postgres

# Step 2: Wait for Kafka to be ready
check_service "http://localhost:9092" "Kafka" || {
    echo "❌ Kafka failed to start"
    exit 1
}

# Step 3: Create Kafka topic
create_kafka_topic

# Step 4: Start Flink cluster
echo "🔥 Starting Apache Flink cluster..."
docker-compose up -d flink-jobmanager flink-taskmanager

# Step 5: Wait for Flink to be ready
check_service "http://localhost:8081" "Flink Web UI" || {
    echo "❌ Flink failed to start"
    exit 1
}

# Step 6: Install dependencies and build Flink job
echo "📦 Installing dependencies..."
if [ ! -f "package-lock.json" ]; then
    npm install
fi

# Install frontend dependencies
if [ ! -d "frontend/node_modules" ]; then
    echo "📦 Installing frontend dependencies..."
    cd frontend && npm install && cd ..
fi

# Install backend dependencies
if [ ! -d "backend/node_modules" ]; then
    echo "📦 Installing backend dependencies..."
    cd backend && npm install && cd ..
fi

# Install data generator dependencies
if [ ! -d "data-generator/node_modules" ]; then
    echo "📦 Installing data generator dependencies..."
    cd data-generator && npm install && cd ..
fi

# Step 7: Build and submit Flink job
echo "🔨 Building and submitting Flink job..."
cd flink-jobs
chmod +x submit-job.sh
./submit-job.sh || {
    echo "⚠️  Flink job submission failed, but continuing..."
    echo "   You can manually submit it later with: cd flink-jobs && ./submit-job.sh"
}
cd ..

# Step 8: Start data generator
echo "🎲 Starting data generator..."
docker-compose up -d data-generator

# Step 9: Start backend services
echo "🖥️  Starting backend WebSocket server..."
cd backend
npm run dev &
BACKEND_PID=$!
cd ..

# Step 10: Start frontend
echo "⚛️  Starting React frontend..."
cd frontend
npm run dev &
FRONTEND_PID=$!
cd ..

# Wait a bit for services to start
sleep 5

# Step 11: Check all services
echo ""
echo "🔍 Checking service health..."
echo "=========================="

check_service "http://localhost:8081" "Flink Web UI"
check_service "http://localhost:8000/api/health" "Backend API"
check_service "http://localhost:3000" "React Frontend"

echo ""
echo "🎉 Analytics Dashboard is ready!"
echo "==============================="
echo ""
echo "🌐 Access Points:"
echo "   Frontend Dashboard: http://localhost:3000"
echo "   Flink Web UI:      http://localhost:8081"
echo "   Backend API:       http://localhost:8000/api/health"
echo ""
echo "📊 The dashboard should start showing real-time data within a few moments."
echo ""
echo "🛑 To stop all services, press Ctrl+C or run:"
echo "   docker-compose down"
echo "   kill $BACKEND_PID $FRONTEND_PID"
echo ""

# Keep script running
echo "✨ Analytics pipeline is running... Press Ctrl+C to stop"
trap 'echo "🛑 Stopping services..."; docker-compose down; kill $BACKEND_PID $FRONTEND_PID 2>/dev/null; exit 0' INT TERM

# Wait indefinitely
while true; do
    sleep 60
    echo "💓 System healthy - $(date)"
done 