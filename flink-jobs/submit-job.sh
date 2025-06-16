#!/bin/bash

# Build and submit Flink job script

set -e

echo "🔨 Building Flink job..."

# Build the JAR file
mvn clean package -q

if [ $? -eq 0 ]; then
    echo "✅ Build successful"
else
    echo "❌ Build failed"
    exit 1
fi

# Find the JAR file
JAR_FILE=$(find target -name "*.jar" | grep -v original | head -1)

if [ -z "$JAR_FILE" ]; then
    echo "❌ JAR file not found"
    exit 1
fi

echo "📦 Found JAR: $JAR_FILE"

# Submit to Flink cluster
FLINK_HOST=${FLINK_HOST:-localhost}
FLINK_PORT=${FLINK_PORT:-8081}
FLINK_URL="http://${FLINK_HOST}:${FLINK_PORT}"

echo "🚀 Submitting job to Flink cluster at $FLINK_URL..."

# Check if Flink cluster is running
if curl -f -s "$FLINK_URL" > /dev/null; then
    echo "✅ Flink cluster is accessible"
else
    echo "❌ Flink cluster is not accessible at $FLINK_URL"
    echo "💡 Make sure Flink is running: docker-compose up flink-jobmanager flink-taskmanager"
    exit 1
fi

# Submit the job
curl -X POST -H "Expect:" -F "jarfile=@$JAR_FILE" "$FLINK_URL/jars/upload"

if [ $? -eq 0 ]; then
    echo "✅ Job submitted successfully"
    echo "🎯 Check job status at: $FLINK_URL"
else
    echo "❌ Failed to submit job"
    exit 1
fi

echo "🎉 Flink job deployment complete!" 