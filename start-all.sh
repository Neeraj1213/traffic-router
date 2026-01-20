#!/bin/bash

# Go Traffic Router + Kafka Event Pipeline Startup Script

echo "🚀 Starting Go Traffic Router + Kafka Event Pipeline..."

# Check if Kafka is running
if ! pgrep -f "kafka" > /dev/null; then
    echo "❌ Kafka is not running. Please start Kafka first:"
    echo "   kafka-server-start /opt/homebrew/etc/kafka/server.properties"
    exit 1
fi

echo "✅ Kafka is running"

# Function to start a service in background
start_service() {
    local service_name=$1
    local service_path=$2
    local env_vars=$3
    
    echo "🔧 Starting $service_name..."
    cd "$service_path"
    if [ -n "$env_vars" ]; then
        env $env_vars go run cmd/service/main.go &
    else
        go run cmd/service/main.go &
    fi
    echo "✅ $service_name started (PID: $!)"
}

# Start Service A
start_service "Service A" "./services/service-a" "PORT=9001 SERVICE_NAME=service-a FAIL_RATE=0.1 SLEEP_MS=50"

# Start Service B  
start_service "Service B" "./services/service-b" "PORT=9002 SERVICE_NAME=service-b FAIL_RATE=0.05 SLEEP_MS=30"

# Wait a moment for services to start
sleep 2

# Start Router
echo "🔧 Starting Router..."
cd "./router"
go run cmd/router/main.go &
ROUTER_PID=$!
echo "✅ Router started (PID: $ROUTER_PID)"

# Wait a moment for router to start
sleep 2

# Start Analytics
echo "🔧 Starting Analytics..."
cd "./analytics"
go run cmd/analytics/main.go &
ANALYTICS_PID=$!
echo "✅ Analytics started (PID: $ANALYTICS_PID)"

echo ""
echo "🎉 All services started successfully!"
echo ""
echo "📊 Service URLs:"
echo "   Router:        http://localhost:8080"
echo "   Analytics:     http://localhost:7070"
echo "   Service A:     http://localhost:9001/health"
echo "   Service B:     http://localhost:9002/health"
echo ""
echo "🔍 Test commands:"
echo "   curl http://localhost:8080/api/echo?msg=hello"
echo "   curl http://localhost:7070/metrics/summary"
echo "   curl http://localhost:7070/metrics/latency"
echo "   curl http://localhost:7070/metrics/rate"
echo ""
echo "🛑 To stop all services, run: ./stop-all.sh"
echo ""

# Save PIDs to file for stop script
echo $ROUTER_PID > .router.pid
echo $ANALYTICS_PID > .analytics.pid

# Wait for user input to stop
echo "Press Ctrl+C to stop all services..."
trap 'echo ""; echo "🛑 Stopping all services..."; ./stop-all.sh; exit 0' INT
wait
