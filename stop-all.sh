#!/bin/bash

echo "🛑 Stopping Go Traffic Router + Kafka Event Pipeline..."

# Function to stop service by PID
stop_service() {
    local service_name=$1
    local pid_file=$2
    
    if [ -f "$pid_file" ]; then
        local pid=$(cat "$pid_file")
        if ps -p $pid > /dev/null 2>&1; then
            echo "🛑 Stopping $service_name (PID: $pid)..."
            kill $pid
            rm "$pid_file"
            echo "✅ $service_name stopped"
        else
            echo "⚠️  $service_name PID $pid not found, removing stale PID file"
            rm "$pid_file"
        fi
    else
        echo "⚠️  No PID file found for $service_name"
    fi
}

# Stop Router
stop_service "Router" ".router.pid"

# Stop Analytics
stop_service "Analytics" ".analytics.pid"

# Kill any remaining Go processes for this project
echo "🧹 Cleaning up any remaining processes..."
pkill -f "go run.*service-a" 2>/dev/null || true
pkill -f "go run.*service-b" 2>/dev/null || true
pkill -f "go run.*router" 2>/dev/null || true
pkill -f "go run.*analytics" 2>/dev/null || true

echo ""
echo "✅ All services stopped successfully!"
