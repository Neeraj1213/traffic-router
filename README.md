# Go Traffic Router + Kafka Event Pipeline

A containerized distributed system demonstrating modern microservice patterns with load balancing, health checks, rate limiting, and real-time analytics.

## 🏗️ Architecture

```
Client → Router → Service A / Service B
Router → Kafka (traffic.events) → Analytics → Metrics API
```

### Components

- **Router** (Go): HTTP reverse proxy with load balancing, health checks, rate limiting, and Kafka event emission
- **Service A & B** (Go): Backend services with configurable failure injection
- **Analytics** (Go): Kafka consumer that aggregates metrics and exposes HTTP API
- **Kafka**: Message broker for event streaming

## 🚀 Quick Start

### Prerequisites

1. **Go 1.21+** - [Install Go](https://golang.org/dl/)
2. **Kafka** - [Install Kafka locally](https://kafka.apache.org/quickstart)

### Start Kafka

```bash
# Start Zookeeper
zookeeper-server-start /usr/local/etc/kafka/zookeeper.properties

# Start Kafka (in another terminal)
kafka-server-start /usr/local/etc/kafka/server.properties
```

### Start the System

```bash
# Make scripts executable
chmod +x start-all.sh stop-all.sh

# Start all services
./start-all.sh
```

### Stop the System

```bash
./stop-all.sh
```

## 📊 Service Endpoints

### Router (Port 8080)
- **Proxy**: `GET/POST/PUT/DELETE /*` - Routes to backend services
- **Health**: `GET /health` - Router and backend health status

### Services (Ports 9001, 9002)
- **Health**: `GET /health` - Service health check
- **Echo**: `GET /api/echo?msg=hello` - Echo service with metadata

### Analytics (Port 7070)
- **Summary**: `GET /metrics/summary` - Overall request statistics
- **Latency**: `GET /metrics/latency` - Latency histogram and percentiles
- **Rate**: `GET /metrics/rate` - Request rate metrics

## 🧪 Testing

### Basic Routing Test
```bash
curl http://localhost:8080/api/echo?msg=hello
```

### Load Balancing Test
```bash
for i in {1..10}; do
  curl http://localhost:8080/api/echo?msg=request_$i
done
```

### Rate Limiting Test
```bash
# Send 50 rapid requests to test rate limiting (20 req/s limit)
for i in {1..50}; do
  curl -s http://localhost:8080/api/echo?msg=test_$i > /dev/null &
done
wait
```

### Health Check Test
```bash
curl http://localhost:8080/health
```

### Metrics Test
```bash
curl http://localhost:7070/metrics/summary
curl http://localhost:7070/metrics/latency
curl http://localhost:7070/metrics/rate
```

## ⚙️ Configuration

### Environment Variables

#### Router
- `ROUTER_PORT`: Router port (default: 8080)
- `BACKENDS`: Comma-separated backend URLs (default: http://localhost:9001,http://localhost:9002)
- `HEALTH_INTERVAL_MS`: Health check interval (default: 2000)
- `HEALTH_TIMEOUT_MS`: Health check timeout (default: 250)
- `OUTBOUND_TIMEOUT_MS`: Request timeout (default: 500)
- `RATE_LIMIT_RPS`: Rate limit per second (default: 20)
- `RATE_LIMIT_BURST`: Rate limit burst (default: 40)
- `KAFKA_BOOTSTRAP`: Kafka bootstrap servers (default: localhost:9092)
- `KAFKA_TOPIC`: Kafka topic (default: traffic.events)
- `EVENT_QUEUE_SIZE`: Event queue size (default: 1000)

#### Services
- `PORT`: Service port (default: 9001/9002)
- `SERVICE_NAME`: Service identifier (default: service-a/service-b)
- `FAIL_RATE`: Failure injection probability 0-1 (default: 0)
- `SLEEP_MS`: Artificial latency in milliseconds (default: 0)

#### Analytics
- `PORT`: Analytics API port (default: 7070)
- `KAFKA_BOOTSTRAP`: Kafka bootstrap servers (default: localhost:9092)
- `KAFKA_TOPIC`: Kafka topic (default: traffic.events)
- `KAFKA_GROUP`: Kafka consumer group (default: analytics-v1)

## 🔧 Features

### Router Features
- **Round-robin load balancing** across healthy backends
- **Health checks** with configurable intervals and thresholds
- **Automatic failover** marking backends unhealthy after failures
- **Retry logic** with different backend selection
- **Rate limiting** per client IP using token bucket algorithm
- **Kafka event emission** for all requests
- **Configurable timeouts** for outbound requests

### Service Features
- **Health check endpoints** for monitoring
- **Failure injection** for testing resilience
- **Artificial latency** for testing timeout behavior
- **Request metadata** including timestamps and request IDs

### Analytics Features
- **Real-time metrics aggregation** in memory
- **Per-backend statistics** tracking
- **Latency histograms** with percentile calculations
- **Rolling request rate** (60-second window)
- **RESTful API** for metrics consumption

## 📈 Monitoring

### Health Monitoring
- Router health endpoint shows backend status
- Individual service health endpoints
- Automatic health check failures detection

### Metrics Available
- Total requests/successes/failures
- Rate-limited request count
- Per-backend request and error counts
- Latency distribution (P50, P95, average)
- Requests per second (rolling 60s)

## 🛠️ Development

### Project Structure
```
traffic-router/
├── router/                 # Reverse proxy service
│   ├── cmd/router/        # Main application
│   ├── internal/
│   │   ├── lb/          # Load balancer
│   │   ├── health/      # Health checker
│   │   ├── ratelimit/   # Rate limiter
│   │   ├── proxy/        # Request proxy
│   │   └── events/      # Kafka producer
│   └── go.mod
├── services/
│   ├── service-a/         # Backend service A
│   └── service-b/        # Backend service B
├── analytics/             # Analytics service
│   ├── cmd/analytics/    # Main application
│   ├── internal/
│   │   ├── consumer/    # Kafka consumer
│   │   ├── metrics/      # Metrics aggregator
│   │   └── api/         # HTTP API
│   └── go.mod
├── start-all.sh          # Startup script
├── stop-all.sh           # Shutdown script
└── README.md
```

### Running Individual Services
```bash
# Service A
cd services/service-a
PORT=9001 SERVICE_NAME=service-a FAIL_RATE=0.1 go run cmd/service/main.go

# Service B
cd services/service-b
PORT=9002 SERVICE_NAME=service-b FAIL_RATE=0.05 go run cmd/service/main.go

# Router
cd router
BACKENDS=http://localhost:9001,http://localhost:9002 go run cmd/router/main.go

# Analytics
cd analytics
go run cmd/analytics/main.go
```

## 🎯 Learning Goals

This project demonstrates:
- **Networking fundamentals**: TCP/HTTP, timeouts, retries, connection handling
- **Service reliability**: Health checks, failover, backpressure, rate limiting
- **Event-driven architecture**: Kafka producer/consumer patterns
- **Real-time analytics**: Metrics aggregation and API exposure
- **Microservice patterns**: Service discovery, load balancing, resilience

## 🔍 Troubleshooting

### Common Issues

1. **Kafka connection failed**
   - Ensure Kafka is running: `kafka-server-start /usr/local/etc/kafka/server.properties`
   - Check Kafka logs for errors

2. **Port conflicts**
   - Ensure ports 8080, 9001, 9002, 7070, 9092 are available
   - Use `lsof -i :8080` to check port usage

3. **Services not starting**
   - Check Go version: `go version` (requires 1.21+)
   - Run `go mod tidy` in each service directory

4. **No healthy backends**
   - Check service health: `curl http://localhost:9001/health`
   - Verify backend URLs in router configuration

### Logs
- Router logs show request routing and health check status
- Service logs show request processing and injected failures
- Analytics logs show event processing

## 📄 License

This project is for educational purposes to demonstrate distributed systems patterns.
