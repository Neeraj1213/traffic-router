package events

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

type Event struct {
	Event            string    `json:"event"`
	RequestID        string    `json:"request_id"`
	Timestamp        time.Time `json:"ts"`
	ClientIP         string    `json:"client_ip"`
	Method           string    `json:"method"`
	Path             string    `json:"path"`
	Query            string    `json:"query"`
	Backend          string    `json:"backend"`
	Attempt          int       `json:"attempt"`
	BackendLatencyMs int64     `json:"backend_latency_ms"`
	RouterTotalMs    int64     `json:"router_total_ms"`
	Status           int       `json:"status"`
	BytesIn          int64     `json:"bytes_in"`
	BytesOut         int64     `json:"bytes_out"`
	Error            string    `json:"error"`
}

type EventProducer struct {
	kafkaWriter *kafka.Writer
	eventQueue  chan Event
	stopCh      chan struct{}
	wg          sync.WaitGroup
}

func NewEventProducer() *EventProducer {
	kafkaBootstrap := getEnv("KAFKA_BOOTSTRAP", "localhost:9092")
	kafkaTopic := getEnv("KAFKA_TOPIC", "traffic.events")
	queueSize := getIntEnv("EVENT_QUEUE_SIZE", 1000)

	// Configure Kafka writer
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(kafkaBootstrap),
		Topic:                  kafkaTopic,
		Balancer:               &kafka.LeastBytes{},
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
		Async:                  true,
	}

	producer := &EventProducer{
		kafkaWriter: writer,
		eventQueue:  make(chan Event, queueSize),
		stopCh:      make(chan struct{}),
	}

	// Start background worker
	producer.wg.Add(1)
	go producer.backgroundWorker()

	return producer
}

func (ep *EventProducer) EmitRequestEvent(requestID, clientIP, method, path, query, backend string,
	attempt int, backendLatencyMs, routerTotalMs int64, status int, bytesIn, bytesOut int64, errorMsg string) {

	event := Event{
		Event:            "request_handled",
		RequestID:        requestID,
		Timestamp:        time.Now(),
		ClientIP:         clientIP,
		Method:           method,
		Path:             path,
		Query:            query,
		Backend:          backend,
		Attempt:          attempt,
		BackendLatencyMs: backendLatencyMs,
		RouterTotalMs:    routerTotalMs,
		Status:           status,
		BytesIn:          bytesIn,
		BytesOut:         bytesOut,
		Error:            errorMsg,
	}

	select {
	case ep.eventQueue <- event:
		// Event queued successfully
	default:
		// Queue is full, drop the event and log
		log.Printf("Event queue full, dropping event for request %s", requestID)
	}
}

func (ep *EventProducer) backgroundWorker() {
	defer ep.wg.Done()

	for {
		select {
		case <-ep.stopCh:
			return
		case event := <-ep.eventQueue:
			ep.publishEvent(event)
		}
	}
}

func (ep *EventProducer) publishEvent(event Event) {
	// Serialize event to JSON
	eventJSON, err := json.Marshal(event)
	if err != nil {
		log.Printf("Failed to marshal event: %v", err)
		return
	}

	// Create Kafka message
	message := kafka.Message{
		Key:   []byte(event.RequestID),
		Value: eventJSON,
		Time:  event.Timestamp,
	}

	// Publish to Kafka
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = ep.kafkaWriter.WriteMessages(ctx, message)
	if err != nil {
		log.Printf("Failed to publish event to Kafka: %v", err)
	}
}

func (ep *EventProducer) Close() {
	close(ep.stopCh)
	ep.wg.Wait()

	// Close Kafka writer
	if err := ep.kafkaWriter.Close(); err != nil {
		log.Printf("Error closing Kafka writer: %v", err)
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getIntEnv(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if i, err := strconv.Atoi(value); err == nil {
			return i
		}
	}
	return defaultValue
}
