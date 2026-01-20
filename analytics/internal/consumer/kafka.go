package consumer

import (
	"context"
	"encoding/json"
	"log"
	"os"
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

type KafkaConsumer struct {
	reader  *kafka.Reader
	eventCh chan Event
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func NewKafkaConsumer() *KafkaConsumer {
	kafkaBootstrap := getEnv("KAFKA_BOOTSTRAP", "localhost:9092")
	kafkaTopic := getEnv("KAFKA_TOPIC", "traffic.events")
	kafkaGroup := getEnv("KAFKA_GROUP", "analytics-v1")

	// Configure Kafka reader
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{kafkaBootstrap},
		Topic:    kafkaTopic,
		GroupID:  kafkaGroup,
		MinBytes: 10e3, // 10KB
		MaxBytes: 1e6,  // 1MB
	})

	consumer := &KafkaConsumer{
		reader:  reader,
		eventCh: make(chan Event, 1000),
		stopCh:  make(chan struct{}),
	}

	// Start consumption worker
	consumer.wg.Add(1)
	go consumer.consumeMessages()

	return consumer
}

func (kc *KafkaConsumer) Events() <-chan Event {
	return kc.eventCh
}

func (kc *KafkaConsumer) consumeMessages() {
	defer kc.wg.Done()

	for {
		select {
		case <-kc.stopCh:
			return
		default:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			msg, err := kc.reader.ReadMessage(ctx)
			cancel()

			if err != nil {
				log.Printf("Error reading message: %v", err)
				time.Sleep(1 * time.Second) // Back off on error
				continue
			}

			// Parse event
			var event Event
			if err := json.Unmarshal(msg.Value, &event); err != nil {
				log.Printf("Error unmarshaling event: %v", err)
				continue
			}

			// Send event to processor
			select {
			case kc.eventCh <- event:
			case <-kc.stopCh:
				return
			default:
				log.Printf("Event channel full, dropping event")
			}
		}
	}
}

func (kc *KafkaConsumer) Close() error {
	close(kc.stopCh)
	kc.wg.Wait()
	return kc.reader.Close()
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
