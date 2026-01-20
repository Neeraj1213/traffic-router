package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"analytics/internal/api"
	"analytics/internal/consumer"
	"analytics/internal/metrics"

	"github.com/gin-gonic/gin"
)

func main() {
	port := getEnv("PORT", "7070")

	// Create metrics aggregator
	aggregator := metrics.NewMetricsAggregator()

	// Create Kafka consumer
	kafkaConsumer := consumer.NewKafkaConsumer()
	defer kafkaConsumer.Close()

	// Start event processing
	go processEvents(kafkaConsumer.Events(), aggregator)

	// Create HTTP API
	handler := api.NewMetricsHandler(aggregator)
	router := gin.Default()
	handler.RegisterRoutes(router)

	// Setup graceful shutdown
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		fmt.Println("Shutting down analytics service...")
		kafkaConsumer.Close()
		os.Exit(0)
	}()

	fmt.Printf("Starting analytics service on port %s\n", port)
	if err := router.Run(":" + port); err != nil {
		log.Fatalf("Failed to start analytics service: %v", err)
	}
}

func processEvents(eventCh <-chan consumer.Event, aggregator *metrics.MetricsAggregator) {
	for event := range eventCh {
		aggregator.ProcessEvent(event)
		log.Printf("Processed event: %s from %s\n", event.RequestID, event.Backend)
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
