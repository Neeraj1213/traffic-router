package main

import (
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type EchoResponse struct {
	ServiceName string    `json:"service_name"`
	Message     string    `json:"message"`
	Timestamp   time.Time `json:"timestamp"`
	RequestID   string    `json:"request_id"`
}

func main() {
	serviceName := getEnv("SERVICE_NAME", "service-a")
	port := getEnv("PORT", "9001")
	failRate := getFloatEnv("FAIL_RATE", 0.0)
	sleepMs := getIntEnv("SLEEP_MS", 0)

	r := gin.Default()

	// Health check endpoint
	r.GET("/health", func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	// Echo endpoint
	r.GET("/api/echo", func(c *gin.Context) {
		// Failure injection
		if rand.Float64() < failRate {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "injected failure"})
			return
		}

		// Artificial latency
		if sleepMs > 0 {
			time.Sleep(time.Duration(sleepMs) * time.Millisecond)
		}

		message := c.Query("msg")
		if message == "" {
			message = "no message provided"
		}

		response := EchoResponse{
			ServiceName: serviceName,
			Message:     message,
			Timestamp:   time.Now(),
			RequestID:   uuid.New().String(),
		}

		c.JSON(http.StatusOK, response)
	})

	fmt.Printf("Starting %s on port %s (fail_rate=%.2f, sleep_ms=%d)\n", serviceName, port, failRate, sleepMs)
	if err := r.Run(":" + port); err != nil {
		fmt.Printf("Failed to start server: %v\n", err)
		os.Exit(1)
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getFloatEnv(key string, defaultValue float64) float64 {
	if value := os.Getenv(key); value != "" {
		if f, err := strconv.ParseFloat(value, 64); err == nil {
			return f
		}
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
