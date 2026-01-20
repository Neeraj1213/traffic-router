package main

import (
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"router/internal/events"
	"router/internal/health"
	"router/internal/lb"
	"router/internal/proxy"
	"router/internal/ratelimit"

	"github.com/gin-gonic/gin"
)

func main() {
	port := getEnv("ROUTER_PORT", "8080")
	backendsStr := getEnv("BACKENDS", "http://localhost:9001,http://localhost:9002")

	// Parse backend URLs
	backendURLs := strings.Split(backendsStr, ",")
	for i, url := range backendURLs {
		backendURLs[i] = strings.TrimSpace(url)
	}

	// Create load balancer
	loadBalancer := lb.NewLoadBalancer(backendURLs)

	// Create proxy handler
	eventProducer := events.NewEventProducer()
	proxyHandler := proxy.NewProxyHandler(loadBalancer, eventProducer)
	defer eventProducer.Close()

	// Start health checker
	healthChecker := health.NewHealthChecker(loadBalancer.GetAllBackends())
	healthChecker.Start()
	defer healthChecker.Stop()

	// Setup graceful shutdown
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		fmt.Println("Shutting down router...")
		healthChecker.Stop()
		os.Exit(0)
	}()

	// Setup router
	r := gin.Default()

	// Add rate limiting middleware
	rateLimiter := ratelimit.NewRateLimiter()
	r.Use(func(c *gin.Context) {
		rateLimiter.Middleware()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c.Request = r
			c.Next()
		})).ServeHTTP(c.Writer, c.Request)
	})

	// Add middleware for request ID and logging
	r.Use(func(c *gin.Context) {
		c.Header("X-Request-ID", generateRequestID())
		c.Next()
	})

	// Health check endpoint for the router itself (must be before wildcard)
	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status":   "healthy",
			"backends": getBackendStatus(loadBalancer),
		})
	})

	// Main proxy route - handle all requests (must be after specific routes)
	r.Any("/api/*path", proxyHandler.HandleRequest)
	r.Any("/", proxyHandler.HandleRequest)

	fmt.Printf("Starting router on port %s with backends: %v\n", port, backendURLs)
	if err := r.Run(":" + port); err != nil {
		fmt.Printf("Failed to start router: %v\n", err)
		os.Exit(1)
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func generateRequestID() string {
	return fmt.Sprintf("req-%d", len(getEnv("REQUEST_ID", "")))
}

func getBackendStatus(lb *lb.LoadBalancer) []map[string]interface{} {
	backends := lb.GetAllBackends()
	status := make([]map[string]interface{}, len(backends))

	for i, backend := range backends {
		healthy, failures, successes, lastCheck, latency := backend.GetHealthStatus()
		status[i] = map[string]interface{}{
			"name":                  backend.Name,
			"url":                   backend.BaseURL,
			"healthy":               healthy,
			"consecutive_failures":  failures,
			"consecutive_successes": successes,
			"last_check_time":       lastCheck,
			"last_latency_ms":       latency,
		}
	}

	return status
}
