package health

import (
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"router/internal/lb"
)

type HealthChecker struct {
	backends      []*lb.Backend
	interval      time.Duration
	timeout       time.Duration
	stopCh        chan struct{}
	wg            sync.WaitGroup
}

func NewHealthChecker(backends []*lb.Backend) *HealthChecker {
	intervalMs := getIntEnv("HEALTH_INTERVAL_MS", 2000)
	timeoutMs := getIntEnv("HEALTH_TIMEOUT_MS", 250)

	return &HealthChecker{
		backends: backends,
		interval: time.Duration(intervalMs) * time.Millisecond,
		timeout:  time.Duration(timeoutMs) * time.Millisecond,
		stopCh:   make(chan struct{}),
	}
}

func (hc *HealthChecker) Start() {
	fmt.Printf("Starting health checker with interval %v, timeout %v\n", hc.interval, hc.timeout)

	for _, backend := range hc.backends {
		hc.wg.Add(1)
		go hc.checkBackend(backend)
	}
}

func (hc *HealthChecker) Stop() {
	close(hc.stopCh)
	hc.wg.Wait()
}

func (hc *HealthChecker) checkBackend(backend *lb.Backend) {
	defer hc.wg.Done()

	ticker := time.NewTicker(hc.interval)
	defer ticker.Stop()

	for {
		select {
		case <-hc.stopCh:
			return
		case <-ticker.C:
			hc.performHealthCheck(backend)
		}
	}
}

func (hc *HealthChecker) performHealthCheck(backend *lb.Backend) {
	startTime := time.Now()
	
	// Create HTTP client with timeout
	client := &http.Client{
		Timeout: hc.timeout,
	}

	// Make health check request
	healthURL := backend.BaseURL + "/health"
	resp, err := client.Get(healthURL)
	latency := time.Since(startTime)

	if err != nil {
		fmt.Printf("Health check failed for %s: %v\n", backend.Name, err)
		backend.IncrementFailures()
		
		if backend.ShouldMarkUnhealthy() {
			backend.SetHealthy(false)
			fmt.Printf("Marked %s as unhealthy\n", backend.Name)
		}
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		backend.IncrementSuccesses(latency.Milliseconds())
		fmt.Printf("Health check passed for %s (%v)\n", backend.Name, latency)
		
		if backend.ShouldMarkHealthy() {
			backend.SetHealthy(true)
			fmt.Printf("Marked %s as healthy\n", backend.Name)
		}
	} else {
		fmt.Printf("Health check failed for %s: status %d\n", backend.Name, resp.StatusCode)
		backend.IncrementFailures()
		
		if backend.ShouldMarkUnhealthy() {
			backend.SetHealthy(false)
			fmt.Printf("Marked %s as unhealthy\n", backend.Name)
		}
	}
}

func getIntEnv(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if i, err := strconv.Atoi(value); err == nil {
			return i
		}
	}
	return defaultValue
}
