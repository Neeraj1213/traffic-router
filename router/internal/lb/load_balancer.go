package lb

import (
	"fmt"
	"sync"
	"time"
)

type Backend struct {
	Name                 string
	BaseURL              string
	Healthy              bool
	ConsecutiveFailures  int
	ConsecutiveSuccesses int
	LastCheckTime        time.Time
	LastLatencyMs        int64
	mu                   sync.RWMutex
}

type LoadBalancer struct {
	backends []*Backend
	current  int
	mu       sync.RWMutex
}

func NewLoadBalancer(backendURLs []string) *LoadBalancer {
	lb := &LoadBalancer{
		backends: make([]*Backend, 0, len(backendURLs)),
	}

	for i, url := range backendURLs {
		name := fmt.Sprintf("backend-%d", i+1)
		if i == 0 {
			name = "service-a"
		} else if i == 1 {
			name = "service-b"
		}

		lb.backends = append(lb.backends, &Backend{
			Name:                 name,
			BaseURL:              url,
			Healthy:              true, // Start optimistic
			ConsecutiveFailures:  0,
			ConsecutiveSuccesses: 0,
			LastCheckTime:        time.Now(),
			LastLatencyMs:        0,
		})
	}

	return lb
}

func (lb *LoadBalancer) GetNextHealthyBackend() *Backend {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	if len(lb.backends) == 0 {
		return nil
	}

	// Find healthy backends
	healthyBackends := make([]*Backend, 0)
	for _, backend := range lb.backends {
		backend.mu.RLock()
		if backend.Healthy {
			healthyBackends = append(healthyBackends, backend)
		}
		backend.mu.RUnlock()
	}

	if len(healthyBackends) == 0 {
		return nil
	}

	// Round-robin among healthy backends
	backend := healthyBackends[lb.current%len(healthyBackends)]
	lb.current++

	return backend
}

func (lb *LoadBalancer) GetAllBackends() []*Backend {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	result := make([]*Backend, len(lb.backends))
	copy(result, lb.backends)
	return result
}

func (b *Backend) SetHealthy(healthy bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.Healthy = healthy
	b.LastCheckTime = time.Now()
}

func (b *Backend) IncrementFailures() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ConsecutiveFailures++
	b.ConsecutiveSuccesses = 0
}

func (b *Backend) IncrementSuccesses(latencyMs int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ConsecutiveSuccesses++
	b.ConsecutiveFailures = 0
	b.LastLatencyMs = latencyMs
	b.LastCheckTime = time.Now()
}

func (b *Backend) GetHealthStatus() (bool, int, int, time.Time, int64) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.Healthy, b.ConsecutiveFailures, b.ConsecutiveSuccesses, b.LastCheckTime, b.LastLatencyMs
}

func (b *Backend) ShouldMarkUnhealthy() bool {
	healthy, failures, _, _, _ := b.GetHealthStatus()
	return healthy && failures >= 3
}

func (b *Backend) ShouldMarkHealthy() bool {
	healthy, _, successes, _, _ := b.GetHealthStatus()
	return !healthy && successes >= 2
}
