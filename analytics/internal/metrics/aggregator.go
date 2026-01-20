package metrics

import (
	"sync"
	"time"

	"analytics/internal/consumer"
)

type MetricsAggregator struct {
	mu sync.RWMutex

	// Basic counters
	totalRequests    int64
	totalSuccesses   int64
	totalFailures    int64
	rateLimitedCount int64

	// Per-backend metrics
	backendStats map[string]*BackendStats

	// Latency histogram
	latencyBuckets []LatencyBucket

	// Rolling rate calculation (60 seconds)
	requestTimes []time.Time
}

type BackendStats struct {
	Name         string
	RequestCount int64
	ErrorCount   int64
}

type LatencyBucket struct {
	UpperBoundMs int64
	Count        int64
}

type MetricsSummary struct {
	TotalRequests     int64                    `json:"total_requests"`
	TotalSuccesses    int64                    `json:"total_successes"`
	TotalFailures     int64                    `json:"total_failures"`
	RateLimitedCount  int64                    `json:"rate_limited_count"`
	BackendStats      map[string]*BackendStats `json:"backend_stats"`
	RequestsPerSecond float64                  `json:"requests_per_second"`
}

type LatencyMetrics struct {
	Buckets []LatencyBucket `json:"buckets"`
	P50Ms   int64           `json:"p50_ms"`
	P95Ms   int64           `json:"p95_ms"`
	AvgMs   float64         `json:"avg_ms"`
}

func NewMetricsAggregator() *MetricsAggregator {
	ma := &MetricsAggregator{
		backendStats: make(map[string]*BackendStats),
		latencyBuckets: []LatencyBucket{
			{UpperBoundMs: 10, Count: 0},
			{UpperBoundMs: 25, Count: 0},
			{UpperBoundMs: 50, Count: 0},
			{UpperBoundMs: 100, Count: 0},
			{UpperBoundMs: 250, Count: 0},
			{UpperBoundMs: 500, Count: 0},
			{UpperBoundMs: 1000, Count: 0},
			{UpperBoundMs: 5000, Count: 0},
			{UpperBoundMs: -1, Count: 0}, // -1 means infinity
		},
		requestTimes: make([]time.Time, 0),
	}

	// Start cleanup goroutine
	go ma.cleanupOldRequests()

	return ma
}

func (ma *MetricsAggregator) ProcessEvent(event consumer.Event) {
	ma.mu.Lock()
	defer ma.mu.Unlock()

	// Update basic counters
	ma.totalRequests++
	ma.requestTimes = append(ma.requestTimes, time.Now())

	if event.Status >= 200 && event.Status < 400 {
		ma.totalSuccesses++
	} else if event.Status >= 400 {
		ma.totalFailures++
	}

	if event.Error == "rate_limited" {
		ma.rateLimitedCount++
	}

	// Update backend stats
	if event.Backend != "" && event.Backend != "none" {
		if _, exists := ma.backendStats[event.Backend]; !exists {
			ma.backendStats[event.Backend] = &BackendStats{Name: event.Backend}
		}
		ma.backendStats[event.Backend].RequestCount++
		if event.Status >= 400 {
			ma.backendStats[event.Backend].ErrorCount++
		}
	}

	// Update latency histogram
	if event.BackendLatencyMs > 0 {
		ma.updateLatencyHistogram(event.BackendLatencyMs)
	}
}

func (ma *MetricsAggregator) updateLatencyHistogram(latencyMs int64) {
	for i := range ma.latencyBuckets {
		if ma.latencyBuckets[i].UpperBoundMs == -1 || latencyMs <= ma.latencyBuckets[i].UpperBoundMs {
			ma.latencyBuckets[i].Count++
			break
		}
	}
}

func (ma *MetricsAggregator) GetSummary() MetricsSummary {
	ma.mu.RLock()
	defer ma.mu.RUnlock()

	// Calculate requests per second (last 60 seconds)
	now := time.Now()
	recentCount := 0
	for _, reqTime := range ma.requestTimes {
		if now.Sub(reqTime) <= 60*time.Second {
			recentCount++
		}
	}

	// Copy backend stats
	backendCopy := make(map[string]*BackendStats)
	for k, v := range ma.backendStats {
		backendCopy[k] = &BackendStats{
			Name:         v.Name,
			RequestCount: v.RequestCount,
			ErrorCount:   v.ErrorCount,
		}
	}

	return MetricsSummary{
		TotalRequests:     ma.totalRequests,
		TotalSuccesses:    ma.totalSuccesses,
		TotalFailures:     ma.totalFailures,
		RateLimitedCount:  ma.rateLimitedCount,
		BackendStats:      backendCopy,
		RequestsPerSecond: float64(recentCount) / 60.0,
	}
}

func (ma *MetricsAggregator) GetLatencyMetrics() LatencyMetrics {
	ma.mu.RLock()
	defer ma.mu.RUnlock()

	// Copy buckets
	buckets := make([]LatencyBucket, len(ma.latencyBuckets))
	copy(buckets, ma.latencyBuckets)

	// Calculate percentiles and average
	p50, p95, avg := ma.calculatePercentiles()

	return LatencyMetrics{
		Buckets: buckets,
		P50Ms:   p50,
		P95Ms:   p95,
		AvgMs:   avg,
	}
}

func (ma *MetricsAggregator) calculatePercentiles() (p50, p95 int64, avg float64) {
	if ma.totalRequests == 0 {
		return 0, 0, 0
	}

	// For simplicity, we'll use approximations based on histogram
	// In a real implementation, you'd store actual latencies
	total := int64(0)
	count := int64(0)

	for _, bucket := range ma.latencyBuckets {
		if bucket.UpperBoundMs == -1 {
			continue // Skip infinity bucket for average calculation
		}
		total += bucket.UpperBoundMs * bucket.Count
		count += bucket.Count
	}

	if count > 0 {
		avg = float64(total) / float64(count)
	}

	// Approximate percentiles based on cumulative counts
	cumulative := int64(0)
	p50Threshold := ma.totalRequests / 2
	p95Threshold := (ma.totalRequests * 95) / 100

	for _, bucket := range ma.latencyBuckets {
		cumulative += bucket.Count
		if cumulative >= p50Threshold && p50 == 0 {
			p50 = bucket.UpperBoundMs
		}
		if cumulative >= p95Threshold && p95 == 0 {
			p95 = bucket.UpperBoundMs
		}
	}

	return
}

func (ma *MetricsAggregator) cleanupOldRequests() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		ma.mu.Lock()
		now := time.Now()
		validTimes := make([]time.Time, 0)

		for _, reqTime := range ma.requestTimes {
			if now.Sub(reqTime) <= 60*time.Second {
				validTimes = append(validTimes, reqTime)
			}
		}

		ma.requestTimes = validTimes
		ma.mu.Unlock()
	}
}
