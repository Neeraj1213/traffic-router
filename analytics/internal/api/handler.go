package api

import (
	"net/http"
	"strconv"

	"analytics/internal/metrics"

	"github.com/gin-gonic/gin"
)

type MetricsHandler struct {
	aggregator *metrics.MetricsAggregator
}

func NewMetricsHandler(aggregator *metrics.MetricsAggregator) *MetricsHandler {
	return &MetricsHandler{
		aggregator: aggregator,
	}
}

func (mh *MetricsHandler) RegisterRoutes(r *gin.Engine) {
	api := r.Group("/metrics")
	{
		api.GET("/summary", mh.GetSummary)
		api.GET("/latency", mh.GetLatency)
		api.GET("/rate", mh.GetRate)
	}
}

func (mh *MetricsHandler) GetSummary(c *gin.Context) {
	summary := mh.aggregator.GetSummary()
	c.JSON(http.StatusOK, gin.H{
		"status": "ok",
		"data":   summary,
	})
}

func (mh *MetricsHandler) GetLatency(c *gin.Context) {
	latency := mh.aggregator.GetLatencyMetrics()
	c.JSON(http.StatusOK, gin.H{
		"status": "ok",
		"data":   latency,
	})
}

func (mh *MetricsHandler) GetRate(c *gin.Context) {
	summary := mh.aggregator.GetSummary()

	// Get rate for specific time window if requested
	window := c.DefaultQuery("window", "60")
	windowSeconds, err := strconv.Atoi(window)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"status": "error",
			"error":  "invalid window parameter",
		})
		return
	}

	// For simplicity, we're using the 60-second rate
	// In a real implementation, you'd calculate based on the requested window
	rate := summary.RequestsPerSecond

	c.JSON(http.StatusOK, gin.H{
		"status": "ok",
		"data": gin.H{
			"requests_per_second": rate,
			"window_seconds":      windowSeconds,
		},
	})
}
