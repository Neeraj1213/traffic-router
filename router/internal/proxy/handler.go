package proxy

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"router/internal/events"
	"router/internal/lb"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type ProxyHandler struct {
	loadBalancer  *lb.LoadBalancer
	eventProducer *events.EventProducer
}

func NewProxyHandler(loadBalancer *lb.LoadBalancer, eventProducer *events.EventProducer) *ProxyHandler {
	return &ProxyHandler{
		loadBalancer:  loadBalancer,
		eventProducer: eventProducer,
	}
}

func (p *ProxyHandler) HandleRequest(c *gin.Context) {
	startTime := time.Now()
	requestID := uuid.New().String()
	clientIP := c.ClientIP()

	// Try to get a healthy backend
	backend := p.loadBalancer.GetNextHealthyBackend()
	if backend == nil {
		// Emit event for no healthy backends
		p.emitEvent(requestID, clientIP, c.Request.Method, c.Request.URL.Path,
			c.Request.URL.RawQuery, "none", 1, 0, time.Since(startTime).Milliseconds(),
			502, 0, 0, "no_healthy_backends")

		c.JSON(http.StatusBadGateway, gin.H{"error": "no healthy backends available"})
		return
	}

	// Forward the request with retry logic
	response, err := p.forwardRequestWithRetry(c.Request, backend)
	if err != nil {
		// Emit event for failed request
		p.emitEvent(requestID, clientIP, c.Request.Method, c.Request.URL.Path,
			c.Request.URL.RawQuery, backend.Name, 1, 0, time.Since(startTime).Milliseconds(),
			502, 0, 0, "backend_request_failed")

		c.JSON(http.StatusBadGateway, gin.H{"error": "backend request failed after retry"})
		return
	}

	// Copy response headers
	for key, values := range response.Header {
		for _, value := range values {
			c.Header(key, value)
		}
	}

	// Set status code
	c.Status(response.StatusCode)

	// Copy response body
	io.Copy(c.Writer, response.Body)
	response.Body.Close()

	// Emit success event
	p.emitEvent(requestID, clientIP, c.Request.Method, c.Request.URL.Path,
		c.Request.URL.RawQuery, backend.Name, 1, 0, time.Since(startTime).Milliseconds(),
		response.StatusCode, 0, 0, "")

	// Log the request
	duration := time.Since(startTime)
	fmt.Printf("Request %s %s -> %s (%d) in %v\n",
		c.Request.Method, c.Request.URL.Path, backend.Name, response.StatusCode, duration)
}

func (p *ProxyHandler) forwardRequestWithRetry(req *http.Request, backend *lb.Backend) (*http.Response, error) {
	// First attempt
	response, err := p.forwardRequest(req, backend)
	if err == nil && response.StatusCode < 500 {
		return response, nil
	}

	// First attempt failed, try a different backend
	if response != nil {
		response.Body.Close()
	}

	fmt.Printf("First attempt failed for %s, retrying with different backend\n", backend.Name)
	newBackend := p.loadBalancer.GetNextHealthyBackend()
	if newBackend == nil || newBackend.BaseURL == backend.BaseURL {
		return nil, fmt.Errorf("no different healthy backend available for retry")
	}

	return p.forwardRequest(req, newBackend)
}

func (p *ProxyHandler) forwardRequest(req *http.Request, backend *lb.Backend) (*http.Response, error) {
	// Create target URL
	targetURL, err := url.Parse(backend.BaseURL + req.URL.Path)
	if err != nil {
		return nil, fmt.Errorf("invalid backend URL: %v", err)
	}
	targetURL.RawQuery = req.URL.RawQuery

	fmt.Printf("Forwarding %s %s to %s\n", req.Method, targetURL.String(), backend.Name)

	// Create new request
	proxyReq, err := http.NewRequest(req.Method, targetURL.String(), req.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to create proxy request: %v", err)
	}

	// Copy headers
	for key, values := range req.Header {
		for _, value := range values {
			proxyReq.Header.Add(key, value)
		}
	}

	// Set timeout from environment variable
	timeoutMs := getIntEnv("OUTBOUND_TIMEOUT_MS", 500)
	client := &http.Client{
		Timeout: time.Duration(timeoutMs) * time.Millisecond,
	}

	// Make the request
	return client.Do(proxyReq)
}

func (p *ProxyHandler) copyHeaders(dst, src http.Header) {
	for key, values := range src {
		// Skip certain headers that shouldn't be forwarded
		if strings.ToLower(key) == "connection" ||
			strings.ToLower(key) == "proxy-authenticate" ||
			strings.ToLower(key) == "proxy-authorization" ||
			strings.ToLower(key) == "te" ||
			strings.ToLower(key) == "trailers" ||
			strings.ToLower(key) == "transfer-encoding" ||
			strings.ToLower(key) == "upgrade" {
			continue
		}

		for _, value := range values {
			dst.Add(key, value)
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

func (p *ProxyHandler) emitEvent(requestID, clientIP, method, path, query, backend string,
	attempt int, backendLatencyMs, routerTotalMs int64, status int, bytesIn, bytesOut int64, errorMsg string) {

	if p.eventProducer != nil {
		p.eventProducer.EmitRequestEvent(requestID, clientIP, method, path, query, backend,
			attempt, backendLatencyMs, routerTotalMs, status, bytesIn, bytesOut, errorMsg)
	}
}
