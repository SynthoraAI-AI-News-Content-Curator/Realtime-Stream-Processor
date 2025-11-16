package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Collector collects application metrics
type Collector struct {
	articlesProcessed prometheus.Counter
	articlesDuplicate prometheus.Counter
	articlesErrors    prometheus.Counter
	aiErrors          prometheus.Counter
	processingTime    prometheus.Histogram
	wsConnections     prometheus.Gauge
	queueDepth        prometheus.Gauge
	mu                sync.RWMutex
}

// NewCollector creates a new metrics collector
func NewCollector() *Collector {
	return &Collector{
		articlesProcessed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "articles_processed_total",
			Help: "Total number of articles processed",
		}),
		articlesDuplicate: promauto.NewCounter(prometheus.CounterOpts{
			Name: "articles_duplicate_total",
			Help: "Total number of duplicate articles detected",
		}),
		articlesErrors: promauto.NewCounter(prometheus.CounterOpts{
			Name: "articles_errors_total",
			Help: "Total number of article processing errors",
		}),
		aiErrors: promauto.NewCounter(prometheus.CounterOpts{
			Name: "ai_api_errors_total",
			Help: "Total number of AI API errors",
		}),
		processingTime: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "articles_processing_duration_seconds",
			Help:    "Article processing time in seconds",
			Buckets: prometheus.DefBuckets,
		}),
		wsConnections: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "websocket_connections_active",
			Help: "Number of active WebSocket connections",
		}),
		queueDepth: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "queue_depth",
			Help: "Current depth of the message queue",
		}),
	}
}

// IncrementProcessed increments the processed articles counter
func (c *Collector) IncrementProcessed() {
	c.articlesProcessed.Inc()
}

// IncrementDuplicates increments the duplicate articles counter
func (c *Collector) IncrementDuplicates() {
	c.articlesDuplicate.Inc()
}

// IncrementErrors increments the errors counter
func (c *Collector) IncrementErrors() {
	c.articlesErrors.Inc()
}

// IncrementAIErrors increments the AI errors counter
func (c *Collector) IncrementAIErrors() {
	c.aiErrors.Inc()
}

// ObserveProcessingTime records processing time
func (c *Collector) ObserveProcessingTime(duration float64) {
	c.processingTime.Observe(duration / 1000.0) // Convert ms to seconds
}

// SetWebSocketConnections sets the current WebSocket connections count
func (c *Collector) SetWebSocketConnections(count float64) {
	c.wsConnections.Set(count)
}

// SetQueueDepth sets the current queue depth
func (c *Collector) SetQueueDepth(depth float64) {
	c.queueDepth.Set(depth)
}
