package processor

import (
	"context"
	"sync"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/metrics"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/stream"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/websocket"
	"go.uber.org/zap"
)

// StreamConsumer consumes articles from the message broker
type StreamConsumer struct {
	broker    stream.Broker
	processor *ArticleProcessor
	wsHub     *websocket.Hub
	metrics   *metrics.Collector
	logger    *zap.Logger
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// NewStreamConsumer creates a new stream consumer
func NewStreamConsumer(
	broker stream.Broker,
	processor *ArticleProcessor,
	wsHub *websocket.Hub,
	metricsCollector *metrics.Collector,
	logger *zap.Logger,
) *StreamConsumer {
	ctx, cancel := context.WithCancel(context.Background())

	return &StreamConsumer{
		broker:    broker,
		processor: processor,
		wsHub:     wsHub,
		metrics:   metricsCollector,
		logger:    logger,
		ctx:       ctx,
		cancel:    cancel,
	}
}

// Start starts consuming messages from the broker
func (c *StreamConsumer) Start(ctx context.Context) {
	c.logger.Info("Starting stream consumer")

	articleChan, err := c.broker.Consume(c.ctx)
	if err != nil {
		c.logger.Fatal("Failed to start consuming", zap.Error(err))
		return
	}

	// Start worker pool
	workerCount := 20
	for i := 0; i < workerCount; i++ {
		c.wg.Add(1)
		go c.worker(i, articleChan)
	}
}

// Stop stops the stream consumer
func (c *StreamConsumer) Stop() {
	c.logger.Info("Stopping stream consumer")
	c.cancel()
	c.wg.Wait()
	c.logger.Info("Stream consumer stopped")
}

// worker processes articles from the channel
func (c *StreamConsumer) worker(id int, articleChan <-chan *models.RawArticle) {
	defer c.wg.Done()

	c.logger.Info("Starting worker", zap.Int("worker_id", id))

	for {
		select {
		case <-c.ctx.Done():
			c.logger.Info("Worker shutting down", zap.Int("worker_id", id))
			return

		case rawArticle, ok := <-articleChan:
			if !ok {
				c.logger.Info("Article channel closed", zap.Int("worker_id", id))
				return
			}

			c.processArticle(rawArticle)
		}
	}
}

// processArticle processes a single article
func (c *StreamConsumer) processArticle(raw *models.RawArticle) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c.logger.Debug("Processing article",
		zap.String("title", raw.Title),
		zap.String("source", raw.Source),
	)

	// Process the article
	processed, err := c.processor.Process(ctx, raw)
	if err != nil {
		c.logger.Error("Failed to process article",
			zap.Error(err),
			zap.String("title", raw.Title),
		)
		c.metrics.IncrementErrors()
		return
	}

	// Broadcast to WebSocket clients
	if c.wsHub != nil {
		message := &models.LiveFeedMessage{
			Type:      "article",
			Priority:  processed.Priority,
			Data:      processed,
			Timestamp: time.Now(),
		}
		c.wsHub.Broadcast(message)
	}

	c.logger.Info("Article processed and broadcasted",
		zap.String("id", processed.ID.Hex()),
		zap.String("title", processed.Title),
		zap.Int("ws_connections", c.wsHub.GetActiveConnections()),
	)
}
