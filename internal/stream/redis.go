package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/config"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/go-redis/redis/v8"
	"go.uber.org/zap"
)

// RedisBroker implements the Broker interface using Redis Streams
type RedisBroker struct {
	client        *redis.Client
	config        config.RedisConfig
	logger        *zap.Logger
	streamName    string
	consumerGroup string
}

// NewRedisBroker creates a new Redis broker
func NewRedisBroker(cfg config.RedisConfig, logger *zap.Logger) (*RedisBroker, error) {
	opts, err := redis.ParseURL(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("invalid Redis URL: %w", err)
	}

	if cfg.Password != "" {
		opts.Password = cfg.Password
	}
	opts.DB = cfg.DB

	client := redis.NewClient(opts)

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	broker := &RedisBroker{
		client:        client,
		config:        cfg,
		logger:        logger,
		streamName:    cfg.StreamName,
		consumerGroup: cfg.ConsumerGroup,
	}

	// Create consumer group if it doesn't exist
	if err := broker.createConsumerGroup(); err != nil {
		logger.Warn("Failed to create consumer group (may already exist)", zap.Error(err))
	}

	logger.Info("Connected to Redis",
		zap.String("url", cfg.URL),
		zap.String("stream", cfg.StreamName),
	)

	return broker, nil
}

// Publish publishes a raw article to the stream
func (r *RedisBroker) Publish(ctx context.Context, article *models.RawArticle) error {
	data, err := json.Marshal(article)
	if err != nil {
		return fmt.Errorf("failed to marshal article: %w", err)
	}

	args := &redis.XAddArgs{
		Stream: r.streamName,
		MaxLen: r.config.MaxLen,
		Approx: true,
		Values: map[string]interface{}{
			"data":      string(data),
			"timestamp": time.Now().Unix(),
			"priority":  article.Priority,
			"source":    article.Source,
		},
	}

	id, err := r.client.XAdd(ctx, args).Result()
	if err != nil {
		return fmt.Errorf("failed to publish to Redis stream: %w", err)
	}

	r.logger.Debug("Published article to Redis stream",
		zap.String("stream_id", id),
		zap.String("title", article.Title),
		zap.String("source", article.Source),
	)

	return nil
}

// Consume consumes articles from the stream
func (r *RedisBroker) Consume(ctx context.Context) (<-chan *models.RawArticle, error) {
	articleChan := make(chan *models.RawArticle, 100)

	go func() {
		defer close(articleChan)

		consumerName := fmt.Sprintf("consumer-%d", time.Now().UnixNano())

		for {
			select {
			case <-ctx.Done():
				r.logger.Info("Redis consumer shutting down")
				return
			default:
				streams, err := r.client.XReadGroup(ctx, &redis.XReadGroupArgs{
					Group:    r.consumerGroup,
					Consumer: consumerName,
					Streams:  []string{r.streamName, ">"},
					Count:    10,
					Block:    time.Second,
				}).Result()

				if err != nil {
					if err == redis.Nil {
						continue
					}
					r.logger.Error("Error reading from Redis stream", zap.Error(err))
					time.Sleep(time.Second)
					continue
				}

				for _, stream := range streams {
					for _, message := range stream.Messages {
						article, err := r.parseMessage(message)
						if err != nil {
							r.logger.Error("Failed to parse message", zap.Error(err))
							// Acknowledge failed message to avoid blocking
							r.client.XAck(ctx, r.streamName, r.consumerGroup, message.ID)
							continue
						}

						select {
						case articleChan <- article:
							// Acknowledge successful processing
							r.client.XAck(ctx, r.streamName, r.consumerGroup, message.ID)
						case <-ctx.Done():
							return
						}
					}
				}
			}
		}
	}()

	return articleChan, nil
}

// createConsumerGroup creates a consumer group for the stream
func (r *RedisBroker) createConsumerGroup() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	return r.client.XGroupCreateMkStream(ctx, r.streamName, r.consumerGroup, "0").Err()
}

// parseMessage parses a Redis stream message into a RawArticle
func (r *RedisBroker) parseMessage(message redis.XMessage) (*models.RawArticle, error) {
	dataStr, ok := message.Values["data"].(string)
	if !ok {
		return nil, fmt.Errorf("invalid message format: missing data field")
	}

	var article models.RawArticle
	if err := json.Unmarshal([]byte(dataStr), &article); err != nil {
		return nil, fmt.Errorf("failed to unmarshal article: %w", err)
	}

	return &article, nil
}

// Health checks the health of the Redis connection
func (r *RedisBroker) Health(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

// Close closes the Redis connection
func (r *RedisBroker) Close() error {
	return r.client.Close()
}
