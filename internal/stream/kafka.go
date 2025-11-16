package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/config"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

// KafkaBroker implements the Broker interface using Apache Kafka
type KafkaBroker struct {
	writer *kafka.Writer
	reader *kafka.Reader
	config config.KafkaConfig
	logger *zap.Logger
}

// NewKafkaBroker creates a new Kafka broker
func NewKafkaBroker(cfg config.KafkaConfig, logger *zap.Logger) (*KafkaBroker, error) {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.TopicRaw,
		Balancer:     &kafka.Hash{},
		BatchSize:    cfg.BatchSize,
		BatchTimeout: cfg.BatchTimeout,
		Compression:  kafka.Snappy,
		RequiredAcks: kafka.RequireOne,
		Async:        false,
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		GroupID:        cfg.GroupID,
		Topic:          cfg.TopicRaw,
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: time.Second,
		SessionTimeout: cfg.SessionTimeout,
		StartOffset:    kafka.LastOffset,
	})

	broker := &KafkaBroker{
		writer: writer,
		reader: reader,
		config: cfg,
		logger: logger,
	}

	logger.Info("Connected to Kafka",
		zap.Strings("brokers", cfg.Brokers),
		zap.String("topic", cfg.TopicRaw),
	)

	return broker, nil
}

// Publish publishes a raw article to Kafka
func (k *KafkaBroker) Publish(ctx context.Context, article *models.RawArticle) error {
	data, err := json.Marshal(article)
	if err != nil {
		return fmt.Errorf("failed to marshal article: %w", err)
	}

	// Determine topic based on priority
	topic := k.config.TopicRaw
	if article.Priority == "high" || article.Priority == "urgent" {
		topic = k.config.TopicUrgent
	}

	message := kafka.Message{
		Key:   []byte(article.URL),
		Value: data,
		Headers: []kafka.Header{
			{Key: "source", Value: []byte(article.Source)},
			{Key: "priority", Value: []byte(article.Priority)},
			{Key: "timestamp", Value: []byte(time.Now().Format(time.RFC3339))},
		},
	}

	if err := k.writer.WriteMessages(ctx, message); err != nil {
		return fmt.Errorf("failed to publish to Kafka: %w", err)
	}

	k.logger.Debug("Published article to Kafka",
		zap.String("topic", topic),
		zap.String("title", article.Title),
		zap.String("source", article.Source),
	)

	return nil
}

// Consume consumes articles from Kafka
func (k *KafkaBroker) Consume(ctx context.Context) (<-chan *models.RawArticle, error) {
	articleChan := make(chan *models.RawArticle, 100)

	go func() {
		defer close(articleChan)

		for {
			select {
			case <-ctx.Done():
				k.logger.Info("Kafka consumer shutting down")
				return
			default:
				message, err := k.reader.FetchMessage(ctx)
				if err != nil {
					k.logger.Error("Error reading from Kafka", zap.Error(err))
					time.Sleep(time.Second)
					continue
				}

				var article models.RawArticle
				if err := json.Unmarshal(message.Value, &article); err != nil {
					k.logger.Error("Failed to unmarshal article", zap.Error(err))
					k.reader.CommitMessages(ctx, message)
					continue
				}

				select {
				case articleChan <- &article:
					if err := k.reader.CommitMessages(ctx, message); err != nil {
						k.logger.Error("Failed to commit message", zap.Error(err))
					}
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return articleChan, nil
}

// Health checks the health of the Kafka connection
func (k *KafkaBroker) Health(ctx context.Context) error {
	conn, err := kafka.DialContext(ctx, "tcp", k.config.Brokers[0])
	if err != nil {
		return err
	}
	defer conn.Close()

	_, err = conn.Brokers()
	return err
}

// Close closes the Kafka connections
func (k *KafkaBroker) Close() error {
	if err := k.writer.Close(); err != nil {
		k.logger.Error("Error closing Kafka writer", zap.Error(err))
	}

	if err := k.reader.Close(); err != nil {
		k.logger.Error("Error closing Kafka reader", zap.Error(err))
	}

	return nil
}
