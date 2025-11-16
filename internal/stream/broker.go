package stream

import (
	"context"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
)

// Broker defines the interface for message brokers
type Broker interface {
	// Publish publishes a raw article to the stream
	Publish(ctx context.Context, article *models.RawArticle) error

	// Consume consumes articles from the stream
	Consume(ctx context.Context) (<-chan *models.RawArticle, error)

	// Health checks the health of the broker connection
	Health(ctx context.Context) error

	// Close closes the broker connection
	Close() error
}
