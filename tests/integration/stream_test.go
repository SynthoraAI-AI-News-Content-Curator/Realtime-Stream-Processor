//go:build integration
// +build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/stream"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestRedisBrokerIntegration(t *testing.T) {
	logger, _ := zap.NewDevelopment()

	cfg := config.RedisConfig{
		URL:           "redis://localhost:6379",
		DB:            0,
		StreamName:    "test-articles",
		ConsumerGroup: "test-group",
		MaxLen:        1000,
	}

	broker, err := stream.NewRedisBroker(cfg, logger)
	require.NoError(t, err)
	defer broker.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("Publish and Consume", func(t *testing.T) {
		article := &models.RawArticle{
			Title:       "Test Article",
			Content:     "Test content",
			URL:         "https://example.com/test",
			Source:      "test-source",
			Priority:    "medium",
			PublishedAt: time.Now(),
			FetchedAt:   time.Now(),
		}

		// Publish article
		err := broker.Publish(ctx, article)
		assert.NoError(t, err)

		// Consume article
		articleChan, err := broker.Consume(ctx)
		require.NoError(t, err)

		select {
		case received := <-articleChan:
			assert.Equal(t, article.Title, received.Title)
			assert.Equal(t, article.URL, received.URL)
		case <-time.After(5 * time.Second):
			t.Fatal("Timeout waiting for article")
		}
	})

	t.Run("Health Check", func(t *testing.T) {
		err := broker.Health(ctx)
		assert.NoError(t, err)
	})
}
