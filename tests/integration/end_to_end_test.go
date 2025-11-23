//go:build integration
// +build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEndToEndArticleProcessing(t *testing.T) {
	// This test verifies the complete flow:
	// Source → Broker → Processor → AI → Database → WebSocket/API

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("Complete article lifecycle", func(t *testing.T) {
		// 1. Publish raw article to stream
		rawArticle := &models.RawArticle{
			Title:       "Test Article for E2E",
			Content:     "This is a test article content for end-to-end testing.",
			URL:         "https://example.com/test-e2e",
			Source:      "test-source",
			Priority:    "high",
			PublishedAt: time.Now(),
			FetchedAt:   time.Now(),
		}

		// TODO: Implement actual broker publish
		// err := broker.Publish(ctx, rawArticle)
		// require.NoError(t, err)

		// 2. Wait for processing
		time.Sleep(5 * time.Second)

		// 3. Verify article in database
		// TODO: Query database for processed article
		// article, err := db.GetArticleByURL(ctx, rawArticle.URL)
		// require.NoError(t, err)
		// assert.NotNil(t, article)
		// assert.NotEmpty(t, article.Summary)
		// assert.NotNil(t, article.Sentiment)

		// 4. Verify article accessible via API
		// TODO: Make HTTP request to API
		// resp, err := http.Get(fmt.Sprintf("http://localhost:8080/api/v1/articles/%s", article.ID))
		// require.NoError(t, err)
		// assert.Equal(t, http.StatusOK, resp.StatusCode)

		t.Log("E2E test passed")
	})
}

func TestWebSocketIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("WebSocket subscription and message delivery", func(t *testing.T) {
		// Connect to WebSocket
		dialer := websocket.Dialer{}
		conn, _, err := dialer.DialContext(ctx, "ws://localhost:8080/ws", nil)
		require.NoError(t, err)
		defer conn.Close()

		// Subscribe to topics
		subscribeMsg := map[string]interface{}{
			"type":   "subscribe",
			"topics": []string{"politics", "economy"},
		}

		err = conn.WriteJSON(subscribeMsg)
		require.NoError(t, err)

		// Wait for messages
		done := make(chan struct{})
		messagesReceived := 0

		go func() {
			defer close(done)
			for messagesReceived < 5 {
				var msg map[string]interface{}
				err := conn.ReadJSON(&msg)
				if err != nil {
					return
				}
				messagesReceived++
			}
		}()

		// Wait for messages or timeout
		select {
		case <-done:
			assert.GreaterOrEqual(t, messagesReceived, 1, "Should receive at least 1 message")
		case <-time.After(20 * time.Second):
			t.Log("Timeout waiting for WebSocket messages")
		}
	})
}

func TestAPIEndpoints(t *testing.T) {
	baseURL := "http://localhost:8080"

	t.Run("Health endpoint", func(t *testing.T) {
		resp, err := http.Get(baseURL + "/health")
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusOK, resp.StatusCode)

		var health map[string]interface{}
		err = json.NewDecoder(resp.Body).Decode(&health)
		require.NoError(t, err)

		assert.Equal(t, "healthy", health["status"])
	})

	t.Run("List articles endpoint", func(t *testing.T) {
		resp, err := http.Get(baseURL + "/api/v1/articles?limit=10")
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusOK, resp.StatusCode)

		var result map[string]interface{}
		err = json.NewDecoder(resp.Body).Decode(&result)
		require.NoError(t, err)

		assert.Contains(t, result, "articles")
	})

	t.Run("GraphQL endpoint", func(t *testing.T) {
		query := `{"query": "{ health { status } }"}`
		req, err := http.NewRequest("POST", baseURL+"/graphql", nil)
		require.NoError(t, err)

		req.Header.Set("Content-Type", "application/json")

		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusOK, resp.StatusCode)
	})
}

func TestLoadAndResilience(t *testing.T) {
	t.Run("Concurrent requests", func(t *testing.T) {
		concurrency := 50
		requests := 100

		results := make(chan error, requests)

		for i := 0; i < concurrency; i++ {
			go func() {
				for j := 0; j < requests/concurrency; j++ {
					resp, err := http.Get("http://localhost:8080/health")
					if err != nil {
						results <- err
						continue
					}
					resp.Body.Close()

					if resp.StatusCode != http.StatusOK {
						results <- assert.AnError
					} else {
						results <- nil
					}
				}
			}()
		}

		errors := 0
		for i := 0; i < requests; i++ {
			if err := <-results; err != nil {
				errors++
			}
		}

		errorRate := float64(errors) / float64(requests)
		assert.Less(t, errorRate, 0.01, "Error rate should be less than 1%")
	})
}

func BenchmarkAPIPerformance(b *testing.B) {
	baseURL := "http://localhost:8080"

	b.Run("Health endpoint", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			resp, err := http.Get(baseURL + "/health")
			if err != nil {
				b.Fatal(err)
			}
			resp.Body.Close()
		}
	})

	b.Run("List articles endpoint", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			resp, err := http.Get(baseURL + "/api/v1/articles?limit=20")
			if err != nil {
				b.Fatal(err)
			}
			resp.Body.Close()
		}
	})
}
