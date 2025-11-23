package unit

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// MockWebSocketClient simulates a WebSocket client for testing
type MockWebSocketClient struct {
	ID              string
	Topics          map[string]bool
	SendChannel     chan *models.ProcessedArticle
	ClosedChannel   chan struct{}
	mu              sync.RWMutex
	messageReceived []*models.ProcessedArticle
}

func NewMockWebSocketClient(id string) *MockWebSocketClient {
	return &MockWebSocketClient{
		ID:              id,
		Topics:          make(map[string]bool),
		SendChannel:     make(chan *models.ProcessedArticle, 256),
		ClosedChannel:   make(chan struct{}),
		messageReceived: make([]*models.ProcessedArticle, 0),
	}
}

func (c *MockWebSocketClient) Subscribe(topic string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Topics[topic] = true
}

func (c *MockWebSocketClient) Unsubscribe(topic string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.Topics, topic)
}

func (c *MockWebSocketClient) IsSubscribed(topic string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Topics[topic]
}

func (c *MockWebSocketClient) Send(article *models.ProcessedArticle) bool {
	select {
	case c.SendChannel <- article:
		c.mu.Lock()
		c.messageReceived = append(c.messageReceived, article)
		c.mu.Unlock()
		return true
	case <-time.After(100 * time.Millisecond):
		return false
	}
}

func (c *MockWebSocketClient) Close() {
	close(c.ClosedChannel)
	close(c.SendChannel)
}

func (c *MockWebSocketClient) GetReceivedMessages() []*models.ProcessedArticle {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.messageReceived
}

// MockWebSocketHub simulates a WebSocket hub for testing
type MockWebSocketHub struct {
	clients    map[string]*MockWebSocketClient
	register   chan *MockWebSocketClient
	unregister chan *MockWebSocketClient
	broadcast  chan *models.ProcessedArticle
	mu         sync.RWMutex
	running    bool
	stopChan   chan struct{}
}

func NewMockWebSocketHub() *MockWebSocketHub {
	return &MockWebSocketHub{
		clients:    make(map[string]*MockWebSocketClient),
		register:   make(chan *MockWebSocketClient),
		unregister: make(chan *MockWebSocketClient),
		broadcast:  make(chan *models.ProcessedArticle),
		stopChan:   make(chan struct{}),
	}
}

func (h *MockWebSocketHub) Run(ctx context.Context) {
	h.mu.Lock()
	h.running = true
	h.mu.Unlock()

	for {
		select {
		case client := <-h.register:
			h.mu.Lock()
			h.clients[client.ID] = client
			h.mu.Unlock()

		case client := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[client.ID]; ok {
				delete(h.clients, client.ID)
				client.Close()
			}
			h.mu.Unlock()

		case article := <-h.broadcast:
			h.mu.RLock()
			for _, client := range h.clients {
				// Check if client is subscribed to any of the article's topics
				for _, topic := range article.Topics {
					if client.IsSubscribed(topic) {
						client.Send(article)
						break
					}
				}
			}
			h.mu.RUnlock()

		case <-h.stopChan:
			h.mu.Lock()
			h.running = false
			h.mu.Unlock()
			return

		case <-ctx.Done():
			h.mu.Lock()
			h.running = false
			h.mu.Unlock()
			return
		}
	}
}

func (h *MockWebSocketHub) Register(client *MockWebSocketClient) {
	h.register <- client
	time.Sleep(10 * time.Millisecond) // Allow time for registration
}

func (h *MockWebSocketHub) Unregister(client *MockWebSocketClient) {
	h.unregister <- client
	time.Sleep(10 * time.Millisecond) // Allow time for unregistration
}

func (h *MockWebSocketHub) Broadcast(article *models.ProcessedArticle) {
	h.broadcast <- article
	time.Sleep(10 * time.Millisecond) // Allow time for broadcast
}

func (h *MockWebSocketHub) Stop() {
	close(h.stopChan)
}

func (h *MockWebSocketHub) GetClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

func (h *MockWebSocketHub) GetClient(id string) *MockWebSocketClient {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.clients[id]
}

func TestWebSocketClientRegistration(t *testing.T) {
	hub := NewMockWebSocketHub()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go hub.Run(ctx)
	defer hub.Stop()

	t.Run("Single client registration", func(t *testing.T) {
		client := NewMockWebSocketClient("client1")
		hub.Register(client)

		assert.Equal(t, 1, hub.GetClientCount())
		assert.NotNil(t, hub.GetClient("client1"))
	})

	t.Run("Multiple client registration", func(t *testing.T) {
		client2 := NewMockWebSocketClient("client2")
		client3 := NewMockWebSocketClient("client3")

		hub.Register(client2)
		hub.Register(client3)

		assert.Equal(t, 3, hub.GetClientCount())
	})

	t.Run("Client unregistration", func(t *testing.T) {
		client := hub.GetClient("client1")
		hub.Unregister(client)

		assert.Equal(t, 2, hub.GetClientCount())
		assert.Nil(t, hub.GetClient("client1"))
	})
}

func TestWebSocketTopicSubscription(t *testing.T) {
	client := NewMockWebSocketClient("test-client")

	t.Run("Subscribe to single topic", func(t *testing.T) {
		client.Subscribe("politics")
		assert.True(t, client.IsSubscribed("politics"))
	})

	t.Run("Subscribe to multiple topics", func(t *testing.T) {
		client.Subscribe("economy")
		client.Subscribe("technology")

		assert.True(t, client.IsSubscribed("politics"))
		assert.True(t, client.IsSubscribed("economy"))
		assert.True(t, client.IsSubscribed("technology"))
	})

	t.Run("Unsubscribe from topic", func(t *testing.T) {
		client.Unsubscribe("economy")
		assert.False(t, client.IsSubscribed("economy"))
		assert.True(t, client.IsSubscribed("politics"))
	})

	t.Run("Check non-subscribed topic", func(t *testing.T) {
		assert.False(t, client.IsSubscribed("sports"))
	})
}

func TestWebSocketBroadcast(t *testing.T) {
	hub := NewMockWebSocketHub()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go hub.Run(ctx)
	defer hub.Stop()

	client1 := NewMockWebSocketClient("client1")
	client2 := NewMockWebSocketClient("client2")
	client3 := NewMockWebSocketClient("client3")

	client1.Subscribe("politics")
	client2.Subscribe("economy")
	client3.Subscribe("politics")
	client3.Subscribe("economy")

	hub.Register(client1)
	hub.Register(client2)
	hub.Register(client3)

	t.Run("Broadcast to specific topic", func(t *testing.T) {
		article := &models.ProcessedArticle{
			ID:      primitive.NewObjectID(),
			Title:   "Political News",
			Topics:  []string{"politics"},
		}

		hub.Broadcast(article)
		time.Sleep(100 * time.Millisecond)

		// Client1 and Client3 should receive (subscribed to politics)
		assert.Equal(t, 1, len(client1.GetReceivedMessages()))
		assert.Equal(t, 1, len(client3.GetReceivedMessages()))
		// Client2 should not receive (not subscribed to politics)
		assert.Equal(t, 0, len(client2.GetReceivedMessages()))
	})

	t.Run("Broadcast to multiple topics", func(t *testing.T) {
		article := &models.ProcessedArticle{
			ID:      primitive.NewObjectID(),
			Title:   "Economic and Political Update",
			Topics:  []string{"economy", "politics"},
		}

		hub.Broadcast(article)
		time.Sleep(100 * time.Millisecond)

		// All clients should receive this message
		assert.GreaterOrEqual(t, len(client1.GetReceivedMessages()), 1)
		assert.GreaterOrEqual(t, len(client2.GetReceivedMessages()), 1)
		assert.GreaterOrEqual(t, len(client3.GetReceivedMessages()), 1)
	})
}

func TestWebSocketClientSendBuffering(t *testing.T) {
	client := NewMockWebSocketClient("buffer-test")

	t.Run("Send within buffer capacity", func(t *testing.T) {
		article := &models.ProcessedArticle{
			ID:    primitive.NewObjectID(),
			Title: "Test Article",
		}

		success := client.Send(article)
		assert.True(t, success)
	})

	t.Run("Fill buffer completely", func(t *testing.T) {
		// Send 256 messages (buffer capacity)
		for i := 0; i < 256; i++ {
			article := &models.ProcessedArticle{
				ID:    primitive.NewObjectID(),
				Title: "Buffered Article",
			}
			client.Send(article)
		}

		// Buffer should be full
		assert.Equal(t, 256, len(client.SendChannel))
	})
}

func BenchmarkWebSocketBroadcast(b *testing.B) {
	hub := NewMockWebSocketHub()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go hub.Run(ctx)
	defer hub.Stop()

	// Create 100 clients
	for i := 0; i < 100; i++ {
		client := NewMockWebSocketClient(fmt.Sprintf("client%d", i))
		client.Subscribe("politics")
		hub.Register(client)
	}

	article := &models.ProcessedArticle{
		ID:      primitive.NewObjectID(),
		Title:   "Benchmark Article",
		Topics:  []string{"politics"},
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hub.Broadcast(article)
	}
}

func BenchmarkWebSocketClientSend(b *testing.B) {
	client := NewMockWebSocketClient("bench-client")
	article := &models.ProcessedArticle{
		ID:    primitive.NewObjectID(),
		Title: "Benchmark Article",
	}

	// Drain the channel in the background
	go func() {
		for range client.SendChannel {
		}
	}()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		client.Send(article)
	}
}
