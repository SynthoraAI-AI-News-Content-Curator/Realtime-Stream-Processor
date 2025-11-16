package models

import (
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// RawArticle represents an incoming article from external sources
type RawArticle struct {
	Title       string            `json:"title"`
	Content     string            `json:"content"`
	URL         string            `json:"url"`
	Source      string            `json:"source"`
	Author      string            `json:"author,omitempty"`
	PublishedAt time.Time         `json:"published_at"`
	Priority    string            `json:"priority"` // low, medium, high, urgent
	Metadata    map[string]string `json:"metadata,omitempty"`
	FetchedAt   time.Time         `json:"fetched_at"`
}

// ProcessedArticle represents an article after AI processing
type ProcessedArticle struct {
	ID               primitive.ObjectID `json:"id" bson:"_id,omitempty"`
	Title            string             `json:"title" bson:"title"`
	Content          string             `json:"content" bson:"content"`
	Summary          string             `json:"summary" bson:"summary"`
	URL              string             `json:"url" bson:"url"`
	Source           string             `json:"source" bson:"source"`
	Author           string             `json:"author,omitempty" bson:"author,omitempty"`
	Topics           []string           `json:"topics" bson:"topics"`
	Sentiment        *Sentiment         `json:"sentiment" bson:"sentiment"`
	Priority         string             `json:"priority" bson:"priority"`
	IsBreakingNews   bool               `json:"is_breaking_news" bson:"is_breaking_news"`
	PublishedAt      time.Time          `json:"published_at" bson:"published_at"`
	ProcessedAt      time.Time          `json:"processed_at" bson:"processed_at"`
	FetchedAt        time.Time          `json:"fetched_at" bson:"fetched_at"`
	Metadata         map[string]string  `json:"metadata,omitempty" bson:"metadata,omitempty"`
	ProcessingTimeMs int64              `json:"processing_time_ms" bson:"processing_time_ms"`
	Version          string             `json:"version" bson:"version"`
}

// Sentiment represents the sentiment analysis result
type Sentiment struct {
	Score       float64 `json:"score" bson:"score"`             // -1.0 to 1.0
	Label       string  `json:"label" bson:"label"`             // positive, negative, neutral
	Confidence  float64 `json:"confidence" bson:"confidence"`   // 0.0 to 1.0
	Subjectivity float64 `json:"subjectivity" bson:"subjectivity"` // 0.0 to 1.0
}

// LiveFeedMessage represents a real-time update sent via WebSocket
type LiveFeedMessage struct {
	Type     string            `json:"type"` // article, alert, update
	Priority string            `json:"priority"`
	Data     *ProcessedArticle `json:"data"`
	Timestamp time.Time         `json:"timestamp"`
}

// ArticleFilter represents filtering criteria for articles
type ArticleFilter struct {
	Topics       []string
	Sources      []string
	Priority     string
	FromDate     time.Time
	ToDate       time.Time
	Limit        int
	Offset       int
	IncludeSummary bool
}

// HealthStatus represents the health status of the service
type HealthStatus struct {
	Status    string            `json:"status"`
	Timestamp time.Time         `json:"timestamp"`
	Uptime    string            `json:"uptime"`
	Version   string            `json:"version"`
	Checks    map[string]string `json:"checks"`
}

// MetricsSnapshot represents a snapshot of system metrics
type MetricsSnapshot struct {
	ArticlesProcessed     int64     `json:"articles_processed"`
	ArticlesPerSecond     float64   `json:"articles_per_second"`
	AverageProcessingTime int64     `json:"average_processing_time_ms"`
	ActiveWebSockets      int       `json:"active_websockets"`
	QueueDepth            int64     `json:"queue_depth"`
	ErrorRate             float64   `json:"error_rate"`
	Timestamp             time.Time `json:"timestamp"`
}

// WebSocketSubscription represents a WebSocket subscription
type WebSocketSubscription struct {
	Topics   []string `json:"topics"`
	Sources  []string `json:"sources,omitempty"`
	Priority string   `json:"priority,omitempty"`
}

// WebSocketMessage represents a WebSocket message
type WebSocketMessage struct {
	Action string                 `json:"action"` // subscribe, unsubscribe, ping
	Data   map[string]interface{} `json:"data,omitempty"`
	Topics []string               `json:"topics,omitempty"`
}
