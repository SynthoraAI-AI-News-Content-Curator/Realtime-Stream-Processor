package sources

import (
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/config"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/stream"
	"go.uber.org/zap"
)

// Manager manages data sources
type Manager struct {
	config *config.Config
	broker stream.Broker
	logger *zap.Logger
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewManager creates a new sources manager
func NewManager(cfg *config.Config, broker stream.Broker, logger *zap.Logger) *Manager {
	return &Manager{
		config: cfg,
		broker: broker,
		logger: logger,
	}
}

// Start starts polling all configured sources
func (m *Manager) Start(ctx context.Context) {
	ctx, m.cancel = context.WithCancel(ctx)

	// Start RSS feed pollers
	for _, rss := range m.config.Sources.RSS {
		m.wg.Add(1)
		go m.pollRSSFeed(ctx, rss)
	}

	// Start API pollers
	for _, api := range m.config.Sources.APIs {
		m.wg.Add(1)
		go m.pollAPI(ctx, api)
	}

	m.logger.Info("Sources manager started",
		zap.Int("rss_feeds", len(m.config.Sources.RSS)),
		zap.Int("api_endpoints", len(m.config.Sources.APIs)),
	)
}

// Stop stops all source pollers
func (m *Manager) Stop() {
	if m.cancel != nil {
		m.cancel()
	}
	m.wg.Wait()
	m.logger.Info("Sources manager stopped")
}

// pollRSSFeed polls an RSS feed
func (m *Manager) pollRSSFeed(ctx context.Context, source config.RSSSource) {
	defer m.wg.Done()

	ticker := time.NewTicker(source.PollInterval)
	defer ticker.Stop()

	// Initial fetch
	m.fetchRSSFeed(ctx, source)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.fetchRSSFeed(ctx, source)
		}
	}
}

// fetchRSSFeed fetches articles from an RSS feed
func (m *Manager) fetchRSSFeed(ctx context.Context, source config.RSSSource) {
	m.logger.Debug("Fetching RSS feed", zap.String("url", source.URL))

	client := &http.Client{Timeout: 30 * time.Second}
	req, err := http.NewRequestWithContext(ctx, "GET", source.URL, nil)
	if err != nil {
		m.logger.Error("Failed to create RSS request", zap.Error(err))
		return
	}

	resp, err := client.Do(req)
	if err != nil {
		m.logger.Error("Failed to fetch RSS feed", zap.Error(err), zap.String("url", source.URL))
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		m.logger.Error("RSS feed returned non-200 status",
			zap.Int("status", resp.StatusCode),
			zap.String("url", source.URL),
		)
		return
	}

	// Parse RSS feed
	var feed RSSFeed
	if err := xml.NewDecoder(resp.Body).Decode(&feed); err != nil {
		m.logger.Error("Failed to parse RSS feed", zap.Error(err))
		return
	}

	// Process items
	for _, item := range feed.Channel.Items {
		if item.Title == "" || item.Link == "" {
			continue
		}

		article := &models.RawArticle{
			Title:       item.Title,
			Content:     item.Description,
			URL:         item.Link,
			Source:      source.Name,
			Author:      item.Author,
			PublishedAt: parseRSSDate(item.PubDate),
			Priority:    "medium",
			FetchedAt:   time.Now(),
		}

		// Publish to broker
		if err := m.broker.Publish(ctx, article); err != nil {
			m.logger.Error("Failed to publish article", zap.Error(err))
		}
	}

	m.logger.Info("RSS feed processed",
		zap.String("source", source.Name),
		zap.Int("articles", len(feed.Channel.Items)),
	)
}

// pollAPI polls an API endpoint
func (m *Manager) pollAPI(ctx context.Context, source config.APISource) {
	defer m.wg.Done()

	ticker := time.NewTicker(source.PollInterval)
	defer ticker.Stop()

	// Initial fetch
	m.fetchAPI(ctx, source)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.fetchAPI(ctx, source)
		}
	}
}

// fetchAPI fetches articles from an API endpoint
func (m *Manager) fetchAPI(ctx context.Context, source config.APISource) {
	m.logger.Debug("Fetching from API", zap.String("url", source.URL))

	client := &http.Client{Timeout: 30 * time.Second}
	req, err := http.NewRequestWithContext(ctx, "GET", source.URL, nil)
	if err != nil {
		m.logger.Error("Failed to create API request", zap.Error(err))
		return
	}

	// Add headers
	for key, value := range source.Headers {
		req.Header.Set(key, value)
	}

	resp, err := client.Do(req)
	if err != nil {
		m.logger.Error("Failed to fetch API", zap.Error(err), zap.String("url", source.URL))
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		m.logger.Error("API returned non-200 status",
			zap.Int("status", resp.StatusCode),
			zap.String("url", source.URL),
		)
		return
	}

	// Read response
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		m.logger.Error("Failed to read API response", zap.Error(err))
		return
	}

	// Parse and process (implementation depends on API format)
	m.logger.Info("API endpoint processed",
		zap.String("source", source.Name),
		zap.Int("response_size", len(body)),
	)
}

// RSS feed structures
type RSSFeed struct {
	XMLName xml.Name   `xml:"rss"`
	Channel RSSChannel `xml:"channel"`
}

type RSSChannel struct {
	Title       string    `xml:"title"`
	Link        string    `xml:"link"`
	Description string    `xml:"description"`
	Items       []RSSItem `xml:"item"`
}

type RSSItem struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	Description string `xml:"description"`
	PubDate     string `xml:"pubDate"`
	Author      string `xml:"author"`
	GUID        string `xml:"guid"`
}

// parseRSSDate parses RSS date formats
func parseRSSDate(dateStr string) time.Time {
	formats := []string{
		time.RFC1123Z,
		time.RFC1123,
		time.RFC3339,
		"2006-01-02T15:04:05Z07:00",
		"2006-01-02 15:04:05",
	}

	for _, format := range formats {
		if t, err := time.Parse(format, dateStr); err == nil {
			return t
		}
	}

	return time.Now()
}
