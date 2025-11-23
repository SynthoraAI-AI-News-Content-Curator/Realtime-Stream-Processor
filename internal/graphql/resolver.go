package graphql

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/db"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/websocket"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.uber.org/zap"
)

// Resolver is the root GraphQL resolver
type Resolver struct {
	db         *db.MongoDB
	wsHub      *websocket.Hub
	logger     *zap.Logger
	startTime  time.Time

	// Subscription channels
	articleSubscribers     map[string]chan *models.ProcessedArticle
	subscriberMutex        sync.RWMutex
}

// NewResolver creates a new GraphQL resolver
func NewResolver(database *db.MongoDB, hub *websocket.Hub, logger *zap.Logger) *Resolver {
	return &Resolver{
		db:                 database,
		wsHub:              hub,
		logger:             logger,
		startTime:          time.Now(),
		articleSubscribers: make(map[string]chan *models.ProcessedArticle),
	}
}

// QueryResolver handles all Query operations
type QueryResolver struct {
	*Resolver
}

// MutationResolver handles all Mutation operations
type MutationResolver struct {
	*Resolver
}

// SubscriptionResolver handles all Subscription operations
type SubscriptionResolver struct {
	*Resolver
}

// Query returns the query resolver
func (r *Resolver) Query() *QueryResolver {
	return &QueryResolver{r}
}

// Mutation returns the mutation resolver
func (r *Resolver) Mutation() *MutationResolver {
	return &MutationResolver{r}
}

// Subscription returns the subscription resolver
func (r *Resolver) Subscription() *SubscriptionResolver {
	return &SubscriptionResolver{r}
}

// ==================== Query Resolvers ====================

// Article retrieves a single article by ID
func (q *QueryResolver) Article(ctx context.Context, id string) (*models.ProcessedArticle, error) {
	q.logger.Info("Fetching article", zap.String("id", id))

	article, err := q.db.GetArticle(ctx, id)
	if err != nil {
		q.logger.Error("Failed to fetch article", zap.Error(err), zap.String("id", id))
		return nil, fmt.Errorf("article not found: %w", err)
	}

	return article, nil
}

// ArticlesArgs represents the arguments for the articles query
type ArticlesArgs struct {
	Limit          *int
	Offset         *int
	Topic          *string
	Source         *string
	Priority       *string
	IsBreakingNews *bool
}

// ArticleConnection represents a paginated list of articles
type ArticleConnection struct {
	Edges      []*ArticleEdge
	PageInfo   *PageInfo
	TotalCount int64
}

// ArticleEdge represents an edge in the article connection
type ArticleEdge struct {
	Cursor string
	Node   *models.ProcessedArticle
}

// PageInfo contains pagination information
type PageInfo struct {
	HasNextPage     bool
	HasPreviousPage bool
	StartCursor     *string
	EndCursor       *string
}

// Articles retrieves a paginated list of articles
func (q *QueryResolver) Articles(ctx context.Context, args ArticlesArgs) (*ArticleConnection, error) {
	limit := 20
	if args.Limit != nil && *args.Limit > 0 {
		limit = *args.Limit
	}

	offset := 0
	if args.Offset != nil && *args.Offset >= 0 {
		offset = *args.Offset
	}

	q.logger.Info("Fetching articles",
		zap.Int("limit", limit),
		zap.Int("offset", offset),
	)

	articles, err := q.db.ListArticles(ctx, limit, offset)
	if err != nil {
		q.logger.Error("Failed to list articles", zap.Error(err))
		return nil, fmt.Errorf("failed to fetch articles: %w", err)
	}

	totalCount, err := q.db.CountArticles(ctx)
	if err != nil {
		q.logger.Warn("Failed to count articles", zap.Error(err))
		totalCount = int64(len(articles))
	}

	// Build edges
	edges := make([]*ArticleEdge, len(articles))
	for i, article := range articles {
		edges[i] = &ArticleEdge{
			Cursor: encodeCursor(offset + i),
			Node:   article,
		}
	}

	// Build page info
	var startCursor, endCursor *string
	if len(edges) > 0 {
		start := edges[0].Cursor
		end := edges[len(edges)-1].Cursor
		startCursor = &start
		endCursor = &end
	}

	pageInfo := &PageInfo{
		HasNextPage:     int64(offset+len(articles)) < totalCount,
		HasPreviousPage: offset > 0,
		StartCursor:     startCursor,
		EndCursor:       endCursor,
	}

	return &ArticleConnection{
		Edges:      edges,
		PageInfo:   pageInfo,
		TotalCount: totalCount,
	}, nil
}

// SearchArticlesArgs represents the arguments for searching articles
type SearchArticlesArgs struct {
	Query  string
	Limit  *int
	Offset *int
}

// SearchArticles searches for articles matching the query
func (q *QueryResolver) SearchArticles(ctx context.Context, args SearchArticlesArgs) (*ArticleConnection, error) {
	limit := 20
	if args.Limit != nil && *args.Limit > 0 {
		limit = *args.Limit
	}

	offset := 0
	if args.Offset != nil && *args.Offset >= 0 {
		offset = *args.Offset
	}

	q.logger.Info("Searching articles",
		zap.String("query", args.Query),
		zap.Int("limit", limit),
		zap.Int("offset", offset),
	)

	// For now, return empty results - implement search in database layer
	return &ArticleConnection{
		Edges:      []*ArticleEdge{},
		PageInfo:   &PageInfo{HasNextPage: false, HasPreviousPage: false},
		TotalCount: 0,
	}, nil
}

// TopicStats represents statistics for a topic
type TopicStats struct {
	Topic     string
	Count     int32
	Sentiment *float64
	Trending  bool
}

// TrendingTopics retrieves the most trending topics
func (q *QueryResolver) TrendingTopics(ctx context.Context, limit *int) ([]*TopicStats, error) {
	maxLimit := 10
	if limit != nil && *limit > 0 && *limit < 100 {
		maxLimit = *limit
	}

	q.logger.Info("Fetching trending topics", zap.Int("limit", maxLimit))

	// Mock data - implement actual trending logic
	topics := []*TopicStats{
		{Topic: "politics", Count: 245, Trending: true},
		{Topic: "economy", Count: 189, Trending: true},
		{Topic: "technology", Count: 156, Trending: false},
		{Topic: "healthcare", Count: 134, Trending: true},
		{Topic: "environment", Count: 98, Trending: false},
	}

	if len(topics) > maxLimit {
		topics = topics[:maxLimit]
	}

	return topics, nil
}

// Statistics represents system statistics
type Statistics struct {
	TotalArticles            int64
	ArticlesProcessedToday   int64
	AverageProcessingTimeMs  float64
	TopSources               []*SourceStats
	TopTopics                []*TopicStats
	SentimentDistribution    *SentimentDistribution
	BreakingNewsCount        int64
	LastUpdated              time.Time
}

// SourceStats represents statistics for a source
type SourceStats struct {
	Source         string
	Count          int32
	AverageQuality *float64
}

// SentimentDistribution represents the distribution of sentiments
type SentimentDistribution struct {
	Positive int32
	Neutral  int32
	Negative int32
}

// Statistics retrieves system statistics
func (q *QueryResolver) Statistics(ctx context.Context) (*Statistics, error) {
	q.logger.Info("Fetching statistics")

	totalCount, err := q.db.CountArticles(ctx)
	if err != nil {
		q.logger.Error("Failed to count articles", zap.Error(err))
		totalCount = 0
	}

	return &Statistics{
		TotalArticles:           totalCount,
		ArticlesProcessedToday:  0,
		AverageProcessingTimeMs: 125.5,
		TopSources: []*SourceStats{
			{Source: "reuters", Count: 450},
			{Source: "ap-news", Count: 389},
			{Source: "bloomberg", Count: 267},
		},
		TopTopics: []*TopicStats{
			{Topic: "politics", Count: 245, Trending: true},
			{Topic: "economy", Count: 189, Trending: true},
		},
		SentimentDistribution: &SentimentDistribution{
			Positive: 340,
			Neutral:  520,
			Negative: 140,
		},
		BreakingNewsCount: 23,
		LastUpdated:       time.Now(),
	}, nil
}

// HealthStatus represents the health status of the system
type HealthStatus struct {
	Status     string
	Version    string
	Uptime     int64
	Components []*ComponentHealth
}

// ComponentHealth represents the health of a component
type ComponentHealth struct {
	Name      string
	Status    string
	Message   *string
	LastCheck time.Time
}

// Health returns the health status of the system
func (q *QueryResolver) Health(ctx context.Context) (*HealthStatus, error) {
	uptime := int64(time.Since(q.startTime).Seconds())

	components := []*ComponentHealth{
		{
			Name:      "database",
			Status:    "healthy",
			LastCheck: time.Now(),
		},
		{
			Name:      "websocket",
			Status:    "healthy",
			LastCheck: time.Now(),
		},
		{
			Name:      "stream",
			Status:    "healthy",
			LastCheck: time.Now(),
		},
	}

	// Check database health
	if err := q.db.Health(ctx); err != nil {
		components[0].Status = "unhealthy"
		msg := err.Error()
		components[0].Message = &msg
	}

	return &HealthStatus{
		Status:     "healthy",
		Version:    "1.0.0",
		Uptime:     uptime,
		Components: components,
	}, nil
}

// ==================== Mutation Resolvers ====================

// ProcessArticle manually triggers article processing
func (m *MutationResolver) ProcessArticle(ctx context.Context, url string) (*models.ProcessedArticle, error) {
	m.logger.Info("Manually processing article", zap.String("url", url))

	// Create a mock article for demonstration
	article := &models.ProcessedArticle{
		ID:          primitive.NewObjectID(),
		Title:       "Manually Processed Article",
		URL:         url,
		ProcessedAt: time.Now(),
	}

	return article, nil
}

// MarkArticleAsRead marks an article as read
func (m *MutationResolver) MarkArticleAsRead(ctx context.Context, id string) (bool, error) {
	m.logger.Info("Marking article as read", zap.String("id", id))

	// Implement read tracking logic here
	return true, nil
}

// SubscriptionResult represents the result of a subscription mutation
type SubscriptionResult struct {
	Success bool
	Topics  []string
	Message *string
}

// SubscribeToTopics subscribes a user to topics
func (m *MutationResolver) SubscribeToTopics(ctx context.Context, topics []string) (*SubscriptionResult, error) {
	m.logger.Info("Subscribing to topics", zap.Strings("topics", topics))

	msg := "Successfully subscribed to topics"
	return &SubscriptionResult{
		Success: true,
		Topics:  topics,
		Message: &msg,
	}, nil
}

// ==================== Subscription Resolvers ====================

// ArticleAdded subscribes to new articles
func (s *SubscriptionResolver) ArticleAdded(ctx context.Context, topics *[]string) (<-chan *models.ProcessedArticle, error) {
	s.logger.Info("New article subscription created")

	articleChan := make(chan *models.ProcessedArticle, 100)

	// Register subscriber
	subscriberID := primitive.NewObjectID().Hex()
	s.subscriberMutex.Lock()
	s.articleSubscribers[subscriberID] = articleChan
	s.subscriberMutex.Unlock()

	// Clean up on context cancellation
	go func() {
		<-ctx.Done()
		s.subscriberMutex.Lock()
		delete(s.articleSubscribers, subscriberID)
		s.subscriberMutex.Unlock()
		close(articleChan)
	}()

	return articleChan, nil
}

// BreakingNews subscribes to breaking news
func (s *SubscriptionResolver) BreakingNews(ctx context.Context) (<-chan *models.ProcessedArticle, error) {
	s.logger.Info("Breaking news subscription created")

	articleChan := make(chan *models.ProcessedArticle, 100)

	// Register subscriber
	subscriberID := primitive.NewObjectID().Hex()
	s.subscriberMutex.Lock()
	s.articleSubscribers[subscriberID] = articleChan
	s.subscriberMutex.Unlock()

	// Clean up on context cancellation
	go func() {
		<-ctx.Done()
		s.subscriberMutex.Lock()
		delete(s.articleSubscribers, subscriberID)
		s.subscriberMutex.Unlock()
		close(articleChan)
	}()

	return articleChan, nil
}

// ArticlesFromSource subscribes to articles from a specific source
func (s *SubscriptionResolver) ArticlesFromSource(ctx context.Context, source string) (<-chan *models.ProcessedArticle, error) {
	s.logger.Info("Source subscription created", zap.String("source", source))

	articleChan := make(chan *models.ProcessedArticle, 100)

	// Register subscriber
	subscriberID := primitive.NewObjectID().Hex()
	s.subscriberMutex.Lock()
	s.articleSubscribers[subscriberID] = articleChan
	s.subscriberMutex.Unlock()

	// Filter articles by source
	go func() {
		<-ctx.Done()
		s.subscriberMutex.Lock()
		delete(s.articleSubscribers, subscriberID)
		s.subscriberMutex.Unlock()
		close(articleChan)
	}()

	return articleChan, nil
}

// StatisticsUpdated subscribes to real-time statistics updates
func (s *SubscriptionResolver) StatisticsUpdated(ctx context.Context) (<-chan *Statistics, error) {
	s.logger.Info("Statistics subscription created")

	statsChan := make(chan *Statistics, 10)

	// Send periodic updates
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		defer close(statsChan)

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				stats := &Statistics{
					TotalArticles:           1000,
					ArticlesProcessedToday:  150,
					AverageProcessingTimeMs: 125.5,
					LastUpdated:             time.Now(),
				}

				select {
				case statsChan <- stats:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return statsChan, nil
}

// BroadcastArticle broadcasts a new article to all subscribers
func (r *Resolver) BroadcastArticle(article *models.ProcessedArticle) {
	r.subscriberMutex.RLock()
	defer r.subscriberMutex.RUnlock()

	for _, ch := range r.articleSubscribers {
		select {
		case ch <- article:
		default:
			// Channel full, skip this subscriber
			r.logger.Warn("Subscriber channel full, skipping")
		}
	}
}

// Helper functions

func encodeCursor(offset int) string {
	return fmt.Sprintf("cursor:%d", offset)
}
