package processor

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/ai"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/config"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/db"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/metrics"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.uber.org/zap"
)

// ArticleProcessor processes raw articles
type ArticleProcessor struct {
	config    *config.Config
	db        *db.MongoDB
	aiClient  *ai.Client
	metrics   *metrics.Collector
	logger    *zap.Logger
}

// NewArticleProcessor creates a new article processor
func NewArticleProcessor(cfg *config.Config, database *db.MongoDB, metricsCollector *metrics.Collector, logger *zap.Logger) *ArticleProcessor {
	aiClient := ai.NewClient(cfg.AI, logger)

	return &ArticleProcessor{
		config:   cfg,
		db:       database,
		aiClient: aiClient,
		metrics:  metricsCollector,
		logger:   logger,
	}
}

// Process processes a raw article
func (p *ArticleProcessor) Process(ctx context.Context, raw *models.RawArticle) (*models.ProcessedArticle, error) {
	startTime := time.Now()

	// Check for duplicates
	if exists, err := p.db.CheckDuplicate(ctx, raw.URL); err == nil && exists {
		p.logger.Debug("Duplicate article detected", zap.String("url", raw.URL))
		p.metrics.IncrementDuplicates()
		return nil, fmt.Errorf("duplicate article")
	}

	// Create processed article
	article := &models.ProcessedArticle{
		ID:          primitive.NewObjectID(),
		Title:       raw.Title,
		Content:     raw.Content,
		URL:         raw.URL,
		Source:      raw.Source,
		Author:      raw.Author,
		Priority:    raw.Priority,
		PublishedAt: raw.PublishedAt,
		FetchedAt:   raw.FetchedAt,
		Metadata:    raw.Metadata,
		Version:     "1.0",
	}

	// AI Summary
	if p.config.Processing.EnableAISummary {
		summary, err := p.aiClient.Summarize(ctx, raw.Content)
		if err != nil {
			p.logger.Error("Failed to generate summary", zap.Error(err))
			p.metrics.IncrementAIErrors()
		} else {
			article.Summary = summary
		}
	}

	// Sentiment Analysis
	if p.config.Processing.EnableSentiment {
		sentiment, err := p.aiClient.AnalyzeSentiment(ctx, raw.Content)
		if err != nil {
			p.logger.Error("Failed to analyze sentiment", zap.Error(err))
		} else {
			article.Sentiment = sentiment
		}
	}

	// Topic Classification
	if p.config.Processing.EnableClassification {
		topics, err := p.aiClient.ClassifyTopics(ctx, raw.Content)
		if err != nil {
			p.logger.Error("Failed to classify topics", zap.Error(err))
		} else {
			article.Topics = topics
		}
	}

	// Determine if breaking news
	article.IsBreakingNews = p.isBreakingNews(raw)

	// Set processing metadata
	article.ProcessedAt = time.Now()
	article.ProcessingTimeMs = time.Since(startTime).Milliseconds()

	// Save to database
	if err := p.db.SaveArticle(ctx, article); err != nil {
		p.logger.Error("Failed to save article", zap.Error(err))
		p.metrics.IncrementErrors()
		return nil, fmt.Errorf("failed to save article: %w", err)
	}

	// Update metrics
	p.metrics.IncrementProcessed()
	p.metrics.ObserveProcessingTime(float64(article.ProcessingTimeMs))

	p.logger.Info("Article processed successfully",
		zap.String("id", article.ID.Hex()),
		zap.String("title", article.Title),
		zap.Int64("processing_time_ms", article.ProcessingTimeMs),
	)

	return article, nil
}

// isBreakingNews determines if an article is breaking news
func (p *ArticleProcessor) isBreakingNews(raw *models.RawArticle) bool {
	// Check priority
	if raw.Priority == "urgent" || raw.Priority == "high" {
		return true
	}

	// Check keywords in title
	breakingKeywords := []string{
		"breaking", "urgent", "alert", "developing", "just in",
		"breaking news", "live update", "emergency",
	}

	titleLower := strings.ToLower(raw.Title)
	for _, keyword := range breakingKeywords {
		if strings.Contains(titleLower, keyword) {
			return true
		}
	}

	// Check if published within last hour
	if time.Since(raw.PublishedAt) < time.Hour {
		return true
	}

	return false
}
