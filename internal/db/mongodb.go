package db

import (
	"context"
	"fmt"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/config"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// MongoDB represents a MongoDB database connection
type MongoDB struct {
	client     *mongo.Client
	database   *mongo.Database
	collection *mongo.Collection
	config     config.MongoDBConfig
}

// NewMongoDB creates a new MongoDB connection
func NewMongoDB(cfg config.MongoDBConfig) (*MongoDB, error) {
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Timeout)
	defer cancel()

	clientOptions := options.Client().
		ApplyURI(cfg.URI).
		SetMaxPoolSize(cfg.MaxPoolSize).
		SetServerSelectionTimeout(cfg.Timeout)

	client, err := mongo.Connect(ctx, clientOptions)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to MongoDB: %w", err)
	}

	// Ping to verify connection
	if err := client.Ping(ctx, nil); err != nil {
		return nil, fmt.Errorf("failed to ping MongoDB: %w", err)
	}

	db := &MongoDB{
		client:     client,
		database:   client.Database(cfg.Database),
		collection: client.Database(cfg.Database).Collection(cfg.Collection),
		config:     cfg,
	}

	// Create indexes
	if err := db.createIndexes(ctx); err != nil {
		return nil, fmt.Errorf("failed to create indexes: %w", err)
	}

	return db, nil
}

// SaveArticle saves a processed article to MongoDB
func (m *MongoDB) SaveArticle(ctx context.Context, article *models.ProcessedArticle) error {
	if article.ID.IsZero() {
		article.ID = primitive.NewObjectID()
	}

	_, err := m.collection.InsertOne(ctx, article)
	if err != nil {
		return fmt.Errorf("failed to insert article: %w", err)
	}

	return nil
}

// GetArticle retrieves an article by ID
func (m *MongoDB) GetArticle(ctx context.Context, id string) (*models.ProcessedArticle, error) {
	objectID, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return nil, fmt.Errorf("invalid article ID: %w", err)
	}

	var article models.ProcessedArticle
	err = m.collection.FindOne(ctx, bson.M{"_id": objectID}).Decode(&article)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, fmt.Errorf("article not found")
		}
		return nil, fmt.Errorf("failed to get article: %w", err)
	}

	return &article, nil
}

// ListArticles retrieves a list of articles with filtering
func (m *MongoDB) ListArticles(ctx context.Context, filter *models.ArticleFilter) ([]*models.ProcessedArticle, error) {
	query := bson.M{}

	if len(filter.Topics) > 0 {
		query["topics"] = bson.M{"$in": filter.Topics}
	}

	if len(filter.Sources) > 0 {
		query["source"] = bson.M{"$in": filter.Sources}
	}

	if filter.Priority != "" {
		query["priority"] = filter.Priority
	}

	if !filter.FromDate.IsZero() || !filter.ToDate.IsZero() {
		dateQuery := bson.M{}
		if !filter.FromDate.IsZero() {
			dateQuery["$gte"] = filter.FromDate
		}
		if !filter.ToDate.IsZero() {
			dateQuery["$lte"] = filter.ToDate
		}
		query["published_at"] = dateQuery
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "published_at", Value: -1}}).
		SetLimit(int64(filter.Limit)).
		SetSkip(int64(filter.Offset))

	if !filter.IncludeSummary {
		opts.SetProjection(bson.M{"summary": 0, "content": 0})
	}

	cursor, err := m.collection.Find(ctx, query, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to query articles: %w", err)
	}
	defer cursor.Close(ctx)

	var articles []*models.ProcessedArticle
	if err := cursor.All(ctx, &articles); err != nil {
		return nil, fmt.Errorf("failed to decode articles: %w", err)
	}

	return articles, nil
}

// CheckDuplicate checks if an article with the same URL already exists
func (m *MongoDB) CheckDuplicate(ctx context.Context, url string) (bool, error) {
	count, err := m.collection.CountDocuments(ctx, bson.M{"url": url})
	if err != nil {
		return false, fmt.Errorf("failed to check duplicate: %w", err)
	}

	return count > 0, nil
}

// GetRecentArticles retrieves the most recent articles
func (m *MongoDB) GetRecentArticles(ctx context.Context, limit int) ([]*models.ProcessedArticle, error) {
	opts := options.Find().
		SetSort(bson.D{{Key: "processed_at", Value: -1}}).
		SetLimit(int64(limit))

	cursor, err := m.collection.Find(ctx, bson.M{}, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to query recent articles: %w", err)
	}
	defer cursor.Close(ctx)

	var articles []*models.ProcessedArticle
	if err := cursor.All(ctx, &articles); err != nil {
		return nil, fmt.Errorf("failed to decode articles: %w", err)
	}

	return articles, nil
}

// GetArticlesByTopic retrieves articles by topic
func (m *MongoDB) GetArticlesByTopic(ctx context.Context, topic string, limit int) ([]*models.ProcessedArticle, error) {
	filter := &models.ArticleFilter{
		Topics:         []string{topic},
		Limit:          limit,
		IncludeSummary: true,
	}

	return m.ListArticles(ctx, filter)
}

// Health checks the health of the MongoDB connection
func (m *MongoDB) Health(ctx context.Context) error {
	return m.client.Ping(ctx, nil)
}

// Close closes the MongoDB connection
func (m *MongoDB) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return m.client.Disconnect(ctx)
}

// createIndexes creates necessary indexes for the collection
func (m *MongoDB) createIndexes(ctx context.Context) error {
	indexes := []mongo.IndexModel{
		{
			Keys: bson.D{{Key: "url", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		{
			Keys: bson.D{{Key: "published_at", Value: -1}},
		},
		{
			Keys: bson.D{{Key: "processed_at", Value: -1}},
		},
		{
			Keys: bson.D{{Key: "source", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "topics", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "priority", Value: 1}},
		},
		{
			Keys: bson.D{
				{Key: "title", Value: "text"},
				{Key: "content", Value: "text"},
				{Key: "summary", Value: "text"},
			},
		},
	}

	_, err := m.collection.Indexes().CreateMany(ctx, indexes)
	return err
}
