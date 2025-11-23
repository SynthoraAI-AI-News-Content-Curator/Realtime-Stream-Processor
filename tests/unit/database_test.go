package unit

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// MockDatabase simulates database operations for testing
type MockDatabase struct {
	articles map[string]*models.ProcessedArticle
	urlIndex map[string]bool
}

func NewMockDatabase() *MockDatabase {
	return &MockDatabase{
		articles: make(map[string]*models.ProcessedArticle),
		urlIndex: make(map[string]bool),
	}
}

func (db *MockDatabase) SaveArticle(ctx context.Context, article *models.ProcessedArticle) error {
	if article.ID.IsZero() {
		article.ID = primitive.NewObjectID()
	}
	db.articles[article.ID.Hex()] = article
	db.urlIndex[article.URL] = true
	return nil
}

func (db *MockDatabase) GetArticle(ctx context.Context, id string) (*models.ProcessedArticle, error) {
	article, exists := db.articles[id]
	if !exists {
		return nil, assert.AnError
	}
	return article, nil
}

func (db *MockDatabase) CheckDuplicate(ctx context.Context, url string) (bool, error) {
	return db.urlIndex[url], nil
}

func (db *MockDatabase) ListArticles(ctx context.Context, limit, offset int) ([]*models.ProcessedArticle, error) {
	articles := make([]*models.ProcessedArticle, 0)
	count := 0
	skipped := 0

	for _, article := range db.articles {
		if skipped < offset {
			skipped++
			continue
		}
		if count >= limit {
			break
		}
		articles = append(articles, article)
		count++
	}

	return articles, nil
}

func (db *MockDatabase) CountArticles(ctx context.Context) (int64, error) {
	return int64(len(db.articles)), nil
}

func (db *MockDatabase) DeleteArticle(ctx context.Context, id string) error {
	article, exists := db.articles[id]
	if !exists {
		return assert.AnError
	}
	delete(db.urlIndex, article.URL)
	delete(db.articles, id)
	return nil
}

func TestDatabaseSaveArticle(t *testing.T) {
	db := NewMockDatabase()
	ctx := context.Background()

	t.Run("Save new article", func(t *testing.T) {
		article := &models.ProcessedArticle{
			Title:   "Test Article",
			Content: "Test content",
			URL:     "https://example.com/test",
			Source:  "test-source",
		}

		err := db.SaveArticle(ctx, article)
		assert.NoError(t, err)
		assert.False(t, article.ID.IsZero())
	})

	t.Run("Save article with existing ID", func(t *testing.T) {
		article := &models.ProcessedArticle{
			ID:      primitive.NewObjectID(),
			Title:   "Test Article 2",
			Content: "Test content 2",
			URL:     "https://example.com/test2",
			Source:  "test-source",
		}

		err := db.SaveArticle(ctx, article)
		assert.NoError(t, err)

		// Verify article can be retrieved
		retrieved, err := db.GetArticle(ctx, article.ID.Hex())
		assert.NoError(t, err)
		assert.Equal(t, article.Title, retrieved.Title)
	})
}

func TestDatabaseCheckDuplicate(t *testing.T) {
	db := NewMockDatabase()
	ctx := context.Background()

	article := &models.ProcessedArticle{
		Title:   "Duplicate Test",
		Content: "Content",
		URL:     "https://example.com/duplicate",
		Source:  "test",
	}

	t.Run("No duplicate initially", func(t *testing.T) {
		isDupe, err := db.CheckDuplicate(ctx, article.URL)
		assert.NoError(t, err)
		assert.False(t, isDupe)
	})

	t.Run("Duplicate after save", func(t *testing.T) {
		err := db.SaveArticle(ctx, article)
		assert.NoError(t, err)

		isDupe, err := db.CheckDuplicate(ctx, article.URL)
		assert.NoError(t, err)
		assert.True(t, isDupe)
	})
}

func TestDatabaseGetArticle(t *testing.T) {
	db := NewMockDatabase()
	ctx := context.Background()

	article := &models.ProcessedArticle{
		ID:      primitive.NewObjectID(),
		Title:   "Test Article",
		URL:     "https://example.com/test",
	}

	t.Run("Get non-existent article", func(t *testing.T) {
		_, err := db.GetArticle(ctx, article.ID.Hex())
		assert.Error(t, err)
	})

	t.Run("Get existing article", func(t *testing.T) {
		err := db.SaveArticle(ctx, article)
		assert.NoError(t, err)

		retrieved, err := db.GetArticle(ctx, article.ID.Hex())
		assert.NoError(t, err)
		assert.Equal(t, article.Title, retrieved.Title)
		assert.Equal(t, article.URL, retrieved.URL)
	})
}

func TestDatabaseListArticles(t *testing.T) {
	db := NewMockDatabase()
	ctx := context.Background()

	// Create 10 test articles
	for i := 0; i < 10; i++ {
		article := &models.ProcessedArticle{
			Title:   fmt.Sprintf("Article %d", i),
			URL:     fmt.Sprintf("https://example.com/article%d", i),
			Source:  "test",
		}
		db.SaveArticle(ctx, article)
	}

	t.Run("List with limit", func(t *testing.T) {
		articles, err := db.ListArticles(ctx, 5, 0)
		assert.NoError(t, err)
		assert.LessOrEqual(t, len(articles), 5)
	})

	t.Run("List with offset", func(t *testing.T) {
		articles, err := db.ListArticles(ctx, 5, 5)
		assert.NoError(t, err)
		assert.LessOrEqual(t, len(articles), 5)
	})

	t.Run("Count articles", func(t *testing.T) {
		count, err := db.CountArticles(ctx)
		assert.NoError(t, err)
		assert.Equal(t, int64(10), count)
	})
}

func TestDatabaseDeleteArticle(t *testing.T) {
	db := NewMockDatabase()
	ctx := context.Background()

	article := &models.ProcessedArticle{
		ID:     primitive.NewObjectID(),
		Title:  "Delete Test",
		URL:    "https://example.com/delete",
	}

	t.Run("Delete non-existent article", func(t *testing.T) {
		err := db.DeleteArticle(ctx, article.ID.Hex())
		assert.Error(t, err)
	})

	t.Run("Delete existing article", func(t *testing.T) {
		err := db.SaveArticle(ctx, article)
		assert.NoError(t, err)

		err = db.DeleteArticle(ctx, article.ID.Hex())
		assert.NoError(t, err)

		// Verify article is deleted
		_, err = db.GetArticle(ctx, article.ID.Hex())
		assert.Error(t, err)

		// Verify URL index is cleaned
		isDupe, _ := db.CheckDuplicate(ctx, article.URL)
		assert.False(t, isDupe)
	})
}

func BenchmarkDatabaseSaveArticle(b *testing.B) {
	db := NewMockDatabase()
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		article := &models.ProcessedArticle{
			Title:   fmt.Sprintf("Benchmark Article %d", i),
			URL:     fmt.Sprintf("https://example.com/bench%d", i),
			Content: "Benchmark content",
		}
		db.SaveArticle(ctx, article)
	}
}

func BenchmarkDatabaseCheckDuplicate(b *testing.B) {
	db := NewMockDatabase()
	ctx := context.Background()

	// Pre-populate with articles
	for i := 0; i < 1000; i++ {
		article := &models.ProcessedArticle{
			Title: fmt.Sprintf("Article %d", i),
			URL:   fmt.Sprintf("https://example.com/article%d", i),
		}
		db.SaveArticle(ctx, article)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		url := fmt.Sprintf("https://example.com/article%d", i%1000)
		db.CheckDuplicate(ctx, url)
	}
}
