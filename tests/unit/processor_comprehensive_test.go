package unit

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsBreakingNewsDetection(t *testing.T) {
	tests := []struct {
		name     string
		article  *models.RawArticle
		expected bool
		reason   string
	}{
		{
			name: "Urgent priority",
			article: &models.RawArticle{
				Title:       "Regular news",
				Priority:    "urgent",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "urgent priority should trigger breaking news",
		},
		{
			name: "High priority",
			article: &models.RawArticle{
				Title:       "Important announcement",
				Priority:    "high",
				PublishedAt: time.Now().Add(-3 * time.Hour),
			},
			expected: true,
			reason:   "high priority should trigger breaking news",
		},
		{
			name: "Breaking keyword in title",
			article: &models.RawArticle{
				Title:       "Breaking: Major development",
				Priority:    "medium",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "breaking keyword should trigger",
		},
		{
			name: "Urgent keyword",
			article: &models.RawArticle{
				Title:       "Urgent update on situation",
				Priority:    "medium",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "urgent keyword should trigger",
		},
		{
			name: "Alert keyword",
			article: &models.RawArticle{
				Title:       "Alert: New development",
				Priority:    "low",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "alert keyword should trigger",
		},
		{
			name: "Developing story keyword",
			article: &models.RawArticle{
				Title:       "Developing story about crisis",
				Priority:    "medium",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "developing keyword should trigger",
		},
		{
			name: "Just in keyword",
			article: &models.RawArticle{
				Title:       "Just in: Latest update",
				Priority:    "medium",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "just in keyword should trigger",
		},
		{
			name: "Breaking news phrase",
			article: &models.RawArticle{
				Title:       "Breaking news from capital",
				Priority:    "low",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "breaking news phrase should trigger",
		},
		{
			name: "Live update keyword",
			article: &models.RawArticle{
				Title:       "Live update: Ongoing situation",
				Priority:    "medium",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "live update keyword should trigger",
		},
		{
			name: "Emergency keyword",
			article: &models.RawArticle{
				Title:       "Emergency response activated",
				Priority:    "low",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "emergency keyword should trigger",
		},
		{
			name: "Recent publication within 30 minutes",
			article: &models.RawArticle{
				Title:       "Recent news",
				Priority:    "medium",
				PublishedAt: time.Now().Add(-30 * time.Minute),
			},
			expected: true,
			reason:   "publication within last hour should trigger",
		},
		{
			name: "Recent publication within 59 minutes",
			article: &models.RawArticle{
				Title:       "Another recent article",
				Priority:    "low",
				PublishedAt: time.Now().Add(-59 * time.Minute),
			},
			expected: true,
			reason:   "publication within last hour should trigger",
		},
		{
			name: "Not breaking news - low priority and old",
			article: &models.RawArticle{
				Title:       "Regular news",
				Priority:    "low",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: false,
			reason:   "low priority and old article should not trigger",
		},
		{
			name: "Not breaking - medium priority and old",
			article: &models.RawArticle{
				Title:       "Medium priority article",
				Priority:    "medium",
				PublishedAt: time.Now().Add(-3 * time.Hour),
			},
			expected: false,
			reason:   "medium priority and old should not trigger",
		},
		{
			name: "Case insensitive keyword matching",
			article: &models.RawArticle{
				Title:       "BREAKING: All caps title",
				Priority:    "low",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "keyword matching should be case insensitive",
		},
		{
			name: "Mixed case keyword",
			article: &models.RawArticle{
				Title:       "BrEaKiNg news update",
				Priority:    "low",
				PublishedAt: time.Now().Add(-2 * time.Hour),
			},
			expected: true,
			reason:   "mixed case keywords should be detected",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Implement the breaking news detection logic
			result := isBreakingNews(tt.article)
			assert.Equal(t, tt.expected, result, tt.reason)
		})
	}
}

// Helper function that implements the breaking news detection logic for testing
func isBreakingNews(raw *models.RawArticle) bool {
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

func TestArticleValidation(t *testing.T) {
	tests := []struct {
		name     string
		article  *models.RawArticle
		isValid  bool
		errorMsg string
	}{
		{
			name: "Valid article",
			article: &models.RawArticle{
				Title:       "Valid title",
				Content:     "Valid content with sufficient length",
				URL:         "https://example.com/article",
				Source:      "test-source",
				Priority:    "medium",
				PublishedAt: time.Now(),
				FetchedAt:   time.Now(),
			},
			isValid: true,
		},
		{
			name: "Missing title",
			article: &models.RawArticle{
				Title:       "",
				Content:     "Valid content",
				URL:         "https://example.com/article",
				Source:      "test-source",
				PublishedAt: time.Now(),
			},
			isValid:  false,
			errorMsg: "title is required",
		},
		{
			name: "Missing URL",
			article: &models.RawArticle{
				Title:       "Valid title",
				Content:     "Valid content",
				URL:         "",
				Source:      "test-source",
				PublishedAt: time.Now(),
			},
			isValid:  false,
			errorMsg: "URL is required",
		},
		{
			name: "Invalid URL format",
			article: &models.RawArticle{
				Title:       "Valid title",
				Content:     "Valid content",
				URL:         "not-a-valid-url",
				Source:      "test-source",
				PublishedAt: time.Now(),
			},
			isValid:  false,
			errorMsg: "invalid URL format",
		},
		{
			name: "Empty content",
			article: &models.RawArticle{
				Title:       "Valid title",
				Content:     "",
				URL:         "https://example.com/article",
				Source:      "test-source",
				PublishedAt: time.Now(),
			},
			isValid:  false,
			errorMsg: "content is required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateArticle(tt.article)
			if tt.isValid {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
			}
		})
	}
}

func validateArticle(article *models.RawArticle) error {
	if article.Title == "" {
		return fmt.Errorf("title is required")
	}
	if article.URL == "" {
		return fmt.Errorf("URL is required")
	}
	if !strings.HasPrefix(article.URL, "http://") && !strings.HasPrefix(article.URL, "https://") {
		return fmt.Errorf("invalid URL format")
	}
	if article.Content == "" {
		return fmt.Errorf("content is required")
	}
	return nil
}

func TestArticlePriorityMapping(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"urgent", "urgent"},
		{"high", "high"},
		{"medium", "medium"},
		{"low", "low"},
		{"URGENT", "urgent"},
		{"High", "high"},
		{"", "medium"}, // default
		{"invalid", "medium"}, // default
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("Priority_%s", tt.input), func(t *testing.T) {
			result := normalizePriority(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func normalizePriority(priority string) string {
	normalized := strings.ToLower(strings.TrimSpace(priority))
	validPriorities := map[string]bool{
		"urgent": true,
		"high":   true,
		"medium": true,
		"low":    true,
	}
	if validPriorities[normalized] {
		return normalized
	}
	return "medium"
}

func BenchmarkBreakingNewsDetection(b *testing.B) {
	article := &models.RawArticle{
		Title:       "Breaking: Important news that needs to be processed quickly",
		Content:     "This is important content that should be categorized correctly",
		URL:         "https://example.com/breaking",
		Source:      "benchmark-source",
		Priority:    "high",
		PublishedAt: time.Now(),
		FetchedAt:   time.Now(),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = isBreakingNews(article)
	}
}

func BenchmarkArticleValidation(b *testing.B) {
	article := &models.RawArticle{
		Title:       "Test article for validation benchmarking",
		Content:     "Content for testing validation performance",
		URL:         "https://example.com/benchmark",
		Source:      "benchmark",
		Priority:    "medium",
		PublishedAt: time.Now(),
		FetchedAt:   time.Now(),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = validateArticle(article)
	}
}
