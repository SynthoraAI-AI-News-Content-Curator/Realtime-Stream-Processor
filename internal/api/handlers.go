package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/db"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/stream"
	"github.com/gorilla/mux"
	"go.uber.org/zap"
)

var startTime = time.Now()

// HealthCheckHandler returns a health check handler
func HealthCheckHandler(logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		health := &models.HealthStatus{
			Status:    "healthy",
			Timestamp: time.Now(),
			Uptime:    time.Since(startTime).String(),
			Version:   "1.0.0",
			Checks:    make(map[string]string),
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(health)
	}
}

// ReadinessHandler returns a readiness check handler
func ReadinessHandler(database *db.MongoDB, broker stream.Broker, logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		checks := make(map[string]string)

		// Check database
		if err := database.Health(ctx); err != nil {
			checks["database"] = "unhealthy: " + err.Error()
			respondError(w, http.StatusServiceUnavailable, "database unavailable")
			return
		}
		checks["database"] = "healthy"

		// Check broker
		if err := broker.Health(ctx); err != nil {
			checks["broker"] = "unhealthy: " + err.Error()
			respondError(w, http.StatusServiceUnavailable, "broker unavailable")
			return
		}
		checks["broker"] = "healthy"

		health := &models.HealthStatus{
			Status:    "ready",
			Timestamp: time.Now(),
			Uptime:    time.Since(startTime).String(),
			Version:   "1.0.0",
			Checks:    checks,
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(health)
	}
}

// StreamArticleHandler handles streaming a new article
func StreamArticleHandler(broker stream.Broker, logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var article models.RawArticle
		if err := json.NewDecoder(r.Body).Decode(&article); err != nil {
			respondError(w, http.StatusBadRequest, "invalid request body")
			return
		}

		// Set defaults
		if article.FetchedAt.IsZero() {
			article.FetchedAt = time.Now()
		}
		if article.Priority == "" {
			article.Priority = "medium"
		}

		// Publish to stream
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		if err := broker.Publish(ctx, &article); err != nil {
			logger.Error("Failed to publish article", zap.Error(err))
			respondError(w, http.StatusInternalServerError, "failed to publish article")
			return
		}

		response := map[string]interface{}{
			"status":  "processing",
			"message": "Article queued for processing",
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		json.NewEncoder(w).Encode(response)
	}
}

// ListArticlesHandler handles listing articles
func ListArticlesHandler(database *db.MongoDB, logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Parse query parameters
		filter := &models.ArticleFilter{
			Limit:          getIntParam(r, "limit", 20),
			Offset:         getIntParam(r, "offset", 0),
			IncludeSummary: getBoolParam(r, "include_summary", true),
		}

		if topics := r.URL.Query().Get("topics"); topics != "" {
			filter.Topics = parseCommaSeparated(topics)
		}

		if sources := r.URL.Query().Get("sources"); sources != "" {
			filter.Sources = parseCommaSeparated(sources)
		}

		if priority := r.URL.Query().Get("priority"); priority != "" {
			filter.Priority = priority
		}

		// Query database
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()

		articles, err := database.ListArticles(ctx, filter)
		if err != nil {
			logger.Error("Failed to list articles", zap.Error(err))
			respondError(w, http.StatusInternalServerError, "failed to retrieve articles")
			return
		}

		response := map[string]interface{}{
			"articles": articles,
			"count":    len(articles),
			"limit":    filter.Limit,
			"offset":   filter.Offset,
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(response)
	}
}

// GetArticleHandler handles getting a single article
func GetArticleHandler(database *db.MongoDB, logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		id := vars["id"]

		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		article, err := database.GetArticle(ctx, id)
		if err != nil {
			logger.Error("Failed to get article", zap.Error(err), zap.String("id", id))
			respondError(w, http.StatusNotFound, "article not found")
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(article)
	}
}

// Helper functions
func respondError(w http.ResponseWriter, code int, message string) {
	response := map[string]interface{}{
		"error":   message,
		"code":    code,
		"timestamp": time.Now(),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(response)
}

func getIntParam(r *http.Request, key string, defaultValue int) int {
	if val := r.URL.Query().Get(key); val != "" {
		if intVal, err := strconv.Atoi(val); err == nil {
			return intVal
		}
	}
	return defaultValue
}

func getBoolParam(r *http.Request, key string, defaultValue bool) bool {
	if val := r.URL.Query().Get(key); val != "" {
		if boolVal, err := strconv.ParseBool(val); err == nil {
			return boolVal
		}
	}
	return defaultValue
}

func parseCommaSeparated(s string) []string {
	if s == "" {
		return []string{}
	}
	result := []string{}
	for _, item := range splitString(s, ",") {
		if trimmed := trimString(item); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

func splitString(s, sep string) []string {
	// Simple split implementation
	result := []string{}
	current := ""
	for _, c := range s {
		if string(c) == sep {
			result = append(result, current)
			current = ""
		} else {
			current += string(c)
		}
	}
	if current != "" {
		result = append(result, current)
	}
	return result
}

func trimString(s string) string {
	// Simple trim implementation
	start, end := 0, len(s)
	for start < end && (s[start] == ' ' || s[start] == '\t' || s[start] == '\n') {
		start++
	}
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t' || s[end-1] == '\n') {
		end--
	}
	return s[start:end]
}
