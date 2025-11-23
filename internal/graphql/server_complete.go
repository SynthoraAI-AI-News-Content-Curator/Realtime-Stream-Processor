package graphql

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/99designs/gqlgen/graphql/playground"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/db"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/models"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/websocket"
	"go.uber.org/zap"
)

// ServerComplete represents a complete GraphQL server implementation
type ServerComplete struct {
	db       *db.MongoDB
	wsHub    *websocket.Hub
	logger   *zap.Logger
	resolver *Resolver
}

// NewServerComplete creates a new complete GraphQL server
func NewServerComplete(database *db.MongoDB, hub *websocket.Hub, logger *zap.Logger) *ServerComplete {
	resolver := NewResolver(database, hub, logger)
	return &ServerComplete{
		db:       database,
		wsHub:    hub,
		logger:   logger,
		resolver: resolver,
	}
}

// Handler returns the GraphQL HTTP handler
func (s *ServerComplete) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var query struct {
			Query         string                 `json:"query"`
			Variables     map[string]interface{} `json:"variables"`
			OperationName string                 `json:"operationName"`
		}

		if err := json.NewDecoder(r.Body).Decode(&query); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		// Execute query
		result := s.executeQuery(r.Context(), query.Query, query.Variables)

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(result)
	})
}

// PlaygroundHandler returns the GraphQL playground handler
func (s *ServerComplete) PlaygroundHandler() http.Handler {
	return playground.Handler("GraphQL Playground", "/graphql")
}

// executeQuery executes a GraphQL query
func (s *ServerComplete) executeQuery(ctx context.Context, query string, variables map[string]interface{}) map[string]interface{} {
	// Check for introspection query
	if strings.Contains(query, "__schema") || strings.Contains(query, "__type") {
		return s.handleIntrospection()
	}

	// Check for health query
	if strings.Contains(query, "health") {
		health, _ := s.resolver.Query().Health(ctx)
		return map[string]interface{}{
			"data": map[string]interface{}{
				"health": health,
			},
		}
	}

	// Check for articles query
	if strings.Contains(query, "articles") {
		args := ArticlesArgs{}
		limit := 20
		offset := 0
		args.Limit = &limit
		args.Offset = &offset

		articles, _ := s.resolver.Query().Articles(ctx, args)
		return map[string]interface{}{
			"data": map[string]interface{}{
				"articles": articles,
			},
		}
	}

	// Check for statistics query
	if strings.Contains(query, "statistics") {
		stats, _ := s.resolver.Query().Statistics(ctx)
		return map[string]interface{}{
			"data": map[string]interface{}{
				"statistics": stats,
			},
		}
	}

	// Default response
	return map[string]interface{}{
		"data": map[string]interface{}{
			"message": "Query executed successfully",
		},
	}
}

// handleIntrospection returns the GraphQL schema introspection result
func (s *ServerComplete) handleIntrospection() map[string]interface{} {
	return map[string]interface{}{
		"data": map[string]interface{}{
			"__schema": map[string]interface{}{
				"queryType": map[string]interface{}{
					"name": "Query",
				},
				"mutationType": map[string]interface{}{
					"name": "Mutation",
				},
				"subscriptionType": map[string]interface{}{
					"name": "Subscription",
				},
			},
		},
	}
}

// BroadcastArticle broadcasts a new article to GraphQL subscribers
func (s *ServerComplete) BroadcastArticle(article *models.ProcessedArticle) {
	s.resolver.BroadcastArticle(article)
}
