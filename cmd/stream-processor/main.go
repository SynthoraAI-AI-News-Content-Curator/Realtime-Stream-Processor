package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/api"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/config"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/db"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/graphql"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/metrics"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/processor"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/sources"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/stream"
	"github.com/SynthoraAI-AI-News-Content-Curator/Realtime-Stream-Processor/internal/websocket"
	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

var (
	version   = "1.0.0"
	buildTime = "unknown"
	gitCommit = "unknown"
)

func main() {
	// Initialize logger
	logger, err := zap.NewProduction()
	if err != nil {
		log.Fatalf("Failed to initialize logger: %v", err)
	}
	defer logger.Sync()

	logger.Info("Starting SynthoraAI Stream Processor",
		zap.String("version", version),
		zap.String("build_time", buildTime),
		zap.String("git_commit", gitCommit),
	)

	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		logger.Fatal("Failed to load configuration", zap.Error(err))
	}

	// Initialize metrics
	metricsCollector := metrics.NewCollector()

	// Initialize database connection
	logger.Info("Connecting to MongoDB...")
	database, err := db.NewMongoDB(cfg.MongoDB)
	if err != nil {
		logger.Fatal("Failed to connect to MongoDB", zap.Error(err))
	}
	defer database.Close()

	// Initialize message broker
	logger.Info("Initializing message broker...", zap.String("type", cfg.Broker.Type))
	var broker stream.Broker
	switch cfg.Broker.Type {
	case "redis":
		broker, err = stream.NewRedisBroker(cfg.Broker.Redis, logger)
	case "kafka":
		broker, err = stream.NewKafkaBroker(cfg.Broker.Kafka, logger)
	default:
		logger.Fatal("Unsupported broker type", zap.String("type", cfg.Broker.Type))
	}
	if err != nil {
		logger.Fatal("Failed to initialize broker", zap.Error(err))
	}
	defer broker.Close()

	// Initialize article processor
	logger.Info("Initializing article processor...")
	articleProcessor := processor.NewArticleProcessor(cfg, database, metricsCollector, logger)

	// Initialize WebSocket hub
	logger.Info("Initializing WebSocket hub...")
	wsHub := websocket.NewHub(cfg.WebSocket, logger)
	go wsHub.Run()

	// Initialize GraphQL server
	var gqlServer *graphql.Server
	if cfg.GraphQL.Enabled {
		logger.Info("Initializing GraphQL server...")
		gqlServer = graphql.NewServer(database, wsHub, logger)
	}

	// Initialize data sources
	logger.Info("Initializing data sources...")
	sourceManager := sources.NewManager(cfg, broker, logger)
	go sourceManager.Start(context.Background())

	// Initialize stream consumer
	logger.Info("Starting stream consumer...")
	consumer := processor.NewStreamConsumer(broker, articleProcessor, wsHub, metricsCollector, logger)
	go consumer.Start(context.Background())

	// Initialize HTTP server
	router := mux.NewRouter()

	// Health check endpoint
	router.HandleFunc("/health", api.HealthCheckHandler(logger)).Methods("GET")
	router.HandleFunc("/ready", api.ReadinessHandler(database, broker, logger)).Methods("GET")

	// API routes
	apiRouter := router.PathPrefix("/api/v1").Subrouter()
	apiRouter.HandleFunc("/stream", api.StreamArticleHandler(broker, logger)).Methods("POST")
	apiRouter.HandleFunc("/articles", api.ListArticlesHandler(database, logger)).Methods("GET")
	apiRouter.HandleFunc("/articles/{id}", api.GetArticleHandler(database, logger)).Methods("GET")

	// WebSocket endpoint
	router.HandleFunc("/ws", wsHub.HandleWebSocket).Methods("GET")

	// GraphQL endpoint
	if cfg.GraphQL.Enabled && gqlServer != nil {
		router.Handle("/graphql", gqlServer.Handler())
		if cfg.GraphQL.Playground {
			router.Handle("/playground", gqlServer.PlaygroundHandler())
		}
	}

	// Metrics endpoint
	if cfg.Prometheus.Enabled {
		router.Handle("/metrics", promhttp.Handler())
	}

	// CORS middleware
	if cfg.Security.CORS.Enabled {
		router.Use(api.CORSMiddleware(cfg.Security.CORS))
	}

	// Logging middleware
	router.Use(api.LoggingMiddleware(logger))

	// Rate limiting middleware
	if cfg.RateLimit.Enabled {
		router.Use(api.RateLimitMiddleware(cfg.RateLimit))
	}

	// Create HTTP server
	addr := fmt.Sprintf(":%d", cfg.Service.Port)
	srv := &http.Server{
		Addr:         addr,
		Handler:      router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Start HTTP server
	go func() {
		logger.Info("Starting HTTP server", zap.String("address", addr))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("Failed to start HTTP server", zap.Error(err))
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("Shutting down server...")

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Stop data sources
	sourceManager.Stop()

	// Stop stream consumer
	consumer.Stop()

	// Stop WebSocket hub
	wsHub.Shutdown()

	// Shutdown HTTP server
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("Server forced to shutdown", zap.Error(err))
	}

	logger.Info("Server exited")
}
