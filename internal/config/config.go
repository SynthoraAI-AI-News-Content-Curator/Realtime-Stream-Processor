package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config holds all application configuration
type Config struct {
	Service    ServiceConfig    `yaml:"service"`
	Broker     BrokerConfig     `yaml:"broker"`
	MongoDB    MongoDBConfig    `yaml:"database"`
	AI         AIConfig         `yaml:"ai"`
	WebSocket  WebSocketConfig  `yaml:"websocket"`
	GraphQL    GraphQLConfig    `yaml:"graphql"`
	Sources    SourcesConfig    `yaml:"sources"`
	Processing ProcessingConfig `yaml:"processing"`
	Security   SecurityConfig   `yaml:"security"`
	RateLimit  RateLimitConfig  `yaml:"ratelimit"`
	Prometheus PrometheusConfig `yaml:"prometheus"`
	Jaeger     JaegerConfig     `yaml:"jaeger"`
}

type ServiceConfig struct {
	Name        string `yaml:"name"`
	Port        int    `yaml:"port"`
	Environment string `yaml:"environment"`
	LogLevel    string `yaml:"log_level"`
}

type BrokerConfig struct {
	Type  string       `yaml:"type"`
	Redis RedisConfig  `yaml:"redis"`
	Kafka KafkaConfig  `yaml:"kafka"`
}

type RedisConfig struct {
	URL            string        `yaml:"url"`
	Password       string        `yaml:"password"`
	DB             int           `yaml:"db"`
	StreamName     string        `yaml:"stream"`
	ConsumerGroup  string        `yaml:"consumer_group"`
	MaxLen         int64         `yaml:"max_len"`
	MaxRetries     int           `yaml:"max_retries"`
	MinRetryBackoff time.Duration `yaml:"min_retry_backoff"`
	MaxRetryBackoff time.Duration `yaml:"max_retry_backoff"`
}

type KafkaConfig struct {
	Brokers        []string      `yaml:"brokers"`
	TopicRaw       string        `yaml:"topic_raw"`
	TopicProcessed string        `yaml:"topic_processed"`
	TopicUrgent    string        `yaml:"topic_urgent"`
	GroupID        string        `yaml:"group_id"`
	AutoCommit     bool          `yaml:"auto_commit"`
	SessionTimeout time.Duration `yaml:"session_timeout"`
	BatchSize      int           `yaml:"batch_size"`
	BatchTimeout   time.Duration `yaml:"batch_timeout"`
}

type MongoDBConfig struct {
	URI         string        `yaml:"uri"`
	Database    string        `yaml:"database"`
	Collection  string        `yaml:"collection"`
	MaxPoolSize uint64        `yaml:"max_pool_size"`
	Timeout     time.Duration `yaml:"timeout"`
}

type AIConfig struct {
	Provider    string        `yaml:"provider"`
	APIKey      string        `yaml:"api_key"`
	APIKeys     []string      `yaml:"api_keys"`
	Model       string        `yaml:"model"`
	MaxTokens   int           `yaml:"max_tokens"`
	Temperature float32       `yaml:"temperature"`
	Timeout     time.Duration `yaml:"timeout"`
	MaxRetries  int           `yaml:"max_retries"`
}

type WebSocketConfig struct {
	MaxConnections  int           `yaml:"max_connections"`
	ReadBufferSize  int           `yaml:"read_buffer_size"`
	WriteBufferSize int           `yaml:"write_buffer_size"`
	PingInterval    time.Duration `yaml:"ping_interval"`
	PongWait        time.Duration `yaml:"pong_wait"`
	WriteWait       time.Duration `yaml:"write_wait"`
	MaxMessageSize  int64         `yaml:"max_message_size"`
}

type GraphQLConfig struct {
	Enabled        bool `yaml:"enabled"`
	Playground     bool `yaml:"playground"`
	Introspection  bool `yaml:"introspection"`
	MaxComplexity  int  `yaml:"max_complexity"`
	MaxDepth       int  `yaml:"max_depth"`
}

type SourcesConfig struct {
	RSS          []RSSSource  `yaml:"rss"`
	APIs         []APISource  `yaml:"apis"`
	PollInterval time.Duration `yaml:"poll_interval"`
	MaxArticles  int          `yaml:"max_articles"`
}

type RSSSource struct {
	URL          string        `yaml:"url"`
	Name         string        `yaml:"name"`
	PollInterval time.Duration `yaml:"poll_interval"`
}

type APISource struct {
	URL          string            `yaml:"url"`
	Name         string            `yaml:"name"`
	Headers      map[string]string `yaml:"headers"`
	PollInterval time.Duration     `yaml:"poll_interval"`
}

type ProcessingConfig struct {
	EnableAISummary         bool    `yaml:"enable_ai_summary"`
	EnableSentiment         bool    `yaml:"enable_sentiment"`
	EnableClassification    bool    `yaml:"enable_classification"`
	EnableDeduplication     bool    `yaml:"enable_deduplication"`
	DedupThreshold          float64 `yaml:"dedup_threshold"`
	WorkerPoolSize          int     `yaml:"worker_pool_size"`
	BatchSize               int     `yaml:"batch_size"`
	ProcessingTimeout       time.Duration `yaml:"processing_timeout"`
	MaxRetryAttempts        int     `yaml:"max_retry_attempts"`
	RetryBackoff            string  `yaml:"retry_backoff"`
}

type SecurityConfig struct {
	CORS CORSConfig `yaml:"cors"`
	JWT  JWTConfig  `yaml:"jwt"`
}

type CORSConfig struct {
	Enabled bool     `yaml:"enabled"`
	Origins []string `yaml:"origins"`
	Methods []string `yaml:"methods"`
	Headers []string `yaml:"headers"`
}

type JWTConfig struct {
	Secret     string        `yaml:"secret"`
	Expiration time.Duration `yaml:"expiration"`
}

type RateLimitConfig struct {
	Enabled  bool          `yaml:"enabled"`
	Requests int           `yaml:"requests"`
	Window   time.Duration `yaml:"window"`
	Burst    int           `yaml:"burst"`
}

type PrometheusConfig struct {
	Enabled bool   `yaml:"enabled"`
	Port    int    `yaml:"port"`
	Path    string `yaml:"path"`
}

type JaegerConfig struct {
	Enabled      bool    `yaml:"enabled"`
	Endpoint     string  `yaml:"endpoint"`
	SamplerType  string  `yaml:"sampler_type"`
	SamplerParam float64 `yaml:"sampler_param"`
}

// Load loads configuration from environment variables and config file
func Load() (*Config, error) {
	cfg := &Config{
		Service: ServiceConfig{
			Name:        getEnv("SERVICE_NAME", "synthoraai-stream-processor"),
			Port:        getEnvInt("SERVICE_PORT", 8080),
			Environment: getEnv("ENVIRONMENT", "development"),
			LogLevel:    getEnv("LOG_LEVEL", "info"),
		},
		Broker: BrokerConfig{
			Type: getEnv("MESSAGE_BROKER", "redis"),
			Redis: RedisConfig{
				URL:            getEnv("REDIS_URL", "redis://localhost:6379"),
				Password:       getEnv("REDIS_PASSWORD", ""),
				DB:             getEnvInt("REDIS_DB", 0),
				StreamName:     getEnv("REDIS_STREAM_NAME", "synthoraai-articles"),
				ConsumerGroup:  getEnv("REDIS_CONSUMER_GROUP", "stream-processors"),
				MaxLen:         int64(getEnvInt("REDIS_MAX_LEN", 100000)),
				MaxRetries:     getEnvInt("REDIS_MAX_RETRIES", 3),
				MinRetryBackoff: getEnvDuration("REDIS_MIN_RETRY_BACKOFF", 8*time.Millisecond),
				MaxRetryBackoff: getEnvDuration("REDIS_MAX_RETRY_BACKOFF", 512*time.Millisecond),
			},
			Kafka: KafkaConfig{
				Brokers:        getEnvSlice("KAFKA_BROKERS", []string{"localhost:9092"}),
				TopicRaw:       getEnv("KAFKA_TOPIC_RAW", "raw-articles"),
				TopicProcessed: getEnv("KAFKA_TOPIC_PROCESSED", "processed-articles"),
				TopicUrgent:    getEnv("KAFKA_TOPIC_URGENT", "urgent-alerts"),
				GroupID:        getEnv("KAFKA_GROUP_ID", "synthoraai-processors"),
				AutoCommit:     getEnvBool("KAFKA_AUTO_COMMIT", true),
				SessionTimeout: getEnvDuration("KAFKA_SESSION_TIMEOUT", 10*time.Second),
				BatchSize:      getEnvInt("KAFKA_BATCH_SIZE", 100),
				BatchTimeout:   getEnvDuration("KAFKA_BATCH_TIMEOUT", 1*time.Second),
			},
		},
		MongoDB: MongoDBConfig{
			URI:         getEnv("MONGODB_URI", "mongodb://localhost:27017"),
			Database:    getEnv("MONGODB_DATABASE", "synthoraai"),
			Collection:  getEnv("MONGODB_COLLECTION", "articles"),
			MaxPoolSize: uint64(getEnvInt("MONGODB_MAX_POOL_SIZE", 100)),
			Timeout:     getEnvDuration("MONGODB_TIMEOUT", 10*time.Second),
		},
		AI: AIConfig{
			Provider:    getEnv("AI_PROVIDER", "google"),
			APIKey:      getEnv("GOOGLE_AI_API_KEY", ""),
			APIKeys:     getAPIKeys(),
			Model:       getEnv("GOOGLE_AI_MODEL", "gemini-1.5-pro"),
			MaxTokens:   getEnvInt("AI_MAX_TOKENS", 500),
			Temperature: float32(getEnvFloat("AI_TEMPERATURE", 0.3)),
			Timeout:     getEnvDuration("AI_TIMEOUT", 30*time.Second),
			MaxRetries:  getEnvInt("AI_MAX_RETRIES", 3),
		},
		WebSocket: WebSocketConfig{
			MaxConnections:  getEnvInt("WS_MAX_CONNECTIONS", 10000),
			ReadBufferSize:  getEnvInt("WS_READ_BUFFER_SIZE", 1024),
			WriteBufferSize: getEnvInt("WS_WRITE_BUFFER_SIZE", 1024),
			PingInterval:    getEnvDuration("WS_PING_INTERVAL", 30*time.Second),
			PongWait:        getEnvDuration("WS_PONG_WAIT", 60*time.Second),
			WriteWait:       getEnvDuration("WS_WRITE_WAIT", 10*time.Second),
			MaxMessageSize:  int64(getEnvInt("WS_MAX_MESSAGE_SIZE", 512*1024)),
		},
		GraphQL: GraphQLConfig{
			Enabled:       getEnvBool("GRAPHQL_ENABLED", true),
			Playground:    getEnvBool("GRAPHQL_PLAYGROUND", true),
			Introspection: getEnvBool("GRAPHQL_INTROSPECTION", true),
			MaxComplexity: getEnvInt("GRAPHQL_MAX_COMPLEXITY", 1000),
			MaxDepth:      getEnvInt("GRAPHQL_MAX_DEPTH", 10),
		},
		Sources: SourcesConfig{
			RSS:          parseRSSFeeds(),
			APIs:         parseAPIEndpoints(),
			PollInterval: getEnvDuration("POLL_INTERVAL", 30*time.Second),
			MaxArticles:  getEnvInt("MAX_ARTICLES_PER_POLL", 100),
		},
		Processing: ProcessingConfig{
			EnableAISummary:      getEnvBool("ENABLE_AI_SUMMARY", true),
			EnableSentiment:      getEnvBool("ENABLE_SENTIMENT_ANALYSIS", true),
			EnableClassification: getEnvBool("ENABLE_TOPIC_CLASSIFICATION", true),
			EnableDeduplication:  getEnvBool("ENABLE_DEDUPLICATION", true),
			DedupThreshold:       getEnvFloat("DEDUP_SIMILARITY_THRESHOLD", 0.85),
			WorkerPoolSize:       getEnvInt("WORKER_POOL_SIZE", 20),
			BatchSize:            getEnvInt("BATCH_SIZE", 100),
			ProcessingTimeout:    getEnvDuration("PROCESSING_TIMEOUT", 10*time.Second),
			MaxRetryAttempts:     getEnvInt("MAX_RETRY_ATTEMPTS", 3),
			RetryBackoff:         getEnv("RETRY_BACKOFF", "exponential"),
		},
		Security: SecurityConfig{
			CORS: CORSConfig{
				Enabled: getEnvBool("CORS_ENABLED", true),
				Origins: getEnvSlice("CORS_ORIGINS", []string{"http://localhost:3000"}),
				Methods: getEnvSlice("CORS_METHODS", []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"}),
				Headers: getEnvSlice("CORS_HEADERS", []string{"Content-Type", "Authorization"}),
			},
			JWT: JWTConfig{
				Secret:     getEnv("JWT_SECRET", "change-me-in-production"),
				Expiration: getEnvDuration("JWT_EXPIRATION", 24*time.Hour),
			},
		},
		RateLimit: RateLimitConfig{
			Enabled:  getEnvBool("RATE_LIMIT_ENABLED", true),
			Requests: getEnvInt("RATE_LIMIT_REQUESTS", 100),
			Window:   getEnvDuration("RATE_LIMIT_WINDOW", 1*time.Minute),
			Burst:    getEnvInt("RATE_LIMIT_BURST", 20),
		},
		Prometheus: PrometheusConfig{
			Enabled: getEnvBool("PROMETHEUS_ENABLED", true),
			Port:    getEnvInt("PROMETHEUS_PORT", 9090),
			Path:    getEnv("PROMETHEUS_PATH", "/metrics"),
		},
		Jaeger: JaegerConfig{
			Enabled:      getEnvBool("JAEGER_ENABLED", false),
			Endpoint:     getEnv("JAEGER_ENDPOINT", "http://localhost:14268/api/traces"),
			SamplerType:  getEnv("JAEGER_SAMPLER_TYPE", "probabilistic"),
			SamplerParam: getEnvFloat("JAEGER_SAMPLER_PARAM", 0.1),
		},
	}

	// Load from YAML file if exists
	if configFile := getEnv("CONFIG_FILE", "config.yaml"); configFile != "" {
		if err := loadFromFile(configFile, cfg); err != nil {
			// YAML file is optional, only log warning
			fmt.Printf("Warning: Could not load config file %s: %v\n", configFile, err)
		}
	}

	return cfg, cfg.Validate()
}

// Validate validates the configuration
func (c *Config) Validate() error {
	if c.Service.Port <= 0 || c.Service.Port > 65535 {
		return fmt.Errorf("invalid service port: %d", c.Service.Port)
	}

	if c.Broker.Type != "redis" && c.Broker.Type != "kafka" {
		return fmt.Errorf("unsupported broker type: %s", c.Broker.Type)
	}

	if c.MongoDB.URI == "" {
		return fmt.Errorf("MongoDB URI is required")
	}

	if c.AI.APIKey == "" && len(c.AI.APIKeys) == 0 {
		return fmt.Errorf("at least one AI API key is required")
	}

	return nil
}

// Helper functions for environment variables
func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intVal, err := strconv.Atoi(value); err == nil {
			return intVal
		}
	}
	return defaultValue
}

func getEnvFloat(key string, defaultValue float64) float64 {
	if value := os.Getenv(key); value != "" {
		if floatVal, err := strconv.ParseFloat(value, 64); err == nil {
			return floatVal
		}
	}
	return defaultValue
}

func getEnvBool(key string, defaultValue bool) bool {
	if value := os.Getenv(key); value != "" {
		if boolVal, err := strconv.ParseBool(value); err == nil {
			return boolVal
		}
	}
	return defaultValue
}

func getEnvDuration(key string, defaultValue time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		if duration, err := time.ParseDuration(value); err == nil {
			return duration
		}
	}
	return defaultValue
}

func getEnvSlice(key string, defaultValue []string) []string {
	if value := os.Getenv(key); value != "" {
		return strings.Split(value, ",")
	}
	return defaultValue
}

func getAPIKeys() []string {
	keys := []string{}

	if key := os.Getenv("GOOGLE_AI_API_KEY"); key != "" {
		keys = append(keys, key)
	}

	for i := 1; i <= 10; i++ {
		if key := os.Getenv(fmt.Sprintf("GOOGLE_AI_API_KEY%d", i)); key != "" {
			keys = append(keys, key)
		}
	}

	return keys
}

func parseRSSFeeds() []RSSSource {
	feeds := []RSSSource{}
	feedsStr := getEnv("RSS_FEEDS", "")

	if feedsStr == "" {
		return feeds
	}

	for _, url := range strings.Split(feedsStr, ",") {
		url = strings.TrimSpace(url)
		if url != "" {
			feeds = append(feeds, RSSSource{
				URL:          url,
				Name:         extractDomain(url),
				PollInterval: getEnvDuration("POLL_INTERVAL", 30*time.Second),
			})
		}
	}

	return feeds
}

func parseAPIEndpoints() []APISource {
	apis := []APISource{}
	apisStr := getEnv("API_ENDPOINTS", "")

	if apisStr == "" {
		return apis
	}

	for _, url := range strings.Split(apisStr, ",") {
		url = strings.TrimSpace(url)
		if url != "" {
			headers := make(map[string]string)
			if apiKey := os.Getenv("NEWS_API_KEY"); apiKey != "" {
				headers["X-Api-Key"] = apiKey
			}

			apis = append(apis, APISource{
				URL:          url,
				Name:         extractDomain(url),
				Headers:      headers,
				PollInterval: getEnvDuration("POLL_INTERVAL", 60*time.Second),
			})
		}
	}

	return apis
}

func extractDomain(url string) string {
	parts := strings.Split(url, "//")
	if len(parts) > 1 {
		domain := strings.Split(parts[1], "/")[0]
		return strings.TrimPrefix(domain, "www.")
	}
	return url
}

func loadFromFile(filename string, cfg *Config) error {
	data, err := os.ReadFile(filename)
	if err != nil {
		return err
	}

	return yaml.Unmarshal(data, cfg)
}
