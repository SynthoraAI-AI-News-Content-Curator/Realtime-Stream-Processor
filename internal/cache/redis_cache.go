package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Cache interface defines caching operations
type Cache interface {
	Get(ctx context.Context, key string, dest interface{}) error
	Set(ctx context.Context, key string, value interface{}, ttl time.Duration) error
	Delete(ctx context.Context, key string) error
	Exists(ctx context.Context, key string) (bool, error)
	Invalidate(ctx context.Context, pattern string) error
	GetMulti(ctx context.Context, keys []string) (map[string]interface{}, error)
	SetMulti(ctx context.Context, items map[string]interface{}, ttl time.Duration) error
}

// RedisCache implements caching using Redis
type RedisCache struct {
	client *redis.Client
	logger *zap.Logger
	prefix string
}

// NewRedisCache creates a new Redis cache
func NewRedisCache(client *redis.Client, prefix string, logger *zap.Logger) *RedisCache {
	return &RedisCache{
		client: client,
		logger: logger,
		prefix: prefix,
	}
}

// Get retrieves a value from cache
func (c *RedisCache) Get(ctx context.Context, key string, dest interface{}) error {
	fullKey := c.makeKey(key)

	val, err := c.client.Get(ctx, fullKey).Result()
	if err == redis.Nil {
		return ErrCacheMiss
	}
	if err != nil {
		c.logger.Error("Failed to get from cache",
			zap.String("key", fullKey),
			zap.Error(err),
		)
		return fmt.Errorf("cache get error: %w", err)
	}

	if err := json.Unmarshal([]byte(val), dest); err != nil {
		c.logger.Error("Failed to unmarshal cached value",
			zap.String("key", fullKey),
			zap.Error(err),
		)
		return fmt.Errorf("unmarshal error: %w", err)
	}

	c.logger.Debug("Cache hit", zap.String("key", fullKey))
	return nil
}

// Set stores a value in cache
func (c *RedisCache) Set(ctx context.Context, key string, value interface{}, ttl time.Duration) error {
	fullKey := c.makeKey(key)

	data, err := json.Marshal(value)
	if err != nil {
		c.logger.Error("Failed to marshal value",
			zap.String("key", fullKey),
			zap.Error(err),
		)
		return fmt.Errorf("marshal error: %w", err)
	}

	if err := c.client.Set(ctx, fullKey, data, ttl).Err(); err != nil {
		c.logger.Error("Failed to set cache",
			zap.String("key", fullKey),
			zap.Error(err),
		)
		return fmt.Errorf("cache set error: %w", err)
	}

	c.logger.Debug("Cache set",
		zap.String("key", fullKey),
		zap.Duration("ttl", ttl),
	)
	return nil
}

// Delete removes a value from cache
func (c *RedisCache) Delete(ctx context.Context, key string) error {
	fullKey := c.makeKey(key)

	if err := c.client.Del(ctx, fullKey).Err(); err != nil {
		c.logger.Error("Failed to delete from cache",
			zap.String("key", fullKey),
			zap.Error(err),
		)
		return fmt.Errorf("cache delete error: %w", err)
	}

	c.logger.Debug("Cache deleted", zap.String("key", fullKey))
	return nil
}

// Exists checks if a key exists in cache
func (c *RedisCache) Exists(ctx context.Context, key string) (bool, error) {
	fullKey := c.makeKey(key)

	result, err := c.client.Exists(ctx, fullKey).Result()
	if err != nil {
		return false, fmt.Errorf("cache exists error: %w", err)
	}

	return result > 0, nil
}

// Invalidate removes all keys matching a pattern
func (c *RedisCache) Invalidate(ctx context.Context, pattern string) error {
	fullPattern := c.makeKey(pattern)

	// Use SCAN to find all matching keys
	iter := c.client.Scan(ctx, 0, fullPattern, 0).Iterator()
	keys := []string{}

	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}

	if err := iter.Err(); err != nil {
		c.logger.Error("Failed to scan cache keys",
			zap.String("pattern", fullPattern),
			zap.Error(err),
		)
		return fmt.Errorf("cache scan error: %w", err)
	}

	if len(keys) == 0 {
		return nil
	}

	// Delete all matching keys
	if err := c.client.Del(ctx, keys...).Err(); err != nil {
		c.logger.Error("Failed to invalidate cache",
			zap.String("pattern", fullPattern),
			zap.Int("count", len(keys)),
			zap.Error(err),
		)
		return fmt.Errorf("cache invalidate error: %w", err)
	}

	c.logger.Info("Cache invalidated",
		zap.String("pattern", fullPattern),
		zap.Int("count", len(keys)),
	)
	return nil
}

// GetMulti retrieves multiple values from cache
func (c *RedisCache) GetMulti(ctx context.Context, keys []string) (map[string]interface{}, error) {
	if len(keys) == 0 {
		return make(map[string]interface{}), nil
	}

	fullKeys := make([]string, len(keys))
	for i, key := range keys {
		fullKeys[i] = c.makeKey(key)
	}

	values, err := c.client.MGet(ctx, fullKeys...).Result()
	if err != nil {
		c.logger.Error("Failed to get multiple values from cache",
			zap.Strings("keys", fullKeys),
			zap.Error(err),
		)
		return nil, fmt.Errorf("cache mget error: %w", err)
	}

	result := make(map[string]interface{})
	for i, val := range values {
		if val != nil {
			var data interface{}
			if err := json.Unmarshal([]byte(val.(string)), &data); err == nil {
				result[keys[i]] = data
			}
		}
	}

	return result, nil
}

// SetMulti stores multiple values in cache
func (c *RedisCache) SetMulti(ctx context.Context, items map[string]interface{}, ttl time.Duration) error {
	if len(items) == 0 {
		return nil
	}

	pipe := c.client.Pipeline()

	for key, value := range items {
		fullKey := c.makeKey(key)
		data, err := json.Marshal(value)
		if err != nil {
			c.logger.Warn("Failed to marshal value for multi-set",
				zap.String("key", fullKey),
				zap.Error(err),
			)
			continue
		}
		pipe.Set(ctx, fullKey, data, ttl)
	}

	if _, err := pipe.Exec(ctx); err != nil {
		c.logger.Error("Failed to set multiple values in cache",
			zap.Error(err),
		)
		return fmt.Errorf("cache mset error: %w", err)
	}

	c.logger.Debug("Multiple cache values set",
		zap.Int("count", len(items)),
		zap.Duration("ttl", ttl),
	)
	return nil
}

// makeKey creates a prefixed cache key
func (c *RedisCache) makeKey(key string) string {
	if c.prefix == "" {
		return key
	}
	return fmt.Sprintf("%s:%s", c.prefix, key)
}

// ErrCacheMiss is returned when a key is not found in cache
var ErrCacheMiss = fmt.Errorf("cache miss")

// CachingLayer provides a caching layer with automatic fallback
type CachingLayer struct {
	cache  Cache
	logger *zap.Logger
}

// NewCachingLayer creates a new caching layer
func NewCachingLayer(cache Cache, logger *zap.Logger) *CachingLayer {
	return &CachingLayer{
		cache:  cache,
		logger: logger,
	}
}

// GetOrSet retrieves from cache or computes and stores the value
func (cl *CachingLayer) GetOrSet(
	ctx context.Context,
	key string,
	ttl time.Duration,
	fetchFn func() (interface{}, error),
	dest interface{},
) error {
	// Try to get from cache first
	err := cl.cache.Get(ctx, key, dest)
	if err == nil {
		return nil // Cache hit
	}

	if err != ErrCacheMiss {
		cl.logger.Warn("Cache error, falling back to fetch",
			zap.String("key", key),
			zap.Error(err),
		)
	}

	// Cache miss - fetch the data
	value, err := fetchFn()
	if err != nil {
		return fmt.Errorf("fetch error: %w", err)
	}

	// Store in cache (fire and forget)
	go func() {
		cacheCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := cl.cache.Set(cacheCtx, key, value, ttl); err != nil {
			cl.logger.Warn("Failed to cache value",
				zap.String("key", key),
				zap.Error(err),
			)
		}
	}()

	// Copy value to dest
	if dest != nil {
		data, err := json.Marshal(value)
		if err != nil {
			return fmt.Errorf("marshal error: %w", err)
		}
		if err := json.Unmarshal(data, dest); err != nil {
			return fmt.Errorf("unmarshal error: %w", err)
		}
	}

	return nil
}

// Warm warms up the cache with pre-computed values
func (cl *CachingLayer) Warm(ctx context.Context, items map[string]interface{}, ttl time.Duration) error {
	return cl.cache.SetMulti(ctx, items, ttl)
}

// CacheKeyBuilder helps build consistent cache keys
type CacheKeyBuilder struct {
	namespace string
}

// NewCacheKeyBuilder creates a new cache key builder
func NewCacheKeyBuilder(namespace string) *CacheKeyBuilder {
	return &CacheKeyBuilder{namespace: namespace}
}

// ArticleByID builds a cache key for article by ID
func (b *CacheKeyBuilder) ArticleByID(id string) string {
	return fmt.Sprintf("%s:article:%s", b.namespace, id)
}

// ArticleByURL builds a cache key for article by URL
func (b *CacheKeyBuilder) ArticleByURL(url string) string {
	return fmt.Sprintf("%s:article:url:%s", b.namespace, url)
}

// ArticleList builds a cache key for article list
func (b *CacheKeyBuilder) ArticleList(limit, offset int, filters map[string]string) string {
	key := fmt.Sprintf("%s:articles:list:l%d:o%d", b.namespace, limit, offset)
	for k, v := range filters {
		key += fmt.Sprintf(":%s=%s", k, v)
	}
	return key
}

// Statistics builds a cache key for statistics
func (b *CacheKeyBuilder) Statistics() string {
	return fmt.Sprintf("%s:stats", b.namespace)
}

// TrendingTopics builds a cache key for trending topics
func (b *CacheKeyBuilder) TrendingTopics() string {
	return fmt.Sprintf("%s:trending:topics", b.namespace)
}
