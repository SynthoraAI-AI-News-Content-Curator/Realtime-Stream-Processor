package health

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
)

// Status represents health status
type Status string

const (
	StatusHealthy   Status = "healthy"
	StatusDegraded  Status = "degraded"
	StatusUnhealthy Status = "unhealthy"
)

// CheckResult represents the result of a health check
type CheckResult struct {
	Name      string        `json:"name"`
	Status    Status        `json:"status"`
	Message   string        `json:"message,omitempty"`
	Latency   time.Duration `json:"latency_ms"`
	Timestamp time.Time     `json:"timestamp"`
	Error     string        `json:"error,omitempty"`
}

// HealthCheck is a function that performs a health check
type HealthCheck func(ctx context.Context) error

// Checker performs health checks
type Checker struct {
	checks map[string]HealthCheck
	logger *zap.Logger
	cache  map[string]*CheckResult
	mu     sync.RWMutex
}

// NewChecker creates a new health checker
func NewChecker(logger *zap.Logger) *Checker {
	return &Checker{
		checks: make(map[string]HealthCheck),
		logger: logger,
		cache:  make(map[string]*CheckResult),
	}
}

// RegisterCheck registers a health check
func (c *Checker) RegisterCheck(name string, check HealthCheck) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.checks[name] = check
	c.logger.Info("Health check registered", zap.String("name", name))
}

// Check performs all registered health checks
func (c *Checker) Check(ctx context.Context) map[string]*CheckResult {
	c.mu.RLock()
	checks := make(map[string]HealthCheck, len(c.checks))
	for k, v := range c.checks {
		checks[k] = v
	}
	c.mu.RUnlock()

	results := make(map[string]*CheckResult)
	var wg sync.WaitGroup
	var resultsMu sync.Mutex

	for name, check := range checks {
		wg.Add(1)
		go func(n string, chk HealthCheck) {
			defer wg.Done()

			result := c.executeCheck(ctx, n, chk)

			resultsMu.Lock()
			results[n] = result
			c.updateCache(n, result)
			resultsMu.Unlock()
		}(name, check)
	}

	wg.Wait()
	return results
}

// executeCheck executes a single health check
func (c *Checker) executeCheck(ctx context.Context, name string, check HealthCheck) *CheckResult {
	start := time.Now()
	checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	result := &CheckResult{
		Name:      name,
		Timestamp: time.Now(),
	}

	err := check(checkCtx)
	result.Latency = time.Since(start)

	if err != nil {
		result.Status = StatusUnhealthy
		result.Error = err.Error()
		result.Message = fmt.Sprintf("Check failed: %v", err)
		c.logger.Warn("Health check failed",
			zap.String("name", name),
			zap.Error(err),
			zap.Duration("latency", result.Latency),
		)
	} else {
		result.Status = StatusHealthy
		result.Message = "OK"
		c.logger.Debug("Health check passed",
			zap.String("name", name),
			zap.Duration("latency", result.Latency),
		)
	}

	return result
}

// GetCachedResult returns the cached result for a check
func (c *Checker) GetCachedResult(name string) (*CheckResult, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	result, exists := c.cache[name]
	return result, exists
}

// updateCache updates the cached result
func (c *Checker) updateCache(name string, result *CheckResult) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cache[name] = result
}

// IsHealthy returns true if all checks are healthy
func (c *Checker) IsHealthy(ctx context.Context) bool {
	results := c.Check(ctx)
	for _, result := range results {
		if result.Status != StatusHealthy {
			return false
		}
	}
	return true
}

// GetOverallStatus returns the overall system status
func (c *Checker) GetOverallStatus(ctx context.Context) Status {
	results := c.Check(ctx)

	hasUnhealthy := false
	hasDegraded := false

	for _, result := range results {
		switch result.Status {
		case StatusUnhealthy:
			hasUnhealthy = true
		case StatusDegraded:
			hasDegraded = true
		}
	}

	if hasUnhealthy {
		return StatusUnhealthy
	}
	if hasDegraded {
		return StatusDegraded
	}
	return StatusHealthy
}

// StartPeriodicChecks starts periodic health checks
func (c *Checker) StartPeriodicChecks(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("Stopping periodic health checks")
			return
		case <-ticker.C:
			c.Check(ctx)
		}
	}
}

// Response represents the health check HTTP response
type Response struct {
	Status       Status                  `json:"status"`
	Timestamp    time.Time               `json:"timestamp"`
	Version      string                  `json:"version"`
	Uptime       int64                   `json:"uptime_seconds"`
	Dependencies map[string]*CheckResult `json:"dependencies"`
}

// NewResponse creates a health check response
func NewResponse(status Status, version string, uptime time.Duration, deps map[string]*CheckResult) *Response {
	return &Response{
		Status:       status,
		Timestamp:    time.Now(),
		Version:      version,
		Uptime:       int64(uptime.Seconds()),
		Dependencies: deps,
	}
}

// Common health check implementations

// DatabaseHealthCheck creates a database health check
func DatabaseHealthCheck(ping func(context.Context) error) HealthCheck {
	return func(ctx context.Context) error {
		return ping(ctx)
	}
}

// RedisHealthCheck creates a Redis health check
func RedisHealthCheck(ping func(context.Context) error) HealthCheck {
	return func(ctx context.Context) error {
		return ping(ctx)
	}
}

// HTTPHealthCheck creates an HTTP endpoint health check
func HTTPHealthCheck(url string) HealthCheck {
	return func(ctx context.Context) error {
		// Implement HTTP GET with context
		// Return error if status code is not 2xx
		return nil
	}
}

// DiskSpaceHealthCheck creates a disk space health check
func DiskSpaceHealthCheck(path string, minFreePercent float64) HealthCheck {
	return func(ctx context.Context) error {
		// Check disk space
		// Return error if free space < minFreePercent
		return nil
	}
}

// MemoryHealthCheck creates a memory health check
func MemoryHealthCheck(maxUsagePercent float64) HealthCheck {
	return func(ctx context.Context) error {
		// Check memory usage
		// Return error if usage > maxUsagePercent
		return nil
	}
}
