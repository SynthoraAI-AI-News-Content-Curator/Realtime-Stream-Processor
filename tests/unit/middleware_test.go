package unit

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// MockRateLimiter implements a token bucket rate limiter for testing
type MockRateLimiter struct {
	tokens         int
	maxTokens      int
	refillRate     int
	refillInterval time.Duration
	mu             sync.Mutex
	lastRefill     time.Time
}

func NewMockRateLimiter(maxTokens, refillRate int, refillInterval time.Duration) *MockRateLimiter {
	return &MockRateLimiter{
		tokens:         maxTokens,
		maxTokens:      maxTokens,
		refillRate:     refillRate,
		refillInterval: refillInterval,
		lastRefill:     time.Now(),
	}
}

func (rl *MockRateLimiter) Allow() bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	// Refill tokens based on time elapsed
	now := time.Now()
	elapsed := now.Sub(rl.lastRefill)
	periods := int(elapsed / rl.refillInterval)

	if periods > 0 {
		rl.tokens = min(rl.maxTokens, rl.tokens+(periods*rl.refillRate))
		rl.lastRefill = now
	}

	if rl.tokens > 0 {
		rl.tokens--
		return true
	}

	return false
}

func (rl *MockRateLimiter) TokensRemaining() int {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	return rl.tokens
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// RateLimitMiddleware creates a rate limiting middleware
func RateLimitMiddleware(limiter *MockRateLimiter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !limiter.Allow() {
				http.Error(w, "Rate limit exceeded", http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// CORSMiddleware adds CORS headers
func CORSMiddleware(allowedOrigins []string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")

			// Check if origin is allowed
			allowed := false
			for _, allowedOrigin := range allowedOrigins {
				if allowedOrigin == "*" || allowedOrigin == origin {
					allowed = true
					break
				}
			}

			if allowed {
				if origin != "" {
					w.Header().Set("Access-Control-Allow-Origin", origin)
				} else if len(allowedOrigins) > 0 {
					w.Header().Set("Access-Control-Allow-Origin", allowedOrigins[0])
				}
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
				w.Header().Set("Access-Control-Max-Age", "86400")
			}

			if r.Method == "OPTIONS" {
				w.WriteHeader(http.StatusOK)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

// LoggingMiddleware logs HTTP requests
type MockLogger struct {
	entries []string
	mu      sync.Mutex
}

func (l *MockLogger) Log(entry string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, entry)
}

func (l *MockLogger) GetEntries() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string{}, l.entries...)
}

func LoggingMiddleware(logger *MockLogger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()

			// Create a response writer wrapper to capture status code
			wrapped := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}

			next.ServeHTTP(wrapped, r)

			duration := time.Since(start)
			entry := fmt.Sprintf("%s %s %d %v", r.Method, r.URL.Path, wrapped.statusCode, duration)
			logger.Log(entry)
		})
	}
}

type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

func TestRateLimiter(t *testing.T) {
	t.Run("Allow requests within limit", func(t *testing.T) {
		limiter := NewMockRateLimiter(10, 5, time.Second)

		// Should allow 10 requests
		for i := 0; i < 10; i++ {
			assert.True(t, limiter.Allow(), "Request %d should be allowed", i+1)
		}

		// 11th request should be blocked
		assert.False(t, limiter.Allow(), "11th request should be blocked")
	})

	t.Run("Token refill", func(t *testing.T) {
		limiter := NewMockRateLimiter(5, 5, 100*time.Millisecond)

		// Consume all tokens
		for i := 0; i < 5; i++ {
			limiter.Allow()
		}

		// Should be blocked
		assert.False(t, limiter.Allow())

		// Wait for refill
		time.Sleep(150 * time.Millisecond)

		// Should have tokens again
		assert.True(t, limiter.Allow())
	})

	t.Run("Tokens remaining", func(t *testing.T) {
		limiter := NewMockRateLimiter(10, 5, time.Second)

		assert.Equal(t, 10, limiter.TokensRemaining())

		limiter.Allow()
		assert.Equal(t, 9, limiter.TokensRemaining())

		for i := 0; i < 4; i++ {
			limiter.Allow()
		}
		assert.Equal(t, 5, limiter.TokensRemaining())
	})
}

func TestRateLimitMiddleware(t *testing.T) {
	limiter := NewMockRateLimiter(3, 1, time.Second)

	handler := RateLimitMiddleware(limiter)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}))

	t.Run("Allow requests within limit", func(t *testing.T) {
		for i := 0; i < 3; i++ {
			req := httptest.NewRequest("GET", "/test", nil)
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)

			assert.Equal(t, http.StatusOK, rr.Code)
		}
	})

	t.Run("Block requests over limit", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/test", nil)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusTooManyRequests, rr.Code)
		assert.Contains(t, rr.Body.String(), "Rate limit exceeded")
	})
}

func TestCORSMiddleware(t *testing.T) {
	handler := CORSMiddleware([]string{"https://example.com", "https://api.example.com"})(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	)

	t.Run("Allowed origin", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/test", nil)
		req.Header.Set("Origin", "https://example.com")
		rr := httptest.NewRecorder()

		handler.ServeHTTP(rr, req)

		assert.Equal(t, "https://example.com", rr.Header().Get("Access-Control-Allow-Origin"))
		assert.Equal(t, "GET, POST, PUT, DELETE, OPTIONS", rr.Header().Get("Access-Control-Allow-Methods"))
	})

	t.Run("Wildcard origin", func(t *testing.T) {
		wildcardHandler := CORSMiddleware([]string{"*"})(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
			}),
		)

		req := httptest.NewRequest("GET", "/test", nil)
		req.Header.Set("Origin", "https://any-origin.com")
		rr := httptest.NewRecorder()

		wildcardHandler.ServeHTTP(rr, req)

		assert.Equal(t, "https://any-origin.com", rr.Header().Get("Access-Control-Allow-Origin"))
	})

	t.Run("OPTIONS preflight request", func(t *testing.T) {
		req := httptest.NewRequest("OPTIONS", "/test", nil)
		req.Header.Set("Origin", "https://example.com")
		rr := httptest.NewRecorder()

		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)
	})

	t.Run("Disallowed origin", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/test", nil)
		req.Header.Set("Origin", "https://evil.com")
		rr := httptest.NewRecorder()

		handler.ServeHTTP(rr, req)

		assert.Empty(t, rr.Header().Get("Access-Control-Allow-Origin"))
	})
}

func TestLoggingMiddleware(t *testing.T) {
	logger := &MockLogger{entries: make([]string, 0)}

	handler := LoggingMiddleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}))

	t.Run("Log successful request", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/test", nil)
		rr := httptest.NewRecorder()

		handler.ServeHTTP(rr, req)

		entries := logger.GetEntries()
		assert.Equal(t, 1, len(entries))
		assert.Contains(t, entries[0], "GET /test 200")
	})

	t.Run("Log multiple requests", func(t *testing.T) {
		req1 := httptest.NewRequest("POST", "/articles", nil)
		req2 := httptest.NewRequest("GET", "/health", nil)

		rr1 := httptest.NewRecorder()
		rr2 := httptest.NewRecorder()

		handler.ServeHTTP(rr1, req1)
		handler.ServeHTTP(rr2, req2)

		entries := logger.GetEntries()
		assert.GreaterOrEqual(t, len(entries), 2)
	})
}

func TestMiddlewareChaining(t *testing.T) {
	limiter := NewMockRateLimiter(10, 5, time.Second)
	logger := &MockLogger{entries: make([]string, 0)}

	// Chain multiple middleware
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	chainedHandler := LoggingMiddleware(logger)(
		RateLimitMiddleware(limiter)(
			CORSMiddleware([]string{"*"})(handler),
		),
	)

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Origin", "https://example.com")
	rr := httptest.NewRecorder()

	chainedHandler.ServeHTTP(rr, req)

	// Check all middleware executed
	assert.Equal(t, http.StatusOK, rr.Code)
	assert.NotEmpty(t, rr.Header().Get("Access-Control-Allow-Origin"))
	assert.Greater(t, len(logger.GetEntries()), 0)
	assert.Equal(t, 9, limiter.TokensRemaining())
}

func BenchmarkRateLimiterAllow(b *testing.B) {
	limiter := NewMockRateLimiter(1000000, 1000, time.Second)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		limiter.Allow()
	}
}

func BenchmarkCORSMiddleware(b *testing.B) {
	handler := CORSMiddleware([]string{"*"})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Origin", "https://example.com")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
	}
}

func BenchmarkLoggingMiddleware(b *testing.B) {
	logger := &MockLogger{entries: make([]string, 0)}
	handler := LoggingMiddleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("GET", "/test", nil)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
	}
}
