package middleware

import (
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/lukmi/messaging-service/internal/response"
)

const maxRateLimitEntries = 10000

type rateLimitEntry struct {
	windowStart time.Time
	requests    int
}

type requestLimiter struct {
	mu      sync.Mutex
	entries map[string]rateLimitEntry
	limit   int
	window  time.Duration
}

func newRequestLimiter(limit int, window time.Duration) *requestLimiter {
	if limit <= 0 {
		limit = 600
	}
	if window <= 0 {
		window = time.Minute
	}
	return &requestLimiter{
		entries: make(map[string]rateLimitEntry),
		limit:   limit,
		window:  window,
	}
}

func (l *requestLimiter) allow(key string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	entry, exists := l.entries[key]
	if exists && now.Sub(entry.windowStart) >= l.window {
		entry = rateLimitEntry{windowStart: now}
		exists = false
	}
	if !exists {
		if len(l.entries) >= maxRateLimitEntries {
			for existingKey, existingEntry := range l.entries {
				if now.Sub(existingEntry.windowStart) >= l.window {
					delete(l.entries, existingKey)
				}
			}
			if len(l.entries) >= maxRateLimitEntries {
				return false
			}
		}
		entry = rateLimitEntry{windowStart: now}
	}
	if entry.requests >= l.limit {
		return false
	}
	entry.requests++
	l.entries[key] = entry
	return true
}

func RateLimitByIP(requestsPerMinute int) func(http.Handler) http.Handler {
	limiter := newRequestLimiter(requestsPerMinute, time.Minute)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
				next.ServeHTTP(w, r)
				return
			}
			host, _, err := net.SplitHostPort(r.RemoteAddr)
			if err != nil {
				host = r.RemoteAddr
			}
			if !limiter.allow(host, time.Now()) {
				rejectRateLimited(w)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func RateLimitByUser(requestsPerMinute int) func(http.Handler) http.Handler {
	limiter := newRequestLimiter(requestsPerMinute, time.Minute)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			userID := GetUserID(r.Context())
			if userID != "" && !limiter.allow(userID, time.Now()) {
				rejectRateLimited(w)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func rejectRateLimited(w http.ResponseWriter) {
	w.Header().Set("Retry-After", strconv.Itoa(int(time.Minute/time.Second)))
	response.Error(w, http.StatusTooManyRequests, "rate limit exceeded; retry after 60 seconds")
}
