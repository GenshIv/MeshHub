package http

import (
	"sync"
	"time"
)

// RateLimiter implements a sliding window rate limiter per source IP.
type RateLimiter struct {
	mu         sync.Mutex
	requests   map[string][]time.Time // IP -> timestamps of recent requests
	windowSize time.Duration          // Sliding window size (e.g., 1 minute)
	maxCount   int                    // Maximum requests allowed within the window
}

// NewRateLimiter creates a new rate limiter with the specified window and limit.
func NewRateLimiter(windowSize time.Duration, maxCount int) *RateLimiter {
	return &RateLimiter{
		requests:   make(map[string][]time.Time),
		windowSize: windowSize,
		maxCount:   maxCount,
	}
}

// Allow checks if a request from the given IP is allowed under the rate limit.
// Returns true if allowed, false if the limit has been exceeded.
// Cleanup of expired entries is performed on each call to ensure bounded memory usage.
func (rl *RateLimiter) Allow(ip string, now time.Time) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	// Clean up expired entries before checking rate limit
	rl.cleanupLocked(now)

	return rl.allowLocked(ip, now)
}

// allowLocked is the internal locked version of Allow. Caller must hold rl.mu.
func (rl *RateLimiter) allowLocked(ip string, now time.Time) bool {
	cutoff := now.Add(-rl.windowSize)

	// Get existing timestamps for this IP and prune old entries
	timestamps := rl.requests[ip]
	pruned := make([]time.Time, 0, len(timestamps))
	for _, t := range timestamps {
		if t.After(cutoff) {
			pruned = append(pruned, t)
		}
	}

	// Check if adding this request would exceed the limit
	if len(pruned) >= rl.maxCount {
		rl.requests[ip] = pruned
		return false
	}

	// Allow the request and record it
	pruned = append(pruned, now)
	rl.requests[ip] = pruned
	return true
}

// cleanupLocked removes stale entries for IPs that haven't made requests recently.
// Caller must hold rl.mu.
func (rl *RateLimiter) cleanupLocked(now time.Time) {
	cutoff := now.Add(-rl.windowSize)
	for ip, timestamps := range rl.requests {
		// Find the most recent request for this IP
		if len(timestamps) == 0 || timestamps[len(timestamps)-1].Before(cutoff) {
			delete(rl.requests, ip)
		}
	}
}
