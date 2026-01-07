package algorithms

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/redis/go-redis/v9"
)

// This is less memory intensive sliding window rate limiter implementation.
// This is more of an approximation of sliding window algorithm using two fixed windows.
// We maintain counts for the current and previous windows and calculate the weighted sum based on the elapsed time in the current window.
// Example : If the time window is 1 minute and the limit is 100 requests per minute and the current window is 45 seconds into the minute,
// we take the full count of the current window and (60 - 45) which is 25 percent of the previous window's count to determine if the request should be allowed.

//Weight for previous window = (window_size - elapsed_time_in_current) / window_size
//= (60 - 45) / 60
//= 15 / 60
//= 0.25
//
//Approximate count = (previous_count × weight) + current_count
//= (70 × 0.25) + 30
//= 17.5 + 30
//= 47.5 requests
//
//Since 47.5 < 100, request is ALLOWED

type SlidingWindowCounterRateLimiter struct {
	client     *redis.Client
	limit      int
	windowSize time.Duration
	luaScript  *redis.Script
}

// Lua script for atomic sliding window counter
const slidingWindowScript = `
local current_key = KEYS[1]
local previous_key = KEYS[2]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local current_window_start = tonumber(ARGV[4])

-- Get counts from both windows
local current_count = tonumber(redis.call('GET', current_key) or "0")
local previous_count = tonumber(redis.call('GET', previous_key) or "0")

-- Calculate elapsed time in current window
local elapsed_in_current = now - current_window_start

-- Calculate weight for previous window
local weight = (window - elapsed_in_current) / window

-- Calculate approximate request count in sliding window
local approximate_count = math.floor(previous_count * weight + current_count)

-- Check if under limit
if approximate_count < limit then
    -- Increment current window counter
    redis.call('INCR', current_key)
    redis.call('EXPIRE', current_key, window * 2)  -- Keep for 2 windows
    return {1, limit - approximate_count - 1}  -- {allowed, remaining}
else
    return {0, 0}  -- {not allowed, 0 remaining}
end
`

func NewSlidingWindowCounterRateLimiter(client *redis.Client, limit int, windowSize time.Duration) *SlidingWindowCounterRateLimiter {
	return &SlidingWindowCounterRateLimiter{
		client:     client,
		limit:      limit,
		windowSize: windowSize,
		luaScript:  redis.NewScript(slidingWindowScript),
	}
}

func (rl *SlidingWindowCounterRateLimiter) MakeRequest(ctx context.Context, key string, timestamp time.Time) bool {
	windowSizeSeconds := int64(rl.windowSize.Seconds())
	now := timestamp.Unix()

	// Calculate current and previous window boundaries
	currentWindowStart := (now / windowSizeSeconds) * windowSizeSeconds
	previousWindowStart := currentWindowStart - windowSizeSeconds

	// Create Redis keys for current and previous windows
	currentKey := fmt.Sprintf("rate_limit:%s:%d", key, currentWindowStart)
	previousKey := fmt.Sprintf("rate_limit:%s:%d", key, previousWindowStart)

	// Execute Lua script
	result, err := rl.luaScript.Run(
		ctx,
		rl.client,
		[]string{currentKey, previousKey},
		now,
		windowSizeSeconds,
		rl.limit,
		currentWindowStart,
	).Result()

	if err != nil {
		return false
	}

	// Parse result
	resultSlice, ok := result.([]interface{})
	if !ok || len(resultSlice) < 1 {
		return false
	}

	allowed, ok := resultSlice[0].(int64)
	if !ok {
		return false
	}

	return allowed == 1
}

func (rl *SlidingWindowCounterRateLimiter) RemainingRequests(ctx context.Context, key string, timestamp time.Time) int {
	windowSizeSeconds := int64(rl.windowSize.Seconds())
	now := timestamp.Unix()

	// Calculate current and previous window boundaries
	currentWindowStart := (now / windowSizeSeconds) * windowSizeSeconds
	previousWindowStart := currentWindowStart - windowSizeSeconds

	// Create Redis keys
	currentKey := fmt.Sprintf("rate_limit:%s:%d", key, currentWindowStart)
	previousKey := fmt.Sprintf("rate_limit:%s:%d", key, previousWindowStart)

	// Get counts from both windows
	pipe := rl.client.Pipeline()
	currentCmd := pipe.Get(ctx, currentKey)
	previousCmd := pipe.Get(ctx, previousKey)
	_, err := pipe.Exec(ctx)

	currentCount := 0
	previousCount := 0

	if err == nil {
		if val, err := currentCmd.Int(); err == nil {
			currentCount = val
		}
		if val, err := previousCmd.Int(); err == nil {
			previousCount = val
		}
	}

	// Calculate elapsed time in current window
	elapsedInCurrent := float64(now - currentWindowStart)

	// Calculate weight for previous window
	weight := (float64(windowSizeSeconds) - elapsedInCurrent) / float64(windowSizeSeconds)

	// Calculate approximate count
	approximateCount := int(math.Floor(float64(previousCount)*weight)) + currentCount

	remaining := rl.limit - approximateCount
	if remaining < 0 {
		return 0
	}

	return remaining
}
