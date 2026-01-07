package algorithms

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Memory intensive sliding window rate limiter implementation. Stores each request timestamp in a sorted set in Redis.

type SlidingWindowLogRateLimiter struct {
	redisClient *redis.Client
	limit       int
	timeWindow  time.Duration
}

// Lua script for atomic rate limiting. Redis is fundamentally single-threaded for command execution.
// Redis blocks ALL other commands while executing a Lua script
const rateLimitScript = `
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])

local clearBefore = now - window

-- Remove old entries
redis.call('ZREMRANGEBYSCORE', key, 0, clearBefore)

-- Count current requests
local current = redis.call('ZCARD', key)

if current < limit then
    -- Add new request
    redis.call('ZADD', key, now, now)
    redis.call('EXPIRE', key, window / 1000 + 1)
    return {1, limit - current - 1}  -- {allowed, remaining}
else
    return {0, 0}  -- {not allowed, 0 remaining}
end
`

func NewSlidingWindowLogRateLimiter(client *redis.Client, limit int, windowSize time.Duration) *SlidingWindowLogRateLimiter {
	return &SlidingWindowLogRateLimiter{
		redisClient: client,
		limit:       limit,
		timeWindow:  windowSize,
	}
}

func (rl *SlidingWindowLogRateLimiter) MakeRequest(ctx context.Context, key string, timestamp time.Time) bool {
	redisKey := fmt.Sprintf("rate_limit:%s", key)
	now := timestamp.UnixMilli()
	windowMs := rl.timeWindow.Milliseconds()

	result, err := redis.NewScript(rateLimitScript).Run(
		ctx,
		rl.redisClient,
		[]string{redisKey},
		now,
		windowMs,
		rl.limit,
	).Result()

	if err != nil {
		return false
	}

	// Result is [allowed, remaining]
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

func (rl *SlidingWindowLogRateLimiter) RemainingRequests(ctx context.Context, key string, timestamp time.Time) int {
	redisKey := fmt.Sprintf("rate_limit:%s", key)
	windowStart := timestamp.Add(-rl.timeWindow).UnixMilli()

	// Remove old entries
	rl.redisClient.ZRemRangeByScore(
		ctx,
		redisKey,
		"0",
		fmt.Sprintf("%d", windowStart),
	)

	// Count current requests
	count, err := rl.redisClient.ZCard(ctx, redisKey).Result()
	if err != nil {
		return 0
	}

	remaining := rl.limit - int(count)
	if remaining < 0 {
		return 0
	}

	return remaining
}
