package algorithms

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// FixedWindowRateLimiter For a given time, round to the nearest minute and check if that key exists in Redis.
// If it does, increment the count. If it doesn't, set the count to 1 and set an expiration
// for the key to be the length of the time window.
// If the count exceeds the limit, reject the request.
type FixedWindowRateLimiter struct {
	redisClient *redis.Client
	timeWindow  int // in seconds
	limit       int // max requests allowed in the time window
}

// GetWindowKey returns the Redis key for the given time window. Takes unix timestamp as input.
func (f *FixedWindowRateLimiter) GetWindowKey(key string, timestamp int64) string {
	return key + ":" + strconv.FormatInt(timestamp-(timestamp%int64(f.timeWindow)), 10)
}

func (f *FixedWindowRateLimiter) MakeRequest(ctx context.Context, key string, timestamp time.Time) bool {
	windowKey := f.GetWindowKey(key, timestamp.Unix())
	// Check if the key exists
	count, err := f.redisClient.Get(ctx, windowKey).Int()
	if err != nil && !errors.Is(err, redis.Nil) {
		// Handle error (e.g., log it)
		return false
	}
	if errors.Is(err, redis.Nil) {
		// Key does not exist, set it to 1 with expiration
		err = f.redisClient.Set(ctx, windowKey, 1, time.Duration(f.timeWindow)*time.Second).Err()
		if err != nil {
			// Handle error (e.g., log it)
			return false
		}
	}
	if count >= f.limit {
		// Rate limit exceeded
		return false
	}
	// Increment the count
	err = f.redisClient.Incr(ctx, windowKey).Err() // Redis is fundamentally single-threaded for command execution. so this atomic and no other client can update it.
	if err != nil {
		// Handle error (e.g., log it)
		return false
	}
	return true
}

func (f *FixedWindowRateLimiter) RemainingRequests(ctx context.Context, key string, timestamp time.Time) int {
	windowKey := f.GetWindowKey(key, timestamp.Unix())
	count, err := f.redisClient.Get(ctx, windowKey).Int()
	if err != nil && !errors.Is(err, redis.Nil) {
		// Handle error (e.g., log it)
		return 0
	}
	if errors.Is(err, redis.Nil) {
		// Key does not exist, all requests are remaining
		return f.limit
	}
	remaining := f.limit - count
	if remaining < 0 {
		return 0
	}
	return remaining
}

// The main disadvantage of Fixed Window Rate Limiting is the potential for burst traffic at the edges of time windows.
// For example, if a user makes requests at the end of one window and the beginning of the next, they could exceed the limit.
// This can lead to uneven distribution of requests and potential overload on the system.
