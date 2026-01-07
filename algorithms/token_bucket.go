package algorithms

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

//How Token Bucket Works
//Think of it as a bucket that:
//
//Holds tokens (up to a maximum capacity)
//Tokens refill at a constant rate
//Each request consumes one (or more) tokens
//Requests are allowed only if enough tokens are available

type SimpleTokenBucket struct {
	client     *redis.Client
	capacity   int
	refillRate float64
}

func NewSimpleTokenBucket(client *redis.Client, capacity int, refillRate float64) *SimpleTokenBucket {
	return &SimpleTokenBucket{
		client:     client,
		capacity:   capacity,
		refillRate: refillRate,
	}
}

func (rl *SimpleTokenBucket) MakeRequest(ctx context.Context, key string, timestamp time.Time) bool {
	redisKey := fmt.Sprintf("rate_limit:token_bucket:%s", key)
	now := float64(timestamp.UnixMilli()) / 1000.0

	// Get current state
	bucket, err := rl.client.HMGet(ctx, redisKey, "tokens", "last_refill").Result()

	tokens := float64(rl.capacity)
	lastRefill := now

	// Parse existing state
	if err == nil && bucket[0] != nil {
		if t, ok := bucket[0].(string); ok {
			if parsed, err := strconv.ParseFloat(t, 64); err == nil {
				tokens = parsed
			}
		}
		if bucket[1] != nil {
			if t, ok := bucket[1].(string); ok {
				if parsed, err := strconv.ParseFloat(t, 64); err == nil {
					lastRefill = parsed
				}
			}
		}
	}

	// Calculate tokens to add
	timeElapsed := now - lastRefill
	tokensToAdd := timeElapsed * rl.refillRate
	tokens = min(float64(rl.capacity), tokens+tokensToAdd)

	// Check if enough tokens
	if tokens >= 1.0 {
		tokens -= 1.0

		// Update state
		rl.client.HMSet(ctx, redisKey, map[string]interface{}{
			"tokens":      fmt.Sprintf("%f", tokens),
			"last_refill": fmt.Sprintf("%f", now),
		})
		rl.client.Expire(ctx, redisKey, time.Hour)

		return true
	}

	return false
}

func (rl *SimpleTokenBucket) RemainingRequests(ctx context.Context, key string, timestamp time.Time) int {
	redisKey := fmt.Sprintf("rate_limit:token_bucket:%s", key)
	now := float64(timestamp.UnixMilli()) / 1000.0

	bucket, err := rl.client.HMGet(ctx, redisKey, "tokens", "last_refill").Result()
	if err != nil {
		return rl.capacity
	}

	tokens := float64(rl.capacity)
	lastRefill := now

	if bucket[0] != nil {
		if t, ok := bucket[0].(string); ok {
			if parsed, err := strconv.ParseFloat(t, 64); err == nil {
				tokens = parsed
			}
		}
	}

	if bucket[1] != nil {
		if t, ok := bucket[1].(string); ok {
			if parsed, err := strconv.ParseFloat(t, 64); err == nil {
				lastRefill = parsed
			}
		}
	}

	timeElapsed := now - lastRefill
	tokensToAdd := timeElapsed * rl.refillRate
	tokens = min(float64(rl.capacity), tokens+tokensToAdd)

	return int(tokens)
}
