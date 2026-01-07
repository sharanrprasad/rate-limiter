package algorithms

import (
	"context"
	"time"
)

type RateLimiter interface {
	MakeRequest(ctx context.Context, key string, timestamp time.Time) bool
	RemainingRequests(ctx context.Context, key string, time time.Time) int
}
