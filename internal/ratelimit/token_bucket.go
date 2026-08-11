package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// TokenBucket applies rate limiting using a Lua script in Redis for atomicity.
type TokenBucket struct {
	client   *redis.Client
	rate     float64 // tokens per second
	capacity int64   // maximum tokens
}

func NewTokenBucket(client *redis.Client, rate float64, capacity int64) *TokenBucket {
	return &TokenBucket{
		client:   client,
		rate:     rate,
		capacity: capacity,
	}
}

// TokenBucketLuaScript implements the token bucket algorithm.
// KEYS[1]: rate limit key (e.g., "ratelimit:user:123")
// ARGV[1]: rate (tokens per millisecond)
// ARGV[2]: capacity (max tokens)
// ARGV[3]: current time in milliseconds
// ARGV[4]: requested tokens (default 1)
//
// Returns: {allowed (1 or 0), remaining tokens}
const TokenBucketLuaScript = `
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local bucket = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if not tokens or not last_refill then
    tokens = capacity
    last_refill = now
else
    local elapsed = math.max(0, now - last_refill)
    local refill = elapsed * rate
    tokens = math.min(capacity, tokens + refill)
end

local allowed = 0
if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
end

-- Save the updated state
redis.call("HMSET", key, "tokens", tokens, "last_refill", now)
-- Expire the key if it's inactive (e.g., capacity / rate + some buffer)
-- For simplicity, let's just set a fixed TTL like 1 minute
redis.call("EXPIRE", key, 60)

return {allowed, math.floor(tokens)}
`

// Allow checks if the request is allowed for the given key.
func (tb *TokenBucket) Allow(ctx context.Context, key string) (bool, int64, error) {
	nowMs := time.Now().UnixMilli()
	// Convert rate (tokens/sec) to tokens/ms
	rateMs := tb.rate / 1000.0

	result, err := tb.client.Eval(ctx, TokenBucketLuaScript, []string{key}, rateMs, tb.capacity, nowMs, 1).Result()
	if err != nil {
		return false, 0, fmt.Errorf("redis eval error: %w", err)
	}

	resArr, ok := result.([]interface{})
	if !ok || len(resArr) != 2 {
		return false, 0, fmt.Errorf("unexpected lua result format")
	}

	allowedInt, ok := resArr[0].(int64)
	if !ok {
		return false, 0, fmt.Errorf("unexpected type for allowed")
	}

	// Lua numbers are returned as int64, even if they have decimals, unless we use strings.
	// But tokens is a float inside Lua (due to refill calculation). 
	// We might lose precision or it might be parsed as string/int.
	// Actually go-redis converts lua numbers to int64.
	remainingInt, ok := resArr[1].(int64)
	if !ok {
		// It might be parsed as string depending on lua math
		return false, 0, fmt.Errorf("unexpected type for remaining tokens")
	}

	return allowedInt == 1, remainingInt, nil
}
