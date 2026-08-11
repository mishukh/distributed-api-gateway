package ratelimit

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func setupTestRedis(t *testing.T) *redis.Client {
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Skipf("Skipping test, Redis not available: %v", err)
	}
	return rdb
}

func TestTokenBucket_BurstAndRefill(t *testing.T) {
	rdb := setupTestRedis(t)
	// high rate: 100 per second, capacity 5
	tb := NewTokenBucket(rdb, 100.0, 5)
	key := fmt.Sprintf("test_burst_%d", time.Now().UnixNano())

	ctx := context.Background()

	// 1. Should allow exactly capacity (5) requests in a burst
	for i := 0; i < 5; i++ {
		allowed, remaining, err := tb.Allow(ctx, key)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if !allowed {
			t.Fatalf("Expected request %d to be allowed", i)
		}
		if remaining != int64(4-i) {
			t.Errorf("Expected remaining %d, got %d", 4-i, remaining)
		}
	}

	// 2. The 6th request should be rejected immediately
	allowed, _, err := tb.Allow(ctx, key)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if allowed {
		t.Fatal("Expected 6th request to be rejected")
	}

	// 3. Refill correctly after waiting
	// Wait 20ms. Since rate is 100/s (1 token per 10ms), 20ms should refill ~2 tokens
	time.Sleep(25 * time.Millisecond)

	allowed, _, err = tb.Allow(ctx, key)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if !allowed {
		t.Fatal("Expected request to be allowed after refill")
	}
}

func TestTokenBucket_Concurrency(t *testing.T) {
	rdb := setupTestRedis(t)
	
	// low capacity, we want exactly 5 to pass out of 50 concurrent requests
	capacity := int64(5)
	tb := NewTokenBucket(rdb, 1.0, capacity) 
	key := fmt.Sprintf("test_concurrent_%d", time.Now().UnixNano())

	ctx := context.Background()
	
	var wg sync.WaitGroup
	var allowedCount int32
	
	routines := 50
	wg.Add(routines)

	// Fire all concurrently
	for i := 0; i < routines; i++ {
		go func() {
			defer wg.Done()
			allowed, _, err := tb.Allow(ctx, key)
			if err == nil && allowed {
				atomic.AddInt32(&allowedCount, 1)
			}
		}()
	}

	wg.Wait()

	if allowedCount != int32(capacity) {
		t.Fatalf("Expected exactly %d allowed requests under concurrency, got %d", capacity, allowedCount)
	}
}
