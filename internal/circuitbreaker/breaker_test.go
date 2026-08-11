package circuitbreaker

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

func TestCircuitBreaker_StateTransitions(t *testing.T) {
	rdb := setupTestRedis(t)
	// threshold 3, cooldown 1s
	cb := NewCircuitBreaker(rdb, 3, 1*time.Second)
	backend := fmt.Sprintf("backend_test_%d", time.Now().UnixNano())
	ctx := context.Background()

	// 1. Initial state should be Closed
	initialState, newState, allowed, err := cb.CheckState(ctx, backend)
	if err != nil {
		t.Fatalf("CheckState err: %v", err)
	}
	if newState != StateClosed || !allowed {
		t.Fatalf("Expected Closed and allowed, got %v, allowed=%v", newState, allowed)
	}

	// 2. 3 failures should trip it to Open
	cb.RecordFailure(ctx, backend) // fails=1
	cb.RecordFailure(ctx, backend) // fails=2
	cb.RecordFailure(ctx, backend) // fails=3

	// The next CheckState triggers the transition
	_, newState, allowed, err = cb.CheckState(ctx, backend)
	if err != nil {
		t.Fatalf("CheckState err: %v", err)
	}
	if newState != StateOpen {
		t.Fatalf("Expected state to transition to Open, got %v", newState)
	}

	// 3. Immediately checking state should return Open and disallowed
	_, newState, allowed, err = cb.CheckState(ctx, backend)
	if newState != StateOpen || allowed {
		t.Fatalf("Expected Open and disallowed, got %v, allowed=%v", newState, allowed)
	}

	// 4. Wait for cooldown to expire
	time.Sleep(1200 * time.Millisecond)

	// 5. CheckState should now transition to HalfOpen and claim the single trial
	initialState, newState, allowed, err = cb.CheckState(ctx, backend)
	if initialState != StateOpen || newState != StateHalfOpen || !allowed {
		t.Fatalf("Expected transition Open->HalfOpen and trial allowed. Got %v->%v, allowed=%v", initialState, newState, allowed)
	}

	// 6. Record success should close it
	initialState, newState, err = cb.RecordSuccess(ctx, backend)
	if err != nil {
		t.Fatalf("RecordSuccess err: %v", err)
	}
	if newState != StateClosed {
		t.Fatalf("Expected state to transition to Closed, got %v", newState)
	}
}

func TestCircuitBreaker_HalfOpenFailure(t *testing.T) {
	rdb := setupTestRedis(t)
	cb := NewCircuitBreaker(rdb, 1, 1*time.Second)
	backend := fmt.Sprintf("backend_test_%d", time.Now().UnixNano())
	ctx := context.Background()

	// Trip to open
	cb.RecordFailure(ctx, backend)
	cb.CheckState(ctx, backend)
	
	// Wait cooldown
	time.Sleep(1200 * time.Millisecond)

	// HalfOpen trial
	_, newState, allowed, _ := cb.CheckState(ctx, backend)
	if newState != StateHalfOpen || !allowed {
		t.Fatalf("Expected HalfOpen and allowed, got %v, allowed=%v", newState, allowed)
	}

	// Fail the trial
	_, newState, err := cb.RecordFailure(ctx, backend)
	if err != nil {
		t.Fatalf("RecordFailure err: %v", err)
	}
	if newState != StateOpen {
		t.Fatalf("Expected state to transition back to Open, got %v", newState)
	}
}

func TestCircuitBreaker_Concurrency_SingleTrial(t *testing.T) {
	rdb := setupTestRedis(t)
	cb := NewCircuitBreaker(rdb, 1, 1*time.Second)
	backend := fmt.Sprintf("backend_test_conc_%d", time.Now().UnixNano())
	ctx := context.Background()

	// Trip it
	cb.RecordFailure(ctx, backend)
	cb.CheckState(ctx, backend)
	
	// Wait cooldown
	time.Sleep(1200 * time.Millisecond)

	// Fire 50 concurrent CheckState requests
	// Only ONE should receive `allowed == true`
	var wg sync.WaitGroup
	var allowedCount int32
	routines := 50
	wg.Add(routines)

	for i := 0; i < routines; i++ {
		go func() {
			defer wg.Done()
			_, _, allowed, err := cb.CheckState(ctx, backend)
			if err == nil && allowed {
				atomic.AddInt32(&allowedCount, 1)
			}
		}()
	}

	wg.Wait()

	if allowedCount != 1 {
		t.Fatalf("Expected exactly 1 trial allowed under concurrency, got %d", allowedCount)
	}
}
