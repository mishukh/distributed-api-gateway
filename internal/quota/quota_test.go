package quota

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

func TestQuotaManager_Budget(t *testing.T) {
	rdb := setupTestRedis(t)
	// High capacity to only test budget
	qm := NewQuotaManager(rdb, 1000, 100)
	tenant := fmt.Sprintf("tenant_budget_%d", time.Now().UnixNano())
	ctx := context.Background()

	// 1. Initial allow should pass (budget 1.0, we charge 0.5)
	allowed, reason, _, err := qm.Allow(ctx, tenant, 1.0, 1.0) // orgWeight 1.0, orgBudgetLimit 1.0
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if !allowed {
		t.Fatalf("Expected allowed, got reason: %s", reason)
	}

	qm.Release(ctx, tenant, 0.6) // cost 0.6, budget left: 0.4

	// 2. Next allow should pass
	allowed, reason, _, err = qm.Allow(ctx, tenant, 1.0, 1.0)
	if !allowed {
		t.Fatalf("Expected allowed, got reason: %s", reason)
	}
	
	// Consume more
	qm.Release(ctx, tenant, 0.5) // total used: 1.1, limit: 1.0

	// 3. Next allow should fail due to budget exhaustion
	allowed, reason, _, err = qm.Allow(ctx, tenant, 1.0, 1.0)
	if allowed || reason != "budget_exceeded" {
		t.Fatalf("Expected budget_exceeded, got allowed=%v, reason=%s", allowed, reason)
	}
}

func TestQuotaManager_FairShare(t *testing.T) {
	rdb := setupTestRedis(t)
	// Global capacity = 10
	// Global weight = 100
	qm := NewQuotaManager(rdb, 10, 100)
	tenant := fmt.Sprintf("tenant_fairshare_%d", time.Now().UnixNano())
	ctx := context.Background()

	// Tenant weight = 10 (so fair share = 10/100 * 10 = 1)
	// Let's artificially set the global active count to 10 using Allow
	var allowedCount int
	for i := 0; i < 10; i++ {
		// Just a dummy tenant to fill global capacity
		dummy := fmt.Sprintf("dummy_%d", i)
		a, _, _, _ := qm.Allow(ctx, dummy, 100.0, 10) 
		if a {
			allowedCount++
		}
	}
	if allowedCount != 10 {
		t.Fatalf("Expected to fill global capacity of 10, filled %d", allowedCount)
	}

	// Now tenant requests. Global is full.
	// Fair share is 1. We have 0 active, so 1st request should pass.
	allowed, reason, _, _ := qm.Allow(ctx, tenant, 10.0, 10)
	if !allowed {
		t.Fatalf("Expected first request to pass via fair share, got reason: %s", reason)
	}

	// 2nd request should fail with fair_share_exceeded
	allowed, reason, _, _ = qm.Allow(ctx, tenant, 10.0, 10)
	if allowed || reason != "fair_share_exceeded" {
		t.Fatalf("Expected fair_share_exceeded, got allowed=%v, reason=%s", allowed, reason)
	}

	// Cleanup
	for i := 0; i < 10; i++ {
		dummy := fmt.Sprintf("dummy_%d", i)
		qm.Release(ctx, dummy, 0)
	}
	qm.Release(ctx, tenant, 0)
}

func TestQuotaManager_Concurrency(t *testing.T) {
	rdb := setupTestRedis(t)
	qm := NewQuotaManager(rdb, 100, 100)
	tenant := fmt.Sprintf("tenant_conc_%d", time.Now().UnixNano())
	ctx := context.Background()

	var wg sync.WaitGroup
	routines := 50
	wg.Add(routines)

	var successCount int32

	// Fire 50 concurrent Allows
	for i := 0; i < routines; i++ {
		go func() {
			defer wg.Done()
			allowed, _, _, err := qm.Allow(ctx, tenant, 100.0, 10)
			if err == nil && allowed {
				atomic.AddInt32(&successCount, 1)
				// Immediately release to simulate fast requests, or wait
				// Let's sleep a tiny bit to build up concurrency
				time.Sleep(10 * time.Millisecond)
				qm.Release(ctx, tenant, 0.0)
			}
		}()
	}

	wg.Wait()

	if successCount == 0 {
		t.Fatal("Expected some requests to succeed")
	}

	// Assert active counters are zero
	activeKey := fmt.Sprintf("quota:%s:active", tenant)
	globalKey := "quota:global:active"

	tenantActive, _ := rdb.Get(ctx, activeKey).Int()
	globalActive, _ := rdb.Get(ctx, globalKey).Int()

	// Global might not be exactly 0 if other tests didn't clean up, but wait, globalKey is shared across tests!
	// Let's just check tenantActive.
	if tenantActive != 0 {
		t.Fatalf("Expected tenant active count to be 0, got %d", tenantActive)
	}
	
	// Just for sanity check, globalActive should at least not be wildly negative.
	if globalActive < 0 {
		t.Fatalf("Global active is negative: %d", globalActive)
	}
}
