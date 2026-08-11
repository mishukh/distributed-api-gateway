package loadbalancer

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/api-gateway/internal/audit"
	"github.com/api-gateway/internal/circuitbreaker"
)

type Backend struct {
	URL          string
	ActiveHealth bool // True if the last active ping succeeded
}

type Pool struct {
	backends    []*Backend
	cb          *circuitbreaker.CircuitBreaker
	auditWriter *audit.Writer
	current     uint64
	mu          sync.RWMutex
}

func NewPool(urls []string, cb *circuitbreaker.CircuitBreaker, auditWriter *audit.Writer) *Pool {
	var backends []*Backend
	for _, u := range urls {
		backends = append(backends, &Backend{
			URL:          u,
			ActiveHealth: true, // Assume healthy until proven otherwise
		})
	}

	p := &Pool{
		backends:    backends,
		cb:          cb,
		auditWriter: auditWriter,
	}

	// Start active health checks
	go p.activeHealthCheckLoop()

	return p
}

func (p *Pool) activeHealthCheckLoop() {
	ticker := time.NewTicker(10 * time.Second)
	client := &http.Client{Timeout: 2 * time.Second}

	for range ticker.C {
		p.mu.RLock()
		backends := make([]*Backend, len(p.backends))
		copy(backends, p.backends)
		p.mu.RUnlock()

		for _, b := range backends {
			healthURL := b.URL + "/health"
			resp, err := client.Get(healthURL)
			healthy := err == nil && resp.StatusCode == http.StatusOK
			if resp != nil {
				resp.Body.Close()
			}

			p.mu.Lock()
			b.ActiveHealth = healthy
			p.mu.Unlock()
			
			if !healthy {
				log.Printf("Active health check failed for %s", b.URL)
			}
		}
	}
}

func (p *Pool) Next(ctx context.Context) (*Backend, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if len(p.backends) == 0 {
		return nil, fmt.Errorf("no backends available")
	}

	// Try each backend once
	startIdx := atomic.AddUint64(&p.current, 1)
	
	for i := 0; i < len(p.backends); i++ {
		idx := (int(startIdx) + i) % len(p.backends)
		b := p.backends[idx]

		if !b.ActiveHealth {
			continue // Skip actively unhealthy backends
		}

		initialState, state, allowRequest, err := p.cb.CheckState(ctx, b.URL)
		if err != nil {
			log.Printf("Failed to check CB state for %s: %v", b.URL, err)
			continue
		}

		if initialState != state && p.auditWriter != nil {
			p.auditWriter.RecordCBEvent(audit.CBEvent{
				BackendURL: b.URL,
				FromState:  initialState.String(),
				ToState:    state.String(),
				Reason:     "health_check_or_timeout",
			})
		}

		if !allowRequest {
			continue // Circuit is open or trial already claimed, skip this backend
		}

		// State is Closed or HalfOpen with trial allowed, allow request
		return b, nil
	}

	return nil, fmt.Errorf("no healthy backends available")
}

func (p *Pool) RecordResult(ctx context.Context, b *Backend, success bool) {
	var initialState, newState circuitbreaker.State
	var err error
	var reason string

	if success {
		initialState, newState, err = p.cb.RecordSuccess(ctx, b.URL)
		reason = "success_response"
	} else {
		initialState, newState, err = p.cb.RecordFailure(ctx, b.URL)
		reason = "failure_response"
	}

	if err != nil {
		log.Printf("Failed to record CB result for %s: %v", b.URL, err)
		return
	}

	if initialState != newState && p.auditWriter != nil {
		p.auditWriter.RecordCBEvent(audit.CBEvent{
			BackendURL: b.URL,
			FromState:  initialState.String(),
			ToState:    newState.String(),
			Reason:     reason,
		})
	}
}
