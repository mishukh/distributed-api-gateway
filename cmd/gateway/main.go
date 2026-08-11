package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/api-gateway/internal/audit"
	"github.com/api-gateway/internal/circuitbreaker"
	"github.com/api-gateway/internal/db"
	"github.com/api-gateway/internal/loadbalancer"
	"github.com/api-gateway/internal/metrics"
	"github.com/api-gateway/internal/quota"
	"github.com/api-gateway/internal/ratelimit"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

type contextKey string
const traceIDKey contextKey = "trace_id"

func generateTraceID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// Custom ResponseWriter to capture status code
type statusRecorder struct {
	http.ResponseWriter
	status          int
	decision        string
	backendServedBy string
	costUSD         float64
	orgID           string
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "9001"
	}

	backendsEnv := os.Getenv("BACKENDS")
	if backendsEnv == "" {
		backendsEnv = "http://localhost:7001"
	}
	backendURLs := strings.Split(backendsEnv, ",")

	redisURLStr := os.Getenv("REDIS_URL")
	if redisURLStr == "" {
		redisURLStr = "localhost:6379"
	}

	dbURLStr := os.Getenv("DB_URL")
	if dbURLStr == "" {
		dbURLStr = "postgres://gateway:gatewaypass@localhost:5432/gatewaydb?sslmode=disable"
	}

	rdb := redis.NewClient(&redis.Options{
		Addr: redisURLStr,
	})
	
	// Test Redis connection
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}

	store, err := db.NewStore(dbURLStr)
	if err != nil {
		log.Fatalf("Failed to connect to Postgres: %v", err)
	}

	// Populate backends table
	for i, u := range backendURLs {
		id := fmt.Sprintf("backend-%d", i+1)
		_, err := store.DB().Exec(`
			INSERT INTO backends (id, url, status) 
			VALUES ($1, $2, 'unknown') 
			ON CONFLICT (id) DO UPDATE SET url = EXCLUDED.url
		`, id, u)
		if err != nil {
			log.Printf("Failed to upsert backend %s: %v", id, err)
		}
	}

	auditWriter := audit.NewWriter(store.DB())

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-quit
		log.Println("Shutting down... flushing audit logs")
		auditWriter.Close()
		os.Exit(0)
	}()
	
	// Rate limit: 5 requests per second, burst of 10
	tb := ratelimit.NewTokenBucket(rdb, 5.0, 10)

	// Circuit Breaker: max 3 failures before open, cooldown 10 seconds
	cb := circuitbreaker.NewCircuitBreaker(rdb, 3, 10*time.Second)

	// Quota Manager: Global limit 10 concurrent requests, total weight 100
	qm := quota.NewQuotaManager(rdb, 10, 100)

	// Load Balancer Pool
	pool := loadbalancer.NewPool(backendURLs, cb, auditWriter)

	mux := http.NewServeMux()
	
	// Add a simple middleware to log requests
	loggingMiddleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			traceID, _ := r.Context().Value(traceIDKey).(string)
			log.Printf("[trace_id=%s] Received %s request for %s", traceID, r.Method, r.URL.Path)
			next.ServeHTTP(w, r)
		})
	}

	// Rate limiting middleware
	rateLimitingMiddleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			userID := r.Header.Get("X-User-ID")
			if userID == "" {
				userID = "anonymous"
			}
			
			key := fmt.Sprintf("ratelimit:user:%s", userID)
			allowed, remaining, err := tb.Allow(r.Context(), key)
			traceID, _ := r.Context().Value(traceIDKey).(string)
			if err != nil {
				log.Printf("[trace_id=%s] Rate limit error: %v", traceID, err)
				// Depending on fail-open or fail-closed policy. 
				// We'll fail-closed here as an explicit design choice for safety.
				http.Error(w, `{"error":"rate_limit_error","message":"internal server error checking rate limit"}`, http.StatusInternalServerError)
				return
			}
			
			w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(remaining, 10))
			
			if !allowed {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				w.Write([]byte(`{"error":"rate_limit_exceeded","message":"too many requests"}`))
				return
			}
			
			next.ServeHTTP(w, r)
		})
	}

	// Admin API on port 9002
	adminMux := http.NewServeMux()
	
	// Expose Prometheus metrics
	adminMux.Handle("/metrics", promhttp.Handler())

	adminMux.HandleFunc("/admin/tenants", func(w http.ResponseWriter, r *http.Request) {
		// Basic CORS
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}

		if r.Method == http.MethodGet {
			tenants, err := store.ListTenants()
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(tenants)
			return
		}

		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		
		var t db.Tenant
		t.ID = r.URL.Query().Get("id")
		t.APIKey = r.URL.Query().Get("api_key")
		t.Tier = r.URL.Query().Get("tier")
		if b, err := strconv.ParseFloat(r.URL.Query().Get("budget"), 64); err == nil {
			t.BudgetLimit = b
		} else {
			t.BudgetLimit = 1.0
		}
		if wt, err := strconv.ParseFloat(r.URL.Query().Get("weight"), 64); err == nil {
			t.Weight = wt
		} else {
			t.Weight = 10.0
		}

		if t.ID == "" || t.APIKey == "" {
			http.Error(w, "id and api_key required", http.StatusBadRequest)
			return
		}

		if err := store.CreateTenant(t); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"status":"created"}`))
	})
	
	go func() {
		log.Println("Admin API listening on port 9002")
		if err := http.ListenAndServe(":9002", adminMux); err != nil {
			log.Fatalf("Admin API failed: %v", err)
		}
	}()

	// Authentication and Quota middleware
	authQuotaMiddleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authHeader := r.Header.Get("Authorization")
			if !strings.HasPrefix(authHeader, "Bearer ") {
				http.Error(w, `{"error":"unauthorized","message":"missing or invalid bearer token"}`, http.StatusUnauthorized)
				return
			}
			apiKey := strings.TrimPrefix(authHeader, "Bearer ")
			traceID, _ := r.Context().Value(traceIDKey).(string)

			tenant, err := store.GetTenantByAPIKey(apiKey)
			if err != nil {
				if rec, ok := w.(*statusRecorder); ok {
					rec.decision = "unauthorized"
				}
				log.Printf("[trace_id=%s] Tenant lookup failed for key %s: %v", traceID, apiKey, err)
				http.Error(w, `{"error":"unauthorized","message":"invalid api key"}`, http.StatusUnauthorized)
				return
			}
			
			orgID := tenant.ID
			orgWeight := tenant.Weight
			orgBudget := tenant.BudgetLimit
			
			if rec, ok := w.(*statusRecorder); ok {
				rec.orgID = orgID
			}

			allowed, reason, used, err := qm.Allow(r.Context(), orgID, orgWeight, orgBudget)
			if err != nil {
				log.Printf("[trace_id=%s] Quota check error: %v", traceID, err)
				http.Error(w, `{"error":"quota_error"}`, http.StatusInternalServerError)
				return
			}

			w.Header().Set("X-Quota-Used", fmt.Sprintf("%.4f", used))

			if !allowed {
				w.Header().Set("Content-Type", "application/json")
				if reason == "budget_exceeded" {
					if rec, ok := w.(*statusRecorder); ok {
						rec.decision = "budget_exceeded"
					}
					w.WriteHeader(http.StatusPaymentRequired)
					w.Write([]byte(`{"error":"budget_exceeded","message":"org budget limit reached"}`))
				} else {
					if rec, ok := w.(*statusRecorder); ok {
						rec.decision = "fair_share_exceeded"
					}
					w.WriteHeader(http.StatusTooManyRequests)
					w.Write([]byte(`{"error":"fair_share_exceeded","message":"system at capacity and org fair share exceeded"}`))
				}
				return
			}

			// Ensure we release the request and apply cost at the end
			cost := 0.01 // $0.01 per request
			if rec, ok := w.(*statusRecorder); ok {
				rec.costUSD = cost
			}
			defer func() {
				if err := qm.Release(context.Background(), orgID, cost); err != nil {
					log.Printf("[trace_id=%s] Failed to release quota for org %s: %v", traceID, orgID, err)
				}
			}()

			next.ServeHTTP(w, r)
		})
	}

	// Load balanced routing middleware
	routingMiddleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			traceID, _ := r.Context().Value(traceIDKey).(string)
			backend, err := pool.Next(r.Context())
			if err != nil {
				if rec, ok := w.(*statusRecorder); ok {
					rec.decision = "circuit_open"
				}
				log.Printf("[trace_id=%s] No healthy backends: %v", traceID, err)
				http.Error(w, `{"error":"service_unavailable","message":"no healthy backends available"}`, http.StatusServiceUnavailable)
				return
			}
			if rec, ok := w.(*statusRecorder); ok {
				rec.backendServedBy = backend.URL
			}
			
			targetURL, _ := url.Parse(backend.URL)
			proxy := httputil.NewSingleHostReverseProxy(targetURL)
			
			// Intercept the response to catch 5xx errors and update Circuit Breaker
			
			proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
				log.Printf("[trace_id=%s] Proxy error to %s: %v", traceID, backend.URL, err)
				pool.RecordResult(r.Context(), backend, false)
				http.Error(w, `{"error":"bad_gateway"}`, http.StatusBadGateway)
			}
			
			proxy.ModifyResponse = func(resp *http.Response) error {
				if resp.StatusCode >= 500 {
					pool.RecordResult(r.Context(), backend, false)
				} else {
					pool.RecordResult(r.Context(), backend, true)
				}
				return nil
			}

			proxy.ServeHTTP(w, r)
		})
	}

	// Metrics middleware (should be the outermost to measure full latency)
	metricsMiddleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			
			// Extract OrgID if present for metrics
			orgID := "unknown"
			authHeader := r.Header.Get("Authorization")
			if strings.HasPrefix(authHeader, "Bearer ") {
				apiKey := strings.TrimPrefix(authHeader, "Bearer ")
				if tenant, err := store.GetTenantByAPIKey(apiKey); err == nil {
					orgID = tenant.ID
				}
			}

			metrics.ActiveRequests.WithLabelValues(orgID).Inc()
			defer metrics.ActiveRequests.WithLabelValues(orgID).Dec()

			recorder := &statusRecorder{
				ResponseWriter: w,
				status:         http.StatusOK, // default to 200
				decision:       "allowed",
				orgID:          orgID,
			}

			next.ServeHTTP(recorder, r)

			duration := time.Since(start).Seconds()
			
			metrics.RequestDuration.WithLabelValues(recorder.orgID).Observe(duration)
			metrics.RequestsTotal.WithLabelValues(strconv.Itoa(recorder.status), recorder.orgID).Inc()
			
			traceID, _ := r.Context().Value(traceIDKey).(string)
			auditWriter.Record(audit.AuditRecord{
				TraceID:         traceID,
				OrgID:           recorder.orgID,
				Endpoint:        r.URL.Path,
				Decision:        recorder.decision,
				BackendServedBy: recorder.backendServedBy,
				StatusCode:      recorder.status,
				LatencyMs:       int(duration * 1000),
				CostUSD:         recorder.costUSD,
			})
		})
	}

	// Trace middleware (outermost)
	traceMiddleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			traceID := generateTraceID()
			ctx := context.WithValue(r.Context(), traceIDKey, traceID)
			w.Header().Set("X-Trace-Id", traceID)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}

	// Route everything through the pipeline
	mux.Handle("/", traceMiddleware(metricsMiddleware(loggingMiddleware(authQuotaMiddleware(rateLimitingMiddleware(routingMiddleware(nil)))))))

	log.Printf("Gateway listening on port %s, proxying to pool: %v", port, backendURLs)
	if err := http.ListenAndServe(":"+port, mux); err != nil {
		log.Fatalf("Gateway server failed: %v", err)
	}
}
