package main

import (
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"time"
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "7001"
	}

	var failMode bool
	var failMu sync.RWMutex

	mux := http.NewServeMux()
	mux.HandleFunc("/infer", func(w http.ResponseWriter, r *http.Request) {
		failMu.RLock()
		shouldFail := failMode
		failMu.RUnlock()

		if shouldFail {
			http.Error(w, `{"error":"internal_server_error"}`, http.StatusInternalServerError)
			return
		}

		// Simulate AI processing with random jitter (50ms - 300ms)
		jitter := time.Duration(rand.Intn(250)+50) * time.Millisecond
		time.Sleep(jitter)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"success","message":"inference complete"}`))
		
		log.Printf("Handled /infer request in %v", jitter)
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		failMu.RLock()
		shouldFail := failMode
		failMu.RUnlock()

		if shouldFail {
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte("unhealthy"))
			return
		}
		
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	mux.HandleFunc("/admin/fail", func(w http.ResponseWriter, r *http.Request) {
		failMu.Lock()
		failMode = !failMode
		current := failMode
		failMu.Unlock()
		
		log.Printf("Fail mode set to %v", current)
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(fmt.Sprintf("failMode=%v", current)))
	})

	log.Printf("AI Service listening on port %s", port)
	if err := http.ListenAndServe(":"+port, mux); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
