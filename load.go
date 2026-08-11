package main

import (
	"fmt"
	"net/http"
	"sync"
	"time"
)

func main() {
	var wg sync.WaitGroup
	start := time.Now()
	
	requests := 200
	results := make(chan int, requests)
	
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest("GET", "http://localhost:80/infer", nil)
			req.Header.Set("Authorization", "Bearer sk-test-12345")
			
			client := &http.Client{Timeout: 5 * time.Second}
			resp, err := client.Do(req)
			if err != nil {
				fmt.Println("Error:", err)
				results <- 0
				return
			}
			defer resp.Body.Close()
			results <- resp.StatusCode
		}()
	}
	
	wg.Wait()
	close(results)
	
	counts := make(map[int]int)
	for status := range results {
		counts[status]++
	}
	
	fmt.Printf("Completed in %v\n", time.Since(start))
	for status, count := range counts {
		fmt.Printf("HTTP %d: %d\n", status, count)
	}
}
