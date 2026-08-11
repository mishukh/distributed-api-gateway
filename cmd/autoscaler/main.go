package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os/exec"
	"strconv"
	"time"
)

type PromResult struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Value []interface{} `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

const (
	maxGateways   = 5
	minGateways   = 1
	scaleUpThresh = 5.0 // Requests per second
	scaleDownThresh = 1.0 // Requests per second
)

func main() {
	currentGateways := 1
	log.Println("Starting AI Gateway Auto-Scaler... Current gateways:", currentGateways)

	for {
		time.Sleep(5 * time.Second)

		rate, err := getRequestRate()
		if err != nil {
			log.Printf("Error fetching rate: %v", err)
			continue
		}

		log.Printf("Current gateway traffic rate: %.2f req/sec", rate)

		if rate > scaleUpThresh && currentGateways < maxGateways {
			currentGateways++
			log.Printf("Traffic high! Scaling UP to %d gateways...", currentGateways)
			scaleGateways(currentGateways)
		} else if rate < scaleDownThresh && currentGateways > minGateways {
			currentGateways--
			log.Printf("Traffic low. Scaling DOWN to %d gateways...", currentGateways)
			scaleGateways(currentGateways)
		}
	}
}

func getRequestRate() (float64, error) {
	// Query Prometheus for the rate of requests over the last 15 seconds
	query := `sum(rate(gateway_requests_total[15s]))`
	resp, err := http.Get("http://localhost:9090/api/v1/query?query=" + query)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	var result PromResult
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, err
	}

	if len(result.Data.Result) == 0 {
		return 0, nil
	}

	// Value is [timestamp, "value"]
	valStr := result.Data.Result[0].Value[1].(string)
	val, err := strconv.ParseFloat(valStr, 64)
	if err != nil {
		return 0, err
	}

	return val, nil
}

func scaleGateways(count int) {
	cmd := exec.Command("docker-compose", "up", "-d", "--scale", fmt.Sprintf("gateway=%d", count), "--no-recreate")
	out, err := cmd.CombinedOutput()
	if err != nil {
		log.Printf("Failed to scale: %v\nOutput: %s", err, out)
	} else {
		log.Printf("Successfully scaled to %d gateways.", count)
	}
}
