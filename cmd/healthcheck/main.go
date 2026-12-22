// Command healthcheck is a tiny probe for Docker's HEALTHCHECK in a distroless image (no shell, no curl).
package main

import (
	"net/http"
	"os"
	"time"
)

func main() {
	url := "http://127.0.0.1:8080/healthz"
	if v := os.Getenv("HEALTHCHECK_URL"); v != "" {
		url = v
	}
	c := http.Client{Timeout: 2 * time.Second}
	res, err := c.Get(url)
	if err != nil || res.StatusCode != http.StatusOK {
		os.Exit(1)
	}
}
