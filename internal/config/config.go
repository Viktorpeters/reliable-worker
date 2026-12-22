// Package config reads settings from the environment, with safe defaults.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AMQPURL         string
	RedisURL        string
	HTTPAddr        string
	Concurrency     int
	HandlerTimeout  time.Duration
	ShutdownTimeout time.Duration
	RetryDelays     []time.Duration
	FailRate        float64
	LogLevel        string
}

func Load() (Config, error) {
	c := Config{
		AMQPURL:  env("AMQP_URL", "amqp://guest:guest@localhost:5672/"),
		RedisURL: env("REDIS_URL", "redis://localhost:6379/0"),
		HTTPAddr: env("HTTP_ADDR", ":8080"),
		LogLevel: env("LOG_LEVEL", "info"),
	}
	var err error
	if c.Concurrency, err = strconv.Atoi(env("CONCURRENCY", "16")); err != nil || c.Concurrency < 1 {
		return c, fmt.Errorf("CONCURRENCY must be a positive integer")
	}
	if c.HandlerTimeout, err = time.ParseDuration(env("HANDLER_TIMEOUT", "30s")); err != nil {
		return c, fmt.Errorf("HANDLER_TIMEOUT: %w", err)
	}
	if c.ShutdownTimeout, err = time.ParseDuration(env("SHUTDOWN_TIMEOUT", "25s")); err != nil {
		return c, fmt.Errorf("SHUTDOWN_TIMEOUT: %w", err)
	}
	for _, s := range strings.Split(env("RETRY_DELAYS", "5s,30s,2m,10m"), ",") {
		d, err := time.ParseDuration(strings.TrimSpace(s))
		if err != nil || d <= 0 {
			return c, fmt.Errorf("RETRY_DELAYS: bad value %q", s)
		}
		c.RetryDelays = append(c.RetryDelays, d)
	}
	if c.FailRate, err = strconv.ParseFloat(env("FAIL_RATE", "0"), 64); err != nil || c.FailRate < 0 || c.FailRate > 1 {
		return c, fmt.Errorf("FAIL_RATE must be between 0 and 1")
	}
	return c, nil
}

func env(k, def string) string {
	if v, ok := os.LookupEnv(k); ok && v != "" {
		return v
	}
	return def
}
