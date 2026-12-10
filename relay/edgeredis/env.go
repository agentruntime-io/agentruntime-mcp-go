package edgeredis

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Settings read by FromEnv.
const (
	// EnvRegistry picks the registry: "local" (default, one task, today's behaviour) or "redis".
	EnvRegistry = "MCP_EDGE_REGISTRY"
	// EnvRedisURL is the Redis to use with "redis": redis://[:password@]host:6379/db or rediss://… for TLS.
	EnvRedisURL = "MCP_EDGE_REDIS_URL"
	// EnvPrefix overrides the key and channel prefix (default "edge:"), for an environment that shares a Redis DB.
	EnvPrefix = "MCP_EDGE_REDIS_PREFIX"
	// EnvTaskID overrides the task id (default hostname plus a random suffix).
	EnvTaskID = "MCP_EDGE_TASK_ID"
)

// FromEnv builds the Redis registry when MCP_EDGE_REGISTRY=redis. It returns nil, nil when the setting is unset or
// "local": the relay keeps its in-process registry. A "redis" setting with a missing or unusable URL, or a Redis
// that does not answer PING within 5 s, is an error; the caller decides whether to run on one task without it.
func FromEnv() (*Registry, error) {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv(EnvRegistry)))
	switch mode {
	case "", "local", "off", "memory":
		return nil, nil
	case "redis":
	default:
		return nil, fmt.Errorf("%s=%q: want local or redis", EnvRegistry, mode)
	}
	raw := strings.TrimSpace(os.Getenv(EnvRedisURL))
	if raw == "" {
		return nil, fmt.Errorf("%s=redis needs %s", EnvRegistry, EnvRedisURL)
	}
	opt, err := redis.ParseURL(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", EnvRedisURL, err)
	}
	client := redis.NewClient(opt)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("edge registry Redis at %s does not answer: %w", opt.Addr, err)
	}
	return New(Options{Client: client, Prefix: strings.TrimSpace(os.Getenv(EnvPrefix)), TaskID: strings.TrimSpace(os.Getenv(EnvTaskID))})
}
