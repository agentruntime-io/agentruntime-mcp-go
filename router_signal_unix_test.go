//go:build !windows

package agentruntimemcp

import (
	"context"
	"sync/atomic"
	"syscall"
	"testing"
)

// TestServeRouterStopsOnRealSIGTERM sends the process a real SIGTERM, as ECS does: the router installs its own
// handler, drains and returns nil instead of dying.
func TestServeRouterStopsOnRealSIGTERM(t *testing.T) {
	resetShutdownHooks(t)
	r := startRouter(t, nil)
	var hookRan atomic.Bool
	OnShutdown(func(context.Context) { hookRan.Store(true) })
	frames := r.device(t)
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	r.expectGracefulStop(t, frames, &hookRan)
}
