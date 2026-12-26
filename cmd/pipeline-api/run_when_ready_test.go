package main

import (
	"context"
	"testing"
	"testing/synctest"
)

func TestRunWhenReady(t *testing.T) {
	start := func(ctx context.Context, ready <-chan struct{}) *bool {
		ran := new(bool)
		go runWhenReady(ctx, ready, func() { *ran = true })
		synctest.Wait()
		return ran
	}
	t.Run("waits for ready", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ready := make(chan struct{})
			ran := start(t.Context(), ready)
			if *ran {
				t.Fatal("ran before ready")
			}
			close(ready)
			synctest.Wait()
			if !*ran {
				t.Fatal("did not run after ready")
			}
		})
	})
	t.Run("cancelled before ready", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			ran := start(ctx, make(chan struct{}))
			cancel()
			synctest.Wait()
			if *ran {
				t.Fatal("ran without authorization")
			}
		})
	})
	t.Run("authorization disabled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if *start(ctx, nil) {
				t.Fatal("ran without authorization")
			}
		})
	})
}
