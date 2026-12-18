package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestShutdownBudgetDoesNotWaitForStuckHandler(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	release := make(chan struct{})
	defer close(release)
	forced := make(chan struct{})
	returned := make(chan error, 1)
	go func() {
		returned <- withinShutdownBudget(ctx, func() error {
			cancel()
			<-release
			return nil
		}, func() { close(forced) })
	}()
	select {
	case err := <-returned:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("shutdown returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown exceeded its budget")
	}
	select {
	case <-forced:
	case <-time.After(time.Second):
		t.Fatal("forced stop was not called")
	}
}
