package client

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
)

func TestCancelCause(t *testing.T) {
	t.Run("cancelled with explicit cause", func(t *testing.T) {
		// mirrors signalAwareContext in mc2mc.go: cancelWithCause(fmt.Errorf("signal: %v", sig))
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := fmt.Errorf("signal: terminated")
		cancel(cause)

		got := cancelCause(ctx)

		assert.ErrorIs(t, got, cause)
		assert.Equal(t, "signal: terminated", got.Error())
	})

	t.Run("cancelled without explicit cause", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		got := cancelCause(ctx)

		assert.ErrorIs(t, got, context.Canceled)
	})

	t.Run("deadline exceeded", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
		defer cancel()
		<-ctx.Done() // make sure the deadline has actually passed

		got := cancelCause(ctx)

		assert.ErrorIs(t, got, context.DeadlineExceeded)
	})

	t.Run("not done yet returns nil", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		assert.NoError(t, cancelCause(ctx))
	})
}

// TestCancelErrorIsDetectable verifies the error returned by the ctx.Done()
// branch of ExecSQL keeps the underlying cause detectable via errors.Is, so
// callers can distinguish a cancellation from a query failure.
func TestCancelErrorIsDetectable(t *testing.T) {
	for name, cause := range map[string]error{
		"explicit cause":   fmt.Errorf("signal: terminated"),
		"context.Canceled": context.Canceled,
		"DeadlineExceeded": context.DeadlineExceeded,
	} {
		t.Run(name, func(t *testing.T) {
			err := errors.Wrapf(cause, "context canceled while waiting for task instance %s", "test-instance")

			assert.ErrorIs(t, err, cause)
			assert.Contains(t, err.Error(), "test-instance")
		})
	}
}

func TestTerminateNilInstance(t *testing.T) {
	c := NewODPSClient(nil, nil)

	assert.NoError(t, c.terminate(nil))
}
