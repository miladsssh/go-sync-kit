package workerpool

import (
	"context"
	"fmt"
	"testing"
)

func TestPoolGeneric(t *testing.T) {
	ctx := context.Background()
	// Handler: double the number
	handler := func(ctx context.Context, n int) (int, error) {
		return n * 2, nil
	}

	pool := New(3, handler, WithBufferSize(10))
	pool.Start(ctx)

	// Submit 5 jobs
	for i := 1; i <= 5; i++ {
		pool.Submit(ctx, i)
	}

	pool.Shutdown()

	// Collect results
	for result := range pool.Results() {
		t.Log("Result:", result)
	}
}

func TestPoolWithErrors(t *testing.T) {
	ctx := context.Background()
	handler := func(ctx context.Context, n int) (string, error) {
		if n < 0 {
			return "", fmt.Errorf("negative number: %d", n)
		}
		return fmt.Sprintf("processed: %d", n), nil
	}

	pool := New(3, handler)
	pool.Start(ctx)

	// Submit mix of valid and invalid jobs
	for _, n := range []int{1, -2, 3, -4, 5} {
		pool.Submit(ctx, n)
	}

	pool.Shutdown()

	var successCount, errorCount int
	for result := range pool.Results() {
		if result.Err != nil {
			errorCount++
			t.Log("Error:", result.Err)
		} else {
			successCount++
			t.Log("Success:", result.Value)
		}
	}

	if successCount != 3 || errorCount != 2 {
		t.Errorf("expected 3 success, 2 errors; got %d, %d", successCount, errorCount)
	}
}

func TestSubmitAfterCancel(t *testing.T) {
	handler := func(ctx context.Context, n int) (int, error) {
		return n * 2, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately!

	pool := New(2, handler)
	pool.Start(context.Background())

	// Submit with cancelled context should fail
	err := pool.Submit(ctx, 1)
	if err == nil {
		t.Error("expected error when submitting with cancelled context")
	}

	pool.Shutdown()
}
