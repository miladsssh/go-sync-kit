# Go Sync Kit

A collection of concurrency patterns in Go, built from scratch to understand how they work under the hood.

## Why This Project?

I wanted to really understand Go concurrency - not just use it, but know what's happening inside. So I built these patterns step by step, learning channels, goroutines, select statements, and synchronization along the way.

The goal is simple: create reusable, generic concurrency primitives that are easy to understand and practical enough for real projects.

## What's Inside

### Worker Pool

A generic worker pool that manages a fixed number of goroutines processing jobs from a queue.

**Features:**
- Generic types - works with any input/output types
- Error handling built-in
- Context support for cancellation and timeouts
- Configurable via functional options
- Graceful shutdown

**Quick Example:**

```go
package main

import (
    "context"
    "fmt"
    "github.com/miladsssh/go-sync-kit/workerpool"
)

func main() {
    // Handler: process numbers, return strings
    handler := func(ctx context.Context, n int) (string, error) {
        return fmt.Sprintf("processed: %d", n*2), nil
    }

    // Create pool with 4 workers
    pool := workerpool.New(4, handler, workerpool.WithBufferSize(100))
    pool.Start(context.Background())

    // Submit work
    for i := 1; i <= 10; i++ {
        pool.Submit(context.Background(), i)
    }

    // Shutdown and collect results
    pool.Shutdown()

    for result := range pool.Results() {
        if result.Err != nil {
            fmt.Println("Error:", result.Err)
            continue
        }
        fmt.Println(result.Value)
    }
}
```

## Planned Patterns

This is a work in progress. Here's what's coming:

- [ ] **Semaphore** - Limit concurrent access to resources
- [ ] **Fan-Out/Fan-In** - Distribute work, collect results
- [ ] **Pipeline** - Chain processing stages together
- [ ] **Pub/Sub** - Publish/subscribe messaging
- [ ] **Rate Limiter** - Control throughput
- [ ] **Circuit Breaker** - Fail fast on repeated errors
- [ ] **Future/Promise** - Async computation with typed results

## Installation

```bash
go get github.com/miladsssh/go-sync-kit
```

Requires Go 1.25+ (uses generics and newer language features).

## Structure

```
go-sync-kit/
├── workerpool/
│   ├── pool.go       # Core implementation
│   └── pool_test.go  # Tests
├── go.mod
└── README.md
```

## Running Tests

```bash
go test ./... -v
```

With race detection:

```bash
go test ./... -race
```

## License

MIT - use it however you want.

---

Built while learning Go concurrency patterns. Feedback and contributions welcome.
