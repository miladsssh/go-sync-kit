package workerpool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

type (
	Handler[I, O any] func(ctx context.Context, input I) (O, error)
	Result[O any]     struct {
		Value O
		Err   error
	}
	Option  func(*options)
	options struct {
		bufferSize int
		// future options go here
	}
	job[I any] struct {
		ctx   context.Context
		input I
	}
)

func defaultOptions() options {
	return options{
		bufferSize: 100, // sensible default
	}
}

func WithBufferSize(size int) Option {
	return func(o *options) {
		o.bufferSize = size
	}
}

type Pool[I, O any] struct {
	jobs        chan job[I]
	results     chan Result[O] // What type flows out?
	handler     Handler[I, O]  // Store the handler
	workerCount int
	wg          sync.WaitGroup
	closed      atomic.Bool
}

func New[I, O any](workerCount int, handler Handler[I, O], opts ...Option) *Pool[I, O] {
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}

	return &Pool[I, O]{
		workerCount: workerCount,
		handler:     handler,
		jobs:        make(chan job[I]),
		results:     make(chan Result[O], o.bufferSize),
	}
}

func (p *Pool[I, O]) Start(ctx context.Context) {
	for range p.workerCount {
		p.wg.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return // Pool cancelled, stop worker
				case j, ok := <-p.jobs:
					if !ok {
						return // Channel closed, stop worker
					}
					value, err := p.handler(j.ctx, j.input)
					p.results <- Result[O]{Value: value, Err: err}
				}
			}
		})
	}
}

func (p *Pool[I, O]) Submit(ctx context.Context, input I) error {
	if p.closed.Load() {
		return errors.New("pool is closed")
	}
	select {
	case <-ctx.Done():
		return ctx.Err() // Already cancelled
	case p.jobs <- job[I]{ctx: ctx, input: input}:
		return nil
	}
}

func (p *Pool[I, O]) Shutdown() {
	if p.closed.Swap(true) {
		return // Already closed, do nothing
	}
	close(p.jobs)
	p.wg.Wait()
	close(p.results)
}

func (p *Pool[I, O]) Results() <-chan Result[O] {
	return p.results
}
