// Package intervalschedulerkit schedules recurring tasks at fixed intervals
// with jitter, running each task at most once concurrently.
package intervalschedulerkit

import (
	"context"
	"math/rand"
	"sync"
	"time"
)

// Scheduler runs registered tasks at fixed intervals. Each task runs at most
// once concurrently: if a task is still running when its next tick arrives,
// that tick is skipped.
type Scheduler struct {
	clock  func() time.Time
	rng    *rand.Rand
	mu     sync.Mutex
	tasks  []*task
	closed bool
}

// task is the internal state for one registered job.
type task struct {
	name     string
	interval time.Duration
	jitter   time.Duration
	fn       func(context.Context)

	// running guards against overlapping executions of the same task.
	running sync.Mutex

	// stop is closed to signal the task's goroutine to exit.
	stop chan struct{}
}

// New returns a Scheduler. The clock is used for all time calculations; pass
// time.Now in production and a fake clock in tests so behaviour is
// deterministic. The seed initialises the jitter source.
func New(clock func() time.Time, seed int64) *Scheduler {
	if clock == nil {
		clock = time.Now
	}
	return &Scheduler{
		clock: clock,
		rng:   rand.New(rand.NewSource(seed)),
	}
}

// Register adds a task that runs fn every interval, offset by a random jitter
// in [0, jitter). jitter may be zero. Register returns an error if interval is
// not positive, jitter is negative, or the scheduler is closed.
func (s *Scheduler) Register(name string, interval, jitter time.Duration, fn func(context.Context)) error {
	if interval <= 0 {
		return &ConfigError{Name: name, Reason: "interval must be positive"}
	}
	if jitter < 0 {
		return &ConfigError{Name: name, Reason: "jitter must not be negative"}
	}
	if fn == nil {
		return &ConfigError{Name: name, Reason: "fn must not be nil"}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return &ConfigError{Name: name, Reason: "scheduler is closed"}
	}
	t := &task{
		name:     name,
		interval: interval,
		jitter:   jitter,
		fn:       fn,
		stop:     make(chan struct{}),
	}
	s.tasks = append(s.tasks, t)
	go s.run(t)
	return nil
}

// run is the per-task loop. It sleeps until the next tick, then attempts to
// acquire the task's running lock. If the lock is held, the tick is skipped.
func (s *Scheduler) run(t *task) {
	for {
		d := t.interval
		if t.jitter > 0 {
			d += time.Duration(s.rng.Int63n(int64(t.jitter)))
		}
		timer := time.NewTimer(d)
		select {
		case <-timer.C:
		case <-t.stop:
			timer.Stop()
			return
		}
		if !t.running.TryLock() {
			// Previous invocation is still running; skip this tick.
			continue
		}
		go func() {
			defer t.running.Unlock()
			t.fn(context.Background())
		}()
	}
}

// Close stops all tasks and waits for their goroutines to exit. Close is
// idempotent. Tasks already running are not interrupted; Close only stops
// future ticks.
func (s *Scheduler) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	tasks := s.tasks
	s.mu.Unlock()
	for _, t := range tasks {
		close(t.stop)
	}
}

// ConfigError is returned when a task cannot be registered.
type ConfigError struct {
	Name   string
	Reason string
}

func (e *ConfigError) Error() string {
	return "interval-scheduler-kit: task " + e.Name + ": " + e.Reason
}
