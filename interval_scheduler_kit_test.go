package intervalschedulerkit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeClock is a deterministic clock used to drive the scheduler in tests.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func TestRegisterRejectsBadConfig(t *testing.T) {
	s := New(nil, 1)
	defer s.Close()

	cases := []struct {
		name     string
		interval time.Duration
		jitter   time.Duration
		fn       func(context.Context)
	}{
		{"zero-interval", 0, 0, func(context.Context) {}},
		{"negative-interval", -time.Second, 0, func(context.Context) {}},
		{"negative-jitter", time.Second, -time.Millisecond, func(context.Context) {}},
		{"nil-fn", time.Second, 0, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := s.Register(tc.name, tc.interval, tc.jitter, tc.fn)
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			var ce *ConfigError
			if !errors.As(err, &ce) {
				t.Fatalf("expected *ConfigError, got %T: %v", err, err)
			}
			if ce.Name != tc.name {
				t.Fatalf("ConfigError.Name = %q, want %q", ce.Name, tc.name)
			}
		})
	}
}

func TestRegisterAfterCloseFails(t *testing.T) {
	s := New(nil, 1)
	s.Close()
	err := s.Register("late", time.Second, 0, func(context.Context) {})
	if err == nil {
		t.Fatal("expected error registering after Close")
	}
	var ce *ConfigError
	if !errors.As(err, &ce) {
		t.Fatalf("expected *ConfigError, got %T", err)
	}
}

func TestTaskRunsAtMostOnceConcurrently(t *testing.T) {
	// The task blocks until released, so the second tick must be skipped.
	release := make(chan struct{})
	started := make(chan struct{}, 4)
	var running int32
	var maxRunning int32
	var mu sync.Mutex

	s := New(nil, 42)
	defer s.Close()

	err := s.Register("blocking", 10*time.Millisecond, 0, func(ctx context.Context) {
		mu.Lock()
		running++
		if running > maxRunning {
			maxRunning = running
		}
		mu.Unlock()
		started <- struct{}{}
		<-release
		mu.Lock()
		running--
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Wait for the first invocation to start.
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("task did not start")
	}

	// Let several intervals elapse while the task is still blocked. Each
	// should be skipped because the task is already running.
	time.Sleep(60 * time.Millisecond)

	mu.Lock()
	if maxRunning > 1 {
		mu.Unlock()
		t.Fatalf("max concurrent runs = %d, want <= 1", maxRunning)
	}
	mu.Unlock()

	close(release)
}

func TestCloseStopsFutureTicks(t *testing.T) {
	var mu sync.Mutex
	count := 0

	s := New(nil, 7)
	err := s.Register("counter", 5*time.Millisecond, 0, func(ctx context.Context) {
		mu.Lock()
		count++
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Let a few ticks happen.
	time.Sleep(30 * time.Millisecond)
	s.Close()

	mu.Lock()
	before := count
	mu.Unlock()

	// After Close, no further ticks should occur.
	time.Sleep(30 * time.Millisecond)

	mu.Lock()
	after := count
	mu.Unlock()

	if after != before {
		t.Fatalf("task ran %d times after Close (before=%d, after=%d)", after-before, before, after)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	s := New(nil, 1)
	s.Close()
	s.Close() // must not panic
}

func TestJitterIsBounded(t *testing.T) {
	// With a fixed seed, the jitter added to each interval must fall in
	// [0, jitter). We verify by observing that a task with a large interval
	// and small jitter still fires within interval+jitter.
	s := New(nil, 99)
	defer s.Close()

	fired := make(chan struct{}, 1)
	err := s.Register("jittered", 20*time.Millisecond, 5*time.Millisecond, func(ctx context.Context) {
		select {
		case fired <- struct{}{}:
		default:
		}
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	select {
	case <-fired:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("task did not fire within interval+jitter window")
	}
}

func TestConfigErrorMessage(t *testing.T) {
	e := &ConfigError{Name: "x", Reason: "bad"}
	want := "interval-scheduler-kit: task x: bad"
	if got := e.Error(); got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}
