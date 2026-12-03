# interval-scheduler-kit

Schedules recurring tasks at fixed intervals with jitter, running each task at most once concurrently.

## Usage

```go
package main

import (
	"context"
	"fmt"
	"time"

	kit "interval-scheduler-kit"
)

func main() {
	s := kit.New(nil, 1) // nil clock means time.Now
	defer s.Close()

	err := s.Register("heartbeat", 5*time.Second, 500*time.Millisecond, func(ctx context.Context) {
		fmt.Println("heartbeat")
	})
	if err != nil {
		panic(err)
	}

	select {} // run forever
}
```

## Why this exists

The common pattern for periodic work is a `time.Ticker` plus a goroutine per
fire. That pattern has two failure modes: ticks pile up when the work is slower
than the interval, and every replica of a service fires at the exact same
instant. This package addresses both in one small type. `Scheduler.Register`
starts a loop that skips a tick whenever the previous invocation is still
holding the task's running lock, and it adds a random offset drawn from
`[0, jitter)` to each sleep so replicas spread out.

The trade-off is deliberately narrow: `Close` stops future ticks but does not
interrupt a task that is already running, and a skipped tick is gone rather than
queued. If you need every tick to be delivered, or need cancellation of
in-flight work, this package is the wrong shape.

## API

- `New(clock func() time.Time, seed int64) *Scheduler` — creates a scheduler. Pass
  `nil` for `clock` to use `time.Now`; pass a fake clock in tests. `seed` seeds
  the jitter source.
- `(*Scheduler).Register(name string, interval, jitter time.Duration, fn func(context.Context)) error` —
  registers a task. Returns a `*ConfigError` if `interval <= 0`, `jitter < 0`,
  `fn == nil`, or the scheduler is already closed.
- `(*Scheduler).Close()` — stops all tasks. Idempotent. Does not interrupt a
  running task.
- `ConfigError` — returned by `Register`; has exported `Name` and `Reason`
  fields and an `Error() string` method.

## Edge cases

Jitter is added to the interval on every cycle, so the effective period is
`interval + rand[0, jitter)`. With a large jitter relative to the interval the
fire times are visibly irregular; that is the intended behaviour, not drift.

A task that blocks forever will never fire again, because its tick is skipped
while the previous invocation holds the running lock. `Close` will return
without waiting for it.
