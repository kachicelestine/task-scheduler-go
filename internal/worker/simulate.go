package worker

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/kachicelestine/task-scheduler-go/internal/task"
)

// Simulate is the stand-in workload that the demo, the benchmarks and the
// chaos test run. The payload says how the attempt behaves:
//
//	sleep:250   take 250 ms, then succeed
//	flaky:2     fail the first 2 attempts, then succeed (a transient fault)
//	fail…       fail every attempt (a poison message; ends in the dead-letter set)
//	hang        never finish (until the attempt times out or is abandoned)
//	anything    take 400–1600 ms, then succeed
//
// flaky and fail also take the usual 400–1600 ms unless they say otherwise
// after a second colon, as in flaky:2:50 or fail:50.
func Simulate(ctx context.Context, t task.Task) (string, error) {
	p := strings.ToLower(strings.TrimSpace(t.Payload))
	kind, arg, _ := strings.Cut(p, ":")

	d := time.Duration(400+rand.IntN(1200)) * time.Millisecond
	failFirst, poison := 0, false
	switch kind {
	case "sleep":
		if ms, err := strconv.Atoi(arg); err == nil && ms >= 0 {
			d = time.Duration(ms) * time.Millisecond
		}
	case "flaky":
		n, rest, _ := strings.Cut(arg, ":")
		failFirst, _ = strconv.Atoi(n)
		if ms, err := strconv.Atoi(rest); err == nil && ms >= 0 {
			d = time.Duration(ms) * time.Millisecond
		}
	case "hang":
		<-ctx.Done()
		return "", context.Cause(ctx)
	default:
		if strings.HasPrefix(kind, "fail") {
			if ms, err := strconv.Atoi(arg); err == nil && ms >= 0 {
				d = time.Duration(ms) * time.Millisecond
			}
			poison = true
		}
	}

	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return "", context.Cause(ctx)
	case <-timer.C:
	}

	if poison {
		return "", errors.New("payload rejected")
	}
	if t.Attempts <= failFirst {
		return "", fmt.Errorf("transient fault on attempt %d of the first %d", t.Attempts, failFirst)
	}
	return fmt.Sprintf("processed %d bytes in %s on attempt %d", len(t.Payload), d.Round(time.Millisecond), t.Attempts), nil
}
