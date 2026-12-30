package supervisor

import (
	"time"
)

const (
	DefaultBackoffInitial  = 100 * time.Millisecond
	DefaultBackoffMax      = 5 * time.Second
	DefaultStartTimeout    = 15 * time.Second
	DefaultShutdownTimeout = 5 * time.Second
	DefaultStableAfter     = 30 * time.Second
)

// BackoffPolicy controls the delay between a communication child's exit and
// the next launch. Delay(n) is the wait after the n-th consecutive failure.
// A connection that stays healthy for StableAfter resets the failure count.
type BackoffPolicy struct {
	Initial time.Duration
	Max     time.Duration
	Factor  float64
}

func (p BackoffPolicy) withDefaults() (BackoffPolicy, error) {
	if p.Initial < 0 || p.Max < 0 || p.Factor < 0 {
		return BackoffPolicy{}, ErrInvalidConfig
	}
	if p.Initial == 0 {
		p.Initial = DefaultBackoffInitial
	}
	if p.Max == 0 {
		p.Max = DefaultBackoffMax
		if p.Max < p.Initial {
			p.Max = p.Initial
		}
	}
	if p.Factor == 0 {
		p.Factor = 2
	}
	if p.Factor < 1 || p.Max < p.Initial {
		return BackoffPolicy{}, ErrInvalidConfig
	}
	return p, nil
}

// Delay returns the bounded exponential wait after failures consecutive
// child failures. It is exported for status/tests and never adds jitter.
func (p BackoffPolicy) Delay(failures int) time.Duration {
	if failures <= 0 {
		return 0
	}
	delay := float64(p.Initial)
	limit := float64(p.Max)
	for i := 1; i < failures && delay < limit; i++ {
		delay *= p.Factor
	}
	if delay >= limit {
		return p.Max
	}
	if delay <= 0 {
		return p.Initial
	}
	return time.Duration(delay)
}
