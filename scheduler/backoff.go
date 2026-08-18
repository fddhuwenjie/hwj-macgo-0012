package scheduler

import (
	"math"
	"time"
)

// ExponentialBackoff 指数退避
type ExponentialBackoff struct {
	Initial time.Duration
	Max     time.Duration
	Factor  float64
}

func NewExponentialBackoff(initial, max time.Duration, factor float64) *ExponentialBackoff {
	if factor <= 0 {
		factor = 2.0
	}
	return &ExponentialBackoff{Initial: initial, Max: max, Factor: factor}
}

func (b *ExponentialBackoff) Duration(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	d := float64(b.Initial) * math.Pow(b.Factor, float64(attempt))
	if d > float64(b.Max) && b.Max > 0 {
		return b.Max
	}
	return time.Duration(d)
}
