package auxauth

import (
	"sync"
	"time"
)

// tokenBucket is a token bucket on an injected clock: rate tokens a second
// up to burst. TokenReviews of cache misses pass through one (two lanes,
// Verifier), so a flood of bogus tokens cannot turn into a flood of API
// calls.
type tokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func newTokenBucket(rate, burst float64) *tokenBucket {
	return &tokenBucket{rate: rate, burst: burst, tokens: burst}
}

// take spends one token at now, if there is one.
func (b *tokenBucket) take(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.last.IsZero() && now.After(b.last) {
		b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
	}
	if b.last.IsZero() || now.After(b.last) {
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// full reports whether the bucket would hold its whole burst at now: it is
// then the same as a fresh one.
func (b *tokenBucket) full(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	tokens := b.tokens
	if !b.last.IsZero() && now.After(b.last) {
		tokens = min(b.burst, tokens+now.Sub(b.last).Seconds()*b.rate)
	}
	return tokens >= b.burst
}
