package journal

import (
	"context"
	"crypto/rand"
	"math/big"
	"time"
)

const (
	backoffMultiplier = 2
	backoffJitterHalf = 2
	maxRetryBackoff   = 30 * time.Second
)

type retryBackoff struct {
	current time.Duration
}

func (b *retryBackoff) Reset() {
	b.current = 0
}

func (b *retryBackoff) Wait(ctx context.Context) error {
	if b.current == 0 {
		b.current = time.Second
	} else {
		b.current = min(b.current*backoffMultiplier, maxRetryBackoff)
	}
	jitterLimit := big.NewInt(int64(b.current/backoffJitterHalf) + 1)
	jitterValue, err := rand.Int(rand.Reader, jitterLimit)
	if err != nil {
		return err
	}
	jitter := time.Duration(jitterValue.Int64())
	timer := time.NewTimer(b.current/backoffJitterHalf + jitter)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
