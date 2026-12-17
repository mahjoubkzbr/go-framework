package queue

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/internal/telemetry"
)

// unboundedUniqueTTL is the lock lifetime for a job with Options.Unique and no
// explicit Options.UniqueFor. It fits every supported cache backend without
// overflowing duration arithmetic or database timestamp ranges.
const unboundedUniqueTTL = 100 * 365 * 24 * time.Hour

// uniqueLock holds a unique job's lock identity, lifetime in nanoseconds, and
// active owner token inside a queued payload.
type uniqueLock struct {
	// ID is the job's UniqueID as uniqueID digests it.
	ID    string `json:"id,omitempty"`
	TTL   int64  `json:"ttl"`
	Owner string `json:"owner,omitempty"`
}

// uniqueID returns the ID that names a unique job's lock: the hex SHA-256
// digest of the job's UniqueID, or empty when it has none. A UniqueID can be
// any text, such as a URL, but the database store's lock table holds names
// of up to 255 characters and, on MySQL, compares them without regard to case
// or accents, so the lock is named with 64 lowercase hex digits instead.
func uniqueID(id string) string {
	if id == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(id))

	return hex.EncodeToString(sum[:])
}

func (u uniqueLock) ttl() time.Duration {
	return time.Duration(u.TTL)
}

// key names the lock after the job and the payload's ID. Workers of earlier
// releases name it the same way, so a job queued by one release unlocks when
// a worker of the other finishes it, and a payload queued before IDs were
// digested still names the lock it holds.
func (u uniqueLock) key(job string) string {
	return fmt.Sprintf("laravel:unique:%d:%s:%s", len(job), job, u.ID)
}

func cloneUnique(u *uniqueLock) *uniqueLock {
	if u == nil {
		return nil
	}
	copied := *u

	return &copied
}

func (q *Queue) uniqueLock(job string, u *uniqueLock) *cache.AtomicLock {
	return q.shared.cache.Lock(u.key(job), u.ttl())
}

// acquireUnique acquires p's unique lock, records its owner token on p, and
// returns a release callback for error paths along with whether the lock was
// acquired. When another dispatch holds the lock, it returns (false, nil, nil).
func (q *Queue) acquireUnique(ctx context.Context, p *payload) (acquired bool, release func(), err error) {
	if p.Unique == nil {
		return true, nil, nil
	}
	lock := q.uniqueLock(p.Job, p.Unique)
	acquired, err = lock.Acquire(ctx)
	if err != nil {
		if ctx.Err() != nil {
			_, _ = lock.Release(ctx)
		}
		return false, nil, err
	}
	if !acquired {
		return false, nil, nil
	}
	p.Unique.Owner = lock.Owner()

	return true, func() {
		if _, releaseErr := lock.Release(ctx); releaseErr != nil {
			q.shared.logger.WarnContext(telemetry.LoggingError(ctx, releaseErr), "couldn't release a unique job lock", "job", p.Job, "error", releaseErr)
		}
	}, nil
}

// releaseUnique releases p's unique lock if this payload owns it and clears
// p.Unique so subsequent settlement steps do not release it again.
func (q *Queue) releaseUnique(ctx context.Context, p *payload) error {
	if p.Unique == nil || p.Unique.Owner == "" {
		return nil
	}
	_, err := q.shared.cache.RestoreLock(p.Unique.key(p.Job), p.Unique.Owner).Release(ctx)
	if err != nil {
		return err
	}
	p.Unique = nil

	return nil
}

// releaseUniqueBestEffort releases p's unique lock after a worker settles a
// job, logging any cache error without failing job settlement.
func (q *Queue) releaseUniqueBestEffort(ctx context.Context, p *payload) {
	if err := q.releaseUnique(ctx, p); err != nil {
		q.shared.logger.WarnContext(telemetry.LoggingError(ctx, err), "couldn't release a unique job lock", "job", p.Job, "error", err)
	}
}
