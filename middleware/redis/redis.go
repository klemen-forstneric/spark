// Package redis provides a Redis-backed implementation of
// middleware.IdempotencyStore for use with the Idempotent middleware.
//
// A Codec (configured via middleware.IdempotencyConfig.Codec) is required.
// Results round-trip across the Redis boundary as []byte, so the middleware
// must wrap them via a Codec before Complete and unwrap them after TryAcquire.
// Complete returns an error if the result is not already []byte.
//
// Errors are serialized as their Error() string and reconstructed via
// errors.New on cache hit — this loses error type identity, so errors.Is
// and errors.As against the original sentinel will not match. If you need
// typed errors to survive the cache, encode them into the result value
// instead of relying on the second return value of the handler.
//
// Connection-retry safety: go-redis transparently retries commands when the
// connection drops mid-response. For a naive `SET NX GET` that means the
// first attempt could succeed server-side but the response is lost, and the
// retry would see the key we just wrote and report "already exists" — the
// caller would treat their own lease as a conflict (see
// https://github.com/redis/go-redis/issues/2985). To stay safe, every
// TryAcquire stamps a random nonce into the inflight marker; if a retry reads
// back a marker carrying our nonce, we recognise it as our own write and treat
// the lease as acquired.
package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/klemen-forstneric/spark/middleware"
)

type entryStatus string

const (
	statusInflight entryStatus = "inflight"
	statusDone     entryStatus = "done"
)

// completeScript writes the completed entry only if the key still holds this
// lease's exact inflight JSON marker, preventing a slow worker whose inflight
// TTL expired from overwriting a newer worker's entry.
var completeScript = goredis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	redis.call("set", KEYS[1], ARGV[2], "PX", ARGV[3])
	return 1
end
return 0
`)

// releaseScript deletes the key only if it still holds this lease's exact
// inflight JSON marker, preventing a timed-out worker from deleting a retry's
// in-flight or completed entry.
var releaseScript = goredis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("del", KEYS[1])
end
return 0
`)

// Config tunes a Store's behaviour. All fields are optional; the zero
// value is valid and uses the defaults documented below.
type Config struct {
	// Prefix is prepended to every key. Defaults to "spark:idem:".
	Prefix string

	// InflightTTL bounds how long an unfinished lease can block other
	// dispatchers. Make it longer than the p99 handler duration so
	// well-behaved dispatches never expire mid-flight, but short enough
	// that an orphaned lease from a crashed process is reclaimable in an
	// acceptable window. Defaults to 30 seconds.
	InflightTTL time.Duration

	// CompletedTTL is the lifetime of a cached outcome. Choose based on
	// the longest realistic client retry window. Defaults to 24 hours.
	CompletedTTL time.Duration
}

// Store implements middleware.IdempotencyStore on top of Redis.
type Store struct {
	client       goredis.UniversalClient
	prefix       string
	inflightTTL  time.Duration
	completedTTL time.Duration
	newNonce     func() string
}

// NewStore returns a Redis-backed Store wrapping the given go-redis client
// (any UniversalClient: Client, ClusterClient, Ring, sentinel Client).
// Panics if client is nil.
func NewStore(client goredis.UniversalClient, cfg Config) *Store {
	if client == nil {
		panic("spark/middleware/redis: client is required")
	}
	s := &Store{
		client:       client,
		prefix:       cfg.Prefix,
		inflightTTL:  cfg.InflightTTL,
		completedTTL: cfg.CompletedTTL,
		newNonce:     cryptoNonce,
	}
	if s.prefix == "" {
		s.prefix = "spark:idem:"
	}
	if s.inflightTTL <= 0 {
		s.inflightTTL = 30 * time.Second
	}
	if s.completedTTL <= 0 {
		s.completedTTL = 24 * time.Hour
	}
	return s
}

// cryptoNonce returns 128 bits of randomness as a 32-char hex string.
// Wide enough that two concurrent leases will never collide on it.
func cryptoNonce() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// entry is the on-wire representation of an in-flight lease or completed outcome.
// Nonce is set only on inflight entries and is used to recognise our own
// writes if go-redis transparently retries the TryAcquire command.
type entry struct {
	Status entryStatus `json:"s"`
	Nonce  string      `json:"n,omitempty"`
	Result []byte      `json:"r,omitempty"`
	ErrMsg string      `json:"e,omitempty"`
	Hash   uint64      `json:"h,omitempty"`
}

// TryAcquire implements middleware.IdempotencyStore. The atomic check-and-set
// uses `SET ... NX GET PX <ttl>`: if the key is absent we set the inflight
// marker and return an active Lease; if the key is present NX suppresses
// the write and GET returns the existing value. Requires Redis 7.0+.
//
// The inflight marker carries a fresh nonce. If go-redis transparently
// retries this command after the first attempt landed on the server but
// the response was lost, the retry's GET will return the marker we just
// wrote; we recognise our own nonce and treat the lease as acquired.
func (s *Store) TryAcquire(ctx context.Context, key string) (middleware.Lease, error) {
	nonce := s.newNonce()
	inflight, err := json.Marshal(entry{Status: statusInflight, Nonce: nonce})
	if err != nil {
		return nil, fmt.Errorf("spark/middleware/redis: encode inflight marker: %w", err)
	}

	args := goredis.SetArgs{
		Mode: "NX",
		Get:  true,
		TTL:  s.inflightTTL,
	}

	prior, err := s.client.SetArgs(ctx, s.prefix+key, inflight, args).Result()
	if errors.Is(err, goredis.Nil) {
		return &lease{
			store:    s,
			key:      key,
			inflight: string(inflight),
		}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("spark/middleware/redis: acquire: %w", err)
	}

	var e entry
	if err := json.Unmarshal([]byte(prior), &e); err != nil {
		return nil, fmt.Errorf("spark/middleware/redis: decode entry: %w", err)
	}

	switch {
	case e.Status == statusInflight && e.Nonce == nonce:
		return &lease{
			store:    s,
			key:      key,
			inflight: string(inflight),
		}, nil
	case e.Status == statusInflight:
		return nil, middleware.ErrCommandInFlight
	case e.Status == statusDone:
		out := &middleware.Outcome{Hash: e.Hash}
		if e.ErrMsg != "" {
			out.Err = errors.New(e.ErrMsg)
		}
		if len(e.Result) > 0 {
			out.Result = e.Result
		}
		return &lease{outcome: out}, nil
	default:
		return nil, fmt.Errorf("spark/middleware/redis: unknown entry status %q", e.Status)
	}
}

type lease struct {
	store    *Store
	key      string
	inflight string
	outcome  *middleware.Outcome
}

func (l *lease) Outcome() *middleware.Outcome {
	return l.outcome
}

// Complete records the outcome if this lease's inflight marker is still active.
// The Result field must be []byte (configure middleware.IdempotencyConfig.Codec).
func (l *lease) Complete(ctx context.Context, o middleware.Outcome) error {
	if l.outcome != nil {
		return nil
	}
	e := entry{Status: statusDone, Hash: o.Hash}
	if o.Err != nil {
		e.ErrMsg = o.Err.Error()
	}
	if o.Result != nil {
		data, ok := o.Result.([]byte)
		if !ok {
			return fmt.Errorf("spark/middleware/redis: result must be []byte (configure middleware.IdempotencyConfig.Codec), got %T", o.Result)
		}
		e.Result = data
	}
	data, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("spark/middleware/redis: encode entry: %w", err)
	}
	if err := completeScript.Run(ctx, l.store.client, []string{l.store.prefix + l.key},
		l.inflight, data, strconv.FormatInt(l.store.completedTTL.Milliseconds(), 10)).Err(); err != nil {
		return fmt.Errorf("spark/middleware/redis: complete: %w", err)
	}
	return nil
}

// Release deletes the key if this lease's inflight marker is still active.
func (l *lease) Release(ctx context.Context) error {
	if l.outcome != nil {
		return nil
	}
	if err := releaseScript.Run(ctx, l.store.client, []string{l.store.prefix + l.key}, l.inflight).Err(); err != nil {
		return fmt.Errorf("spark/middleware/redis: release: %w", err)
	}
	return nil
}

var _ middleware.IdempotencyStore = (*Store)(nil)
