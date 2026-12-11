package middleware

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/klemen-forstneric/spark"
)

// Result is the cached outcome of a previous dispatch keyed by an
// idempotency key. All fields are propagated back to the caller on a cache
// hit; Hash is set only when the middleware was configured with a Hasher.
type Result struct {
	Value any
	Err   error
	Hash  uint64
}

// Lease represents an owned in-flight lease on an idempotency key.
type Lease interface {
	// Complete records the result if this lease is still active.
	Complete(ctx context.Context, result Result) error

	// Release drops the lease without recording a result if it is still active.
	Release(ctx context.Context) error
}

// IdempotencyStore persists idempotency leases and their results. Backends
// must implement TryAcquire atomically: a key is either leased by the caller or
// already present.
type IdempotencyStore interface {
	// TryAcquire atomically acquires an in-flight lease on key for the caller.
	// When a completed entry already exists, prior is non-nil and lease is nil,
	// so the caller returns the cached result without invoking the handler.
	// When lease is non-nil with nil prior and nil err, the caller owns the
	// lease and must call Complete or Release on it. ErrCommandInFlight is
	// returned when another in-flight dispatch already holds the lease.
	TryAcquire(ctx context.Context, key string) (lease Lease, prior *Result, err error)
}

// Hasher computes a stable hash of a command's payload. When set on
// IdempotencyConfig, the hash is compared on cache hits to defend against
// an idempotency key being reused with a mutated payload.
type Hasher interface {
	Hash(cmd spark.Command) (uint64, error)
}

// JSONHasher hashes the JSON encoding of a command via FNV-1a. Stable for
// commands whose exported fields fully describe their identity. Commands
// with unexported state or non-marshalable fields need a custom Hasher.
type JSONHasher struct{}

// Hash implements Hasher.
func (JSONHasher) Hash(cmd spark.Command) (uint64, error) {
	data, err := json.Marshal(cmd)
	if err != nil {
		return 0, err
	}
	h := fnv.New64a()
	_, _ = h.Write(data)
	return h.Sum64(), nil
}

var (
	// ErrCommandInFlight is returned when a concurrent dispatch for the
	// same idempotency key is already running. Callers may retry after a
	// short backoff to read the cached result.
	ErrCommandInFlight = errors.New("spark/middleware: command with this idempotency key is already in flight")

	// ErrMissingIdempotencyKey is returned (only when IdempotencyConfig.RequireKey is set) if
	// no idempotency key is present on the context or command.
	ErrMissingIdempotencyKey = errors.New("spark/middleware: no idempotency key on context or command")

	// ErrPayloadMismatch is returned when an idempotency key is reused with
	// a different command payload than the original dispatch. Only emitted
	// when a Hasher is provided to Idempotent.
	ErrPayloadMismatch = errors.New("spark/middleware: idempotency key reused with different command payload")
)

// IdempotencyConfig configures the behavior of the Idempotent middleware.
// All fields are optional and have sensible zero-value defaults.
type IdempotencyConfig struct {
	// RequireKey rejects dispatches that have no idempotency key (neither
	// on the context via spark.WithIdempotencyKey nor via the spark.Keyed
	// interface) with ErrMissingIdempotencyKey. When false, keyless
	// dispatches bypass the middleware.
	RequireKey bool

	// CacheSuccessOnly stores only successful outcomes. Failed dispatches
	// release their lease and can be retried with the same key. When
	// false (default), all outcomes are cached (Stripe-style semantics).
	CacheSuccessOnly bool

	// QualifyByType, when true, appends ":" + cmd.Type() to a key sourced
	// from the context (spark.WithIdempotencyKey). Keys sourced from a
	// spark.Keyed command are used verbatim. Lets one context key (e.g. an
	// event ID) disambiguate the multiple command types dispatched under it.
	QualifyByType bool
}

// Idempotent returns a middleware that deduplicates command dispatches by
// idempotency key. The key is taken from the context
// (spark.WithIdempotencyKey) or, if absent, from the command itself when it
// implements spark.Keyed.
//
// store is required (panics if nil). codec wraps result values for
// cross-process stores (nil passes values through as-is for in-memory stores).
// hasher enables payload binding (nil disables the check). logger reports
// store failures at Warn level (nil defaults to spark.NopLogger).
//
// Order matters: Idempotent must sit outside Retry. Otherwise the second
// retry attempt hits the cache instead of re-executing the work.
func Idempotent(store IdempotencyStore, codec Codec, hasher Hasher, logger spark.LoggerCtx, cfg IdempotencyConfig) spark.Middleware {
	if store == nil {
		panic("spark/middleware: store is required")
	}
	if logger == nil {
		logger = spark.NopLogger
	}

	return func(next spark.Next) spark.Next {
		return func(ctx context.Context, cmd spark.Command) (any, error) {
			key, fromContext, ok := extractKey(ctx, cmd)
			if !ok {
				if cfg.RequireKey {
					return nil, ErrMissingIdempotencyKey
				}
				return next(ctx, cmd)
			}
			if cfg.QualifyByType && fromContext {
				key = key + ":" + cmd.Type()
			}

			var hash uint64
			if hasher != nil {
				h, err := hasher.Hash(cmd)
				if err != nil {
					return nil, err
				}
				hash = h
			}

			lease, prior, err := store.TryAcquire(ctx, key)
			if err != nil {
				return nil, err
			}
			if prior != nil {
				if hasher != nil && prior.Hash != hash {
					return nil, ErrPayloadMismatch
				}
				result, err := unwrap(codec, prior.Value)
				if err != nil {
					return nil, fmt.Errorf("spark/middleware: decode cached result: %w", err)
				}
				return result, prior.Err
			}

			// We now own the lease. If next() panics before we record an
			// outcome, the deferred Release prevents the lease from being
			// orphaned until TTL. Once next() returns we own the cleanup
			// explicitly below, so the defer becomes a no-op.
			leased := true
			defer func() {
				if !leased {
					return
				}
				if relErr := lease.Release(context.WithoutCancel(ctx)); relErr != nil {
					logger.Warn(ctx, "spark/middleware: failed to release orphan idempotency lease",
						"key", key, "command", cmd.Type(), "error", relErr.Error())
				}
			}()

			result, err := next(ctx, cmd)
			leased = false

			// The dispatch has already happened; the cache write is best
			// effort and must not be cancelled by an upstream context
			// expiring (a timeout on the caller, the HTTP request finishing,
			// etc.). Detach the context's cancellation while preserving its
			// values.
			writeCtx := context.WithoutCancel(ctx)

			if err != nil && cfg.CacheSuccessOnly {
				if relErr := lease.Release(writeCtx); relErr != nil {
					logger.Warn(ctx, "spark/middleware: failed to release idempotency lease",
						"key", key, "command", cmd.Type(), "error", relErr.Error())
				}
				return result, err
			}

			stored, wrapErr := wrap(codec, result)
			if wrapErr != nil {
				logger.Warn(ctx, "spark/middleware: failed to encode result for caching",
					"key", key, "command", cmd.Type(), "error", wrapErr.Error())
				if relErr := lease.Release(writeCtx); relErr != nil {
					logger.Warn(ctx, "spark/middleware: failed to release idempotency lease after encode failure",
						"key", key, "command", cmd.Type(), "error", relErr.Error())
				}
				return result, err
			}
			if compErr := lease.Complete(writeCtx, Result{Value: stored, Err: err, Hash: hash}); compErr != nil {
				logger.Warn(ctx, "spark/middleware: failed to complete idempotency lease",
					"key", key, "command", cmd.Type(), "error", compErr.Error())
			}
			return result, err
		}
	}
}

// wrap encodes v via the codec if one is configured; otherwise returns v
// as-is. Stores keep opaque blobs and never need to know about types when
// a codec is wired in.
func wrap(c Codec, v any) (any, error) {
	if c == nil {
		return v, nil
	}
	return c.Marshal(v)
}

// unwrap decodes v via the codec if one is configured and v is a byte slice;
// otherwise returns v as-is.
func unwrap(c Codec, v any) (any, error) {
	if c == nil {
		return v, nil
	}
	data, ok := v.([]byte)
	if !ok {
		return v, nil
	}
	return c.Unmarshal(data)
}

func extractKey(ctx context.Context, cmd spark.Command) (key string, fromContext bool, ok bool) {
	if k, ok := spark.IdempotencyKeyFromContext(ctx); ok {
		return k, true, true
	}
	if keyed, ok := cmd.(spark.Keyed); ok {
		if k := keyed.IdempotencyKey(); k != "" {
			return k, false, true
		}
	}
	return "", false, false
}
