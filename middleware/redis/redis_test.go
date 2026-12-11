package redis_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	"github.com/klemen-forstneric/spark/middleware"
	sparkredis "github.com/klemen-forstneric/spark/middleware/redis"
)

func newStore(t *testing.T) (*sparkredis.Store, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store := sparkredis.NewStore(client, sparkredis.Config{
		InflightTTL:  time.Second,
		CompletedTTL: time.Minute,
	})
	return store, mr
}

func TestTryAcquire(t *testing.T) {
	store, _ := newStore(t)
	lease, prior, err := store.TryAcquire(context.Background(), "k")
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if prior != nil || lease == nil {
		t.Fatalf("expected non-nil lease and nil prior on fresh claim, got lease=%v prior=%+v", lease, prior)
	}
}

func TestTryAcquireInflight(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	if _, _, err := store.TryAcquire(ctx, "k"); err != nil {
		t.Fatalf("first claim: %v", err)
	}
	lease, prior, err := store.TryAcquire(ctx, "k")
	if !errors.Is(err, middleware.ErrCommandInFlight) || lease != nil {
		t.Fatalf("expected ErrCommandInFlight, got lease=%v prior=%+v err=%v", lease, prior, err)
	}
}

func TestSaveAndCacheHit(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	lease, _, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := lease.Save(ctx, middleware.IdempotencyResult{
		Result: []byte(`{"id":"u1"}`),
		Hash:   42,
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}

	lease2, prior, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("second Claim: %v", err)
	}
	if lease2 != nil || prior == nil {
		t.Fatalf("expected cached entry with nil lease, got lease=%v prior=%+v", lease2, prior)
	}
	got, ok := prior.Result.([]byte)
	if !ok {
		t.Fatalf("Result type %T, want []byte", prior.Result)
	}
	if string(got) != `{"id":"u1"}` {
		t.Fatalf("Result: %s", got)
	}
	if prior.Hash != 42 {
		t.Fatalf("Hash: %d", prior.Hash)
	}
	if prior.Err != nil {
		t.Fatalf("Err: %v", prior.Err)
	}
}

func TestSaveRoundTripsErr(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	lease, _, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := lease.Save(ctx, middleware.IdempotencyResult{
		Err: errors.New("boom"),
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	_, prior, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("second Claim: %v", err)
	}
	if prior == nil || prior.Err == nil || prior.Err.Error() != "boom" {
		t.Fatalf("expected err=boom, got %+v", prior)
	}
}

func TestRelease(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	lease, _, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := lease.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	lease2, prior, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("Claim after release: %v", err)
	}
	if lease2 == nil || prior != nil {
		t.Fatalf("expected fresh lease after release, got lease=%v prior=%+v", lease2, prior)
	}
}

func TestInflightTTLExpires(t *testing.T) {
	store, mr := newStore(t)
	ctx := context.Background()
	if _, _, err := store.TryAcquire(ctx, "k"); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	mr.FastForward(2 * time.Second)
	lease, prior, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("Claim after TTL: %v", err)
	}
	if lease == nil || prior != nil {
		t.Fatalf("expected reclaim after inflight TTL, got lease=%v prior=%+v", lease, prior)
	}
}

func TestSaveRejectsNonByteResult(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	lease, _, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := lease.Save(ctx, middleware.IdempotencyResult{Result: "not bytes"}); err == nil {
		t.Fatal("expected error for non-[]byte result")
	}
}

func TestStaleLeaseCannotDeleteOrOverwriteNewerEntry(t *testing.T) {
	store, mr := newStore(t)
	ctx := context.Background()

	stale, prior, err := store.TryAcquire(ctx, "k")
	if err != nil || prior != nil || stale == nil {
		t.Fatalf("first Claim: lease=%v prior=%v err=%v", stale, prior, err)
	}

	// Simulate slow handler exceeding InflightTTL.
	mr.FastForward(2 * time.Second)

	fresh, prior, err := store.TryAcquire(ctx, "k")
	if err != nil || prior != nil || fresh == nil {
		t.Fatalf("second Claim: lease=%v prior=%v err=%v", fresh, prior, err)
	}
	if err := fresh.Save(ctx, middleware.IdempotencyResult{Result: []byte(`"fresh"`), Hash: 7}); err != nil {
		t.Fatalf("fresh Save: %v", err)
	}

	// Stale worker failing late must NOT delete the completed result.
	if err := stale.Release(ctx); err != nil {
		t.Fatalf("stale Release: %v", err)
	}
	// Stale worker succeeding late must NOT overwrite the completed result.
	if err := stale.Save(ctx, middleware.IdempotencyResult{Result: []byte(`"stale"`), Hash: 99}); err != nil {
		t.Fatalf("stale Save: %v", err)
	}

	_, got, err := store.TryAcquire(ctx, "k")
	if err != nil || got == nil {
		t.Fatalf("expected fresh cached result, got prior=%v err=%v", got, err)
	}
	if string(got.Result.([]byte)) != `"fresh"` || got.Hash != 7 {
		t.Fatalf("entry was corrupted by stale lease: %+v", got)
	}
}
