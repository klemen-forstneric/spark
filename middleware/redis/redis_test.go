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
	lease, err := store.TryAcquire(context.Background(), "k")
	if err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}
	if lease == nil || lease.Outcome() != nil {
		t.Fatalf("expected active lease on fresh acquire, got lease=%v outcome=%+v", lease, lease.Outcome())
	}
}

func TestTryAcquireInflight(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	if _, err := store.TryAcquire(ctx, "k"); err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	lease, err := store.TryAcquire(ctx, "k")
	if !errors.Is(err, middleware.ErrCommandInFlight) || lease != nil {
		t.Fatalf("expected ErrCommandInFlight, got lease=%v err=%v", lease, err)
	}
}

func TestCompleteAndCacheHit(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	lease, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}
	if err := lease.Complete(ctx, middleware.Outcome{
		Result: []byte(`{"id":"u1"}`),
		Hash:   42,
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	lease2, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("second TryAcquire: %v", err)
	}
	prior := lease2.Outcome()
	if prior == nil {
		t.Fatal("expected completed lease with non-nil outcome")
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

func TestCompleteRoundTripsErr(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	lease, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}
	if err := lease.Complete(ctx, middleware.Outcome{
		Err: errors.New("boom"),
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	lease2, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("second TryAcquire: %v", err)
	}
	prior := lease2.Outcome()
	if prior == nil || prior.Err == nil || prior.Err.Error() != "boom" {
		t.Fatalf("expected err=boom, got %+v", prior)
	}
}

func TestRelease(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	lease, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}
	if err := lease.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	lease2, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("TryAcquire after release: %v", err)
	}
	if lease2 == nil || lease2.Outcome() != nil {
		t.Fatalf("expected active lease after release, got lease=%v", lease2)
	}
}

func TestInflightTTLExpires(t *testing.T) {
	store, mr := newStore(t)
	ctx := context.Background()
	if _, err := store.TryAcquire(ctx, "k"); err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}
	mr.FastForward(2 * time.Second)
	lease, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("TryAcquire after TTL: %v", err)
	}
	if lease == nil || lease.Outcome() != nil {
		t.Fatalf("expected active lease after inflight TTL, got lease=%v", lease)
	}
}

func TestCompleteRejectsNonByteResult(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()
	lease, err := store.TryAcquire(ctx, "k")
	if err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}
	if err := lease.Complete(ctx, middleware.Outcome{Result: "not bytes"}); err == nil {
		t.Fatal("expected error for non-[]byte result")
	}
}

func TestStaleLeaseCannotDeleteOrOverwriteNewerEntry(t *testing.T) {
	store, mr := newStore(t)
	ctx := context.Background()

	stale, err := store.TryAcquire(ctx, "k")
	if err != nil || stale == nil || stale.Outcome() != nil {
		t.Fatalf("first TryAcquire: lease=%v err=%v", stale, err)
	}

	// Simulate slow handler exceeding InflightTTL.
	mr.FastForward(2 * time.Second)

	fresh, err := store.TryAcquire(ctx, "k")
	if err != nil || fresh == nil || fresh.Outcome() != nil {
		t.Fatalf("second TryAcquire: lease=%v err=%v", fresh, err)
	}
	if err := fresh.Complete(ctx, middleware.Outcome{Result: []byte(`"fresh"`), Hash: 7}); err != nil {
		t.Fatalf("fresh Complete: %v", err)
	}

	// Stale worker failing late must NOT delete the completed result.
	if err := stale.Release(ctx); err != nil {
		t.Fatalf("stale Release: %v", err)
	}
	// Stale worker succeeding late must NOT overwrite the completed result.
	if err := stale.Complete(ctx, middleware.Outcome{Result: []byte(`"stale"`), Hash: 99}); err != nil {
		t.Fatalf("stale Complete: %v", err)
	}

	gotLease, err := store.TryAcquire(ctx, "k")
	if err != nil || gotLease == nil || gotLease.Outcome() == nil {
		t.Fatalf("expected fresh cached outcome, got lease=%v err=%v", gotLease, err)
	}
	got := gotLease.Outcome()
	if string(got.Result.([]byte)) != `"fresh"` || got.Hash != 7 {
		t.Fatalf("entry was corrupted by stale lease: %+v", got)
	}
}
