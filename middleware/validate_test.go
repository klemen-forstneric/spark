package middleware_test

import (
	"context"
	"errors"
	"testing"

	"github.com/klemen-forstneric/spark"
	"github.com/klemen-forstneric/spark/middleware"
)

type validatableCmd struct {
	spark.Result[string]

	Err error
}

func (validatableCmd) Type() string { return "test.validatable" }

func (c validatableCmd) Validate() error { return c.Err }

func TestValidate_ValidCommandReachesHandler(t *testing.T) {
	calls := 0
	next := middleware.Validate()(func(ctx context.Context, cmd spark.Command) (any, error) {
		calls++
		return "ok", nil
	})

	result, err := next(context.Background(), validatableCmd{})
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if result != "ok" {
		t.Fatalf("result = %v, want %q", result, "ok")
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
}

func TestValidate_InvalidCommandStopsBeforeHandler(t *testing.T) {
	wantErr := errors.New("invalid input")
	calls := 0
	next := middleware.Validate()(func(ctx context.Context, cmd spark.Command) (any, error) {
		calls++
		return "ok", nil
	})

	result, err := next(context.Background(), validatableCmd{Err: wantErr})
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	if result != nil {
		t.Fatalf("result = %v, want nil", result)
	}
	if calls != 0 {
		t.Fatalf("calls = %d, want 0", calls)
	}
}

func TestValidate_NonValidatableCommandPassesThrough(t *testing.T) {
	calls := 0
	next := middleware.Validate()(func(ctx context.Context, cmd spark.Command) (any, error) {
		calls++
		return "ok", nil
	})

	result, err := next(context.Background(), testCmd{})
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if result != "ok" {
		t.Fatalf("result = %v, want %q", result, "ok")
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
}

func TestValidate_OutsideIdempotentDoesNotClaimKey(t *testing.T) {
	wantErr := errors.New("invalid input")
	store := newMemStore()
	router := spark.NewRouter(spark.WithMiddleware(
		middleware.Validate(),
		middleware.Idempotent(store, nil, nil, spark.NopLogger, middleware.IdempotencyConfig{}),
	))
	calls := 0
	handler := &validatableHandler{Calls: &calls}
	if err := router.Register(handler); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx := spark.WithIdempotencyKey(context.Background(), "key-1")
	_, err := router.Dispatch(ctx, validatableCmd{Err: wantErr})
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	if calls != 0 {
		t.Fatalf("calls = %d, want 0", calls)
	}
	if _, claimed := store.peek("key-1"); claimed {
		t.Fatalf("idempotency key was claimed for an invalid command")
	}
}

type validatableHandler struct {
	Calls *int
}

func (h *validatableHandler) Handle(_ context.Context, _ validatableCmd) (string, error) {
	*h.Calls++
	return "ok", nil
}
