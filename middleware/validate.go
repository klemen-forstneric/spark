package middleware

import (
	"context"

	"github.com/klemen-forstneric/spark"
)

// Validate returns a middleware that validates commands implementing
// spark.Validatable before passing them to the next handler.
//
// Place Validate outside Idempotent and Retry so invalid commands never claim
// an idempotency key or trigger retries.
func Validate() spark.Middleware {
	return func(next spark.Next) spark.Next {
		return func(ctx context.Context, cmd spark.Command) (any, error) {
			if v, ok := cmd.(spark.Validatable); ok {
				if err := v.Validate(); err != nil {
					return nil, err
				}
			}
			return next(ctx, cmd)
		}
	}
}
