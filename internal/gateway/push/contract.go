//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package push

import (
	"context"
	"time"

	"github.com/betharch/TripGo/internal/resilience/breaker"
)

type (
	retrier interface {
		Do(ctx context.Context, call func(context.Context) error, retryable func(error) (bool, time.Duration)) error
	}

	limiter interface {
		Wait(ctx context.Context) error
	}

	circuit interface {
		Acquire(ctx context.Context) (breaker.Permit, bool)
	}
)
