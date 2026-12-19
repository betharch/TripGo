//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package retry

import "context"

type attemptMetrics interface {
	Retried(ctx context.Context, operation string)
	RetrySucceeded(ctx context.Context, operation string)
	RetryExhausted(ctx context.Context, operation string)
}
