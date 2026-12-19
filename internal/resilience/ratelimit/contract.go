//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package ratelimit

import "context"

type decisionMetrics interface {
	Allowed(ctx context.Context, operation string)
	Throttled(ctx context.Context, operation string)
}
