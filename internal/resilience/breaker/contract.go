//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package breaker

import "context"

type transitionMetrics interface {
	BreakerMoved(ctx context.Context, operation, state string)
}
