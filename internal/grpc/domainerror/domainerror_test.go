package domainerror_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/betharch/TripGo/internal/domain/trip"
	"github.com/betharch/TripGo/internal/grpc/domainerror"
)

func TestStatus(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		wantCode    codes.Code
		wantMessage string
	}{
		{
			name:        "validation error keeps its detail",
			err:         fmt.Errorf("create: %w", &trip.ValidationError{Field: "price", Reason: "must be greater than or equal to 0"}),
			wantCode:    codes.InvalidArgument,
			wantMessage: "price must be greater than or equal to 0",
		},
		{
			name:        "trip not found",
			err:         fmt.Errorf("trip 42: %w", trip.ErrTripNotFound),
			wantCode:    codes.NotFound,
			wantMessage: "Trip was not found",
		},
		{
			name:        "trip completed",
			err:         fmt.Errorf("finish trip 42: %w", trip.ErrTripCompleted),
			wantCode:    codes.FailedPrecondition,
			wantMessage: "Operation is not allowed for a completed trip",
		},
		{
			name:        "driver busy",
			err:         fmt.Errorf("%w: %w", trip.ErrDriverBusy, errors.New("duplicate key value")),
			wantCode:    codes.AlreadyExists,
			wantMessage: "Driver already has an active trip",
		},
		{
			name:        "anything else is internal and hides details",
			err:         errors.New("insert trip: password=secret: connection refused"),
			wantCode:    codes.Internal,
			wantMessage: "Internal server error",
		},
		{
			name:        "a cancelled call is internal too",
			err:         fmt.Errorf("select trip: %w", context.Canceled),
			wantCode:    codes.Internal,
			wantMessage: "Internal server error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := domainerror.Status(tt.err)

			assert.Equal(t, tt.wantCode, st.Code())
			assert.Equal(t, tt.wantMessage, st.Message())
		})
	}
}

func TestRespondLogsOnlyInternalErrors(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		wantCode codes.Code
		wantLogs int
	}{
		{name: "client error is not logged", err: trip.ErrTripNotFound, wantCode: codes.NotFound, wantLogs: 0},
		{name: "internal error is logged once", err: errors.New("select trip: connection reset"), wantCode: codes.Internal, wantLogs: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer

			err := domainerror.Respond(context.Background(), slog.New(slog.NewJSONHandler(&logs, nil)), tt.err)

			assert.Equal(t, tt.wantCode, status.Code(err))
			assert.Equal(t, tt.wantLogs, strings.Count(logs.String(), `"msg":"request failed"`))
			assert.NotContains(t, err.Error(), "connection reset")
		})
	}
}
