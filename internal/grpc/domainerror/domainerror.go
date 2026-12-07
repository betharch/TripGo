package domainerror

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/betharch/TripGo/internal/domain/trip"
)

func Status(err error) *status.Status {
	var invalid *trip.ValidationError
	switch {
	case errors.As(err, &invalid):
		return status.New(codes.InvalidArgument, invalid.Error())
	case errors.Is(err, trip.ErrTripNotFound):
		return status.New(codes.NotFound, "Trip was not found")
	case errors.Is(err, trip.ErrTripCompleted):
		return status.New(codes.FailedPrecondition, "Operation is not allowed for a completed trip")
	case errors.Is(err, trip.ErrDriverBusy):
		return status.New(codes.AlreadyExists, "Driver already has an active trip")
	default:
		return status.New(codes.Internal, "Internal server error")
	}
}

func Respond(ctx context.Context, log *slog.Logger, err error) error {
	st := Status(err)
	if st.Code() == codes.Internal {
		log.ErrorContext(ctx, "request failed", "error", err)
	}
	return st.Err()
}
