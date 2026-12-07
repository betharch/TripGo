package finish_test

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/betharch/TripGo/internal/domain/trip"
	tripv1 "github.com/betharch/TripGo/internal/generated/trip/v1"
	"github.com/betharch/TripGo/internal/grpc/trip/finish"
	"github.com/betharch/TripGo/internal/model"
)

var (
	id       = uuid.MustParse("0190f7a2-0000-7000-8000-000000000001")
	userID   = uuid.MustParse("5cb72c04-7650-45c9-a79b-bcdba0631e0c")
	driverID = uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5")
)

func handle(uc *Mockusecase, tripID string) (*tripv1.Trip, error) {
	return finish.New(uc, slog.New(slog.DiscardHandler)).
		Handle(context.Background(), &tripv1.FinishTripRequest{TripId: tripID})
}

func TestFinishReturnsCompletedTrip(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	startedAt := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	finishedAt := startedAt.Add(25 * time.Minute)
	uc.EXPECT().Finish(gomock.Any(), id).Return(model.Trip{
		ID: id, UserID: userID, DriverID: driverID,
		Start: model.Point{Latitude: 59.9398, Longitude: 30.3146},
		End:   model.Point{Latitude: 59.9290, Longitude: 30.3626},
		Price: 1450, Status: trip.StatusCompleted,
		StartedAt: startedAt, FinishedAt: &finishedAt,
	}, nil)

	got, err := handle(uc, id.String())

	require.NoError(t, err)
	want := &tripv1.Trip{
		Id:         id.String(),
		UserId:     userID.String(),
		DriverId:   driverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: 59.9398, Longitude: 30.3146},
		EndPoint:   &tripv1.Coordinates{Latitude: 59.9290, Longitude: 30.3626},
		Price:      1450,
		Status:     tripv1.TripStatus_TRIP_STATUS_COMPLETED,
		StartedAt:  timestamppb.New(startedAt),
		FinishedAt: timestamppb.New(finishedAt),
	}
	assert.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
	assert.Nil(t, got.GetLastPositionAt())
}

func TestFinishMapsUsecaseErrors(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		wantCode    codes.Code
		wantMessage string
	}{
		{
			name:        "completed trip",
			err:         fmt.Errorf("finish trip %s: %w", id, trip.ErrTripCompleted),
			wantCode:    codes.FailedPrecondition,
			wantMessage: "Operation is not allowed for a completed trip",
		},
		{
			name:        "missing trip",
			err:         fmt.Errorf("trip %s: %w", id, trip.ErrTripNotFound),
			wantCode:    codes.NotFound,
			wantMessage: "Trip was not found",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uc := NewMockusecase(gomock.NewController(t))
			uc.EXPECT().Finish(gomock.Any(), id).Return(model.Trip{}, tt.err)

			got, err := handle(uc, id.String())

			assert.Nil(t, got)
			assert.Equal(t, tt.wantCode, status.Code(err))
			assert.Equal(t, tt.wantMessage, status.Convert(err).Message())
		})
	}
}

func TestFinishRejectsInvalidTripID(t *testing.T) {
	tests := []struct {
		name        string
		tripID      string
		wantMessage string
	}{
		{name: "empty", tripID: "", wantMessage: "trip_id is required"},
		{name: "non-canonical uuid", tripID: "0190f7a2000070008000000000000001", wantMessage: "trip_id must be a UUID in the form xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uc := NewMockusecase(gomock.NewController(t))

			got, err := handle(uc, tt.tripID)

			assert.Nil(t, got)
			assert.Equal(t, codes.InvalidArgument, status.Code(err))
			assert.Equal(t, tt.wantMessage, status.Convert(err).Message())
		})
	}
}
