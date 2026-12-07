package get_test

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
	"github.com/betharch/TripGo/internal/grpc/trip/get"
	"github.com/betharch/TripGo/internal/model"
)

var (
	id       = uuid.MustParse("0190f7a2-0000-7000-8000-000000000001")
	userID   = uuid.MustParse("5cb72c04-7650-45c9-a79b-bcdba0631e0c")
	driverID = uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5")
)

func handle(uc *Mockusecase, tripID string) (*tripv1.Trip, error) {
	return get.New(uc, slog.New(slog.DiscardHandler)).
		Handle(context.Background(), &tripv1.GetTripRequest{TripId: tripID})
}

func TestGetReturnsTrip(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	moscow := time.FixedZone("MSK", 3*60*60)
	startedAt := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	finishedAt := time.Date(2026, 12, 6, 15, 25, 0, 0, moscow)
	lastPositionAt := finishedAt.Add(-time.Minute)
	uc.EXPECT().Get(gomock.Any(), id).Return(model.Trip{
		ID: id, UserID: userID, DriverID: driverID,
		Start: model.Point{Latitude: 59.9398, Longitude: 30.3146},
		End:   model.Point{Latitude: 59.9290, Longitude: 30.3626},
		Price: 1450, Status: trip.StatusCompleted,
		StartedAt: startedAt, FinishedAt: &finishedAt, LastPositionAt: &lastPositionAt,
	}, nil)

	got, err := handle(uc, id.String())

	require.NoError(t, err)
	want := &tripv1.Trip{
		Id:             id.String(),
		UserId:         userID.String(),
		DriverId:       driverID.String(),
		StartPoint:     &tripv1.Coordinates{Latitude: 59.9398, Longitude: 30.3146},
		EndPoint:       &tripv1.Coordinates{Latitude: 59.9290, Longitude: 30.3626},
		Price:          1450,
		Status:         tripv1.TripStatus_TRIP_STATUS_COMPLETED,
		StartedAt:      timestamppb.New(startedAt),
		FinishedAt:     timestamppb.New(time.Date(2026, 12, 6, 12, 25, 0, 0, time.UTC)),
		LastPositionAt: timestamppb.New(time.Date(2026, 12, 6, 12, 24, 0, 0, time.UTC)),
	}
	assert.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
}

func TestGetLeavesMissingTimesUnset(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	uc.EXPECT().Get(gomock.Any(), id).Return(model.Trip{
		ID: id, Status: trip.StatusActive, StartedAt: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC),
	}, nil)

	got, err := handle(uc, id.String())

	require.NoError(t, err)
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, got.GetStatus())
	assert.Nil(t, got.GetFinishedAt())
	assert.Nil(t, got.GetLastPositionAt())
}

func TestGetMapsUnknownStatusToUnspecified(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	uc.EXPECT().Get(gomock.Any(), id).Return(model.Trip{ID: id, Status: "paused"}, nil)

	got, err := handle(uc, id.String())

	require.NoError(t, err)
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, got.GetStatus())
}

func TestGetMissingTripIsNotFound(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	uc.EXPECT().Get(gomock.Any(), id).Return(model.Trip{}, fmt.Errorf("trip %s: %w", id, trip.ErrTripNotFound))

	got, err := handle(uc, id.String())

	assert.Nil(t, got)
	assert.Equal(t, codes.NotFound, status.Code(err))
	assert.Equal(t, "Trip was not found", status.Convert(err).Message())
}

func TestGetRejectsInvalidTripID(t *testing.T) {
	tests := []struct {
		name        string
		tripID      string
		wantMessage string
	}{
		{name: "empty", tripID: "", wantMessage: "trip_id is required"},
		{name: "not a uuid", tripID: "42", wantMessage: "trip_id must be a UUID in the form xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"},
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
