package listpositions_test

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
	"github.com/betharch/TripGo/internal/grpc/trip/listpositions"
	"github.com/betharch/TripGo/internal/model"
)

var tripID = uuid.MustParse("0190f7a2-0000-7000-8000-000000000001")

func handle(uc *Mockusecase, id string) (*tripv1.ListPositionsResponse, error) {
	return listpositions.New(uc, slog.New(slog.DiscardHandler)).
		Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: id})
}

func TestListPositionsReturnsRouteInGivenOrder(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	first := time.Date(2026, 12, 6, 12, 5, 0, 0, time.UTC)
	second := first.Add(time.Minute)
	uc.EXPECT().List(gomock.Any(), tripID).Return([]model.Position{
		{ID: 2, TripID: tripID, Point: model.Point{Latitude: 59.9343, Longitude: 30.3351}, RecordedAt: first},
		{ID: 1, TripID: tripID, Point: model.Point{Latitude: 59.9311, Longitude: 30.3609}, RecordedAt: second},
	}, nil)

	got, err := handle(uc, tripID.String())

	require.NoError(t, err)
	want := &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{
		{
			Id: 2, TripId: tripID.String(),
			Coordinates: &tripv1.Coordinates{Latitude: 59.9343, Longitude: 30.3351},
			RecordedAt:  timestamppb.New(first),
		},
		{
			Id: 1, TripId: tripID.String(),
			Coordinates: &tripv1.Coordinates{Latitude: 59.9311, Longitude: 30.3609},
			RecordedAt:  timestamppb.New(second),
		},
	}}
	assert.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
}

func TestListPositionsOfTripWithoutPositionsIsEmpty(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	uc.EXPECT().List(gomock.Any(), tripID).Return(nil, nil)

	got, err := handle(uc, tripID.String())

	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Empty(t, got.GetPositions())
}

func TestListPositionsOfMissingTripIsNotFound(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	uc.EXPECT().List(gomock.Any(), tripID).Return(nil, fmt.Errorf("trip %s: %w", tripID, trip.ErrTripNotFound))

	got, err := handle(uc, tripID.String())

	assert.Nil(t, got)
	assert.Equal(t, codes.NotFound, status.Code(err))
	assert.Equal(t, "Trip was not found", status.Convert(err).Message())
}

func TestListPositionsRejectsInvalidTripID(t *testing.T) {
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
