package addposition_test

import (
	"context"
	"errors"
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
	"github.com/betharch/TripGo/internal/grpc/trip/addposition"
	"github.com/betharch/TripGo/internal/model"
)

var (
	tripID     = uuid.MustParse("0190f7a2-0000-7000-8000-000000000001")
	recordedAt = time.Date(2026, 12, 6, 12, 5, 0, 0, time.UTC)
)

func validRequest() *tripv1.AddPositionRequest {
	return &tripv1.AddPositionRequest{
		TripId:      tripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 59.9343, Longitude: 30.3351},
		RecordedAt:  timestamppb.New(recordedAt),
	}
}

func handle(uc *Mockusecase, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return addposition.New(uc, slog.New(slog.DiscardHandler)).Handle(context.Background(), req)
}

func TestAddPositionReturnsPosition(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	in := model.NewPosition{Point: model.Point{Latitude: 59.9343, Longitude: 30.3351}, RecordedAt: recordedAt}
	uc.EXPECT().Add(gomock.Any(), tripID, in).Return(model.Position{
		ID: 7, TripID: tripID, Point: in.Point, RecordedAt: recordedAt,
	}, nil)

	got, err := handle(uc, validRequest())

	require.NoError(t, err)
	want := &tripv1.Position{
		Id:          7,
		TripId:      tripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 59.9343, Longitude: 30.3351},
		RecordedAt:  timestamppb.New(recordedAt),
	}
	assert.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
}

func TestAddPositionRejectsInvalidRequest(t *testing.T) {
	tests := []struct {
		name        string
		change      func(*tripv1.AddPositionRequest)
		wantMessage string
	}{
		{
			name:        "missing trip id",
			change:      func(r *tripv1.AddPositionRequest) { r.TripId = "" },
			wantMessage: "trip_id is required",
		},
		{
			name:        "non-canonical trip id",
			change:      func(r *tripv1.AddPositionRequest) { r.TripId = "0190f7a2000070008000000000000001" },
			wantMessage: "trip_id must be a UUID in the form xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
		},
		{
			name:        "missing coordinates",
			change:      func(r *tripv1.AddPositionRequest) { r.Coordinates = nil },
			wantMessage: "coordinates is required",
		},
		{
			name:        "missing recorded at",
			change:      func(r *tripv1.AddPositionRequest) { r.RecordedAt = nil },
			wantMessage: "recorded_at is required",
		},
		{
			name:        "recorded at out of range",
			change:      func(r *tripv1.AddPositionRequest) { r.RecordedAt = &timestamppb.Timestamp{Seconds: 1 << 40} },
			wantMessage: "recorded_at must be a valid timestamp",
		},
		{
			name:        "recorded at with invalid nanos",
			change:      func(r *tripv1.AddPositionRequest) { r.RecordedAt = &timestamppb.Timestamp{Nanos: -1} },
			wantMessage: "recorded_at must be a valid timestamp",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uc := NewMockusecase(gomock.NewController(t))
			req := validRequest()
			tt.change(req)

			got, err := handle(uc, req)

			assert.Nil(t, got)
			assert.Equal(t, codes.InvalidArgument, status.Code(err))
			assert.Equal(t, tt.wantMessage, status.Convert(err).Message())
		})
	}
}

func TestAddPositionMapsUsecaseErrors(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		wantCode    codes.Code
		wantMessage string
	}{
		{
			name:        "domain validation",
			err:         &trip.ValidationError{Field: "coordinates.latitude", Reason: "must be between -90 and 90"},
			wantCode:    codes.InvalidArgument,
			wantMessage: "coordinates.latitude must be between -90 and 90",
		},
		{
			name:        "missing trip",
			err:         fmt.Errorf("trip %s: %w", tripID, trip.ErrTripNotFound),
			wantCode:    codes.NotFound,
			wantMessage: "Trip was not found",
		},
		{
			name:        "completed trip",
			err:         fmt.Errorf("add position: %w", trip.ErrTripCompleted),
			wantCode:    codes.FailedPrecondition,
			wantMessage: "Operation is not allowed for a completed trip",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uc := NewMockusecase(gomock.NewController(t))
			uc.EXPECT().Add(gomock.Any(), tripID, gomock.Any()).Return(model.Position{}, tt.err)

			got, err := handle(uc, validRequest())

			assert.Nil(t, got)
			assert.Equal(t, tt.wantCode, status.Code(err))
			assert.Equal(t, tt.wantMessage, status.Convert(err).Message())
		})
	}
}

func TestAddPositionHidesInternalErrorDetails(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	uc.EXPECT().Add(gomock.Any(), tripID, gomock.Any()).
		Return(model.Position{}, errors.New("insert position: dial tcp 10.0.0.7:5432: connect: connection refused"))

	_, err := handle(uc, validRequest())

	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Equal(t, "Internal server error", status.Convert(err).Message())
	assert.NotContains(t, err.Error(), "10.0.0.7")
}
