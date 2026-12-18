package create_test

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
	"github.com/betharch/TripGo/internal/grpc/trip/create"
	"github.com/betharch/TripGo/internal/model"
)

const (
	userID   = "5cb72c04-7650-45c9-a79b-bcdba0631e0c"
	driverID = "8860b315-ec86-42eb-a17c-7c163d721ff5"
)

func validRequest() *tripv1.CreateTripRequest {
	return &tripv1.CreateTripRequest{
		UserId:     userID,
		DriverId:   driverID,
		StartPoint: &tripv1.Coordinates{Latitude: 59.9398, Longitude: 30.3146},
		EndPoint:   &tripv1.Coordinates{Latitude: 59.9290, Longitude: 30.3626},
		Price:      1450,
	}
}

func wantInput() model.NewTrip {
	return model.NewTrip{
		UserID:   uuid.MustParse(userID),
		DriverID: uuid.MustParse(driverID),
		Start:    model.Point{Latitude: 59.9398, Longitude: 30.3146},
		End:      model.Point{Latitude: 59.9290, Longitude: 30.3626},
		Price:    1450,
	}
}

func handle(uc *Mockusecase, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return create.New(uc, slog.New(slog.DiscardHandler)).Handle(context.Background(), req)
}

func TestCreateReturnsTrip(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	id := uuid.MustParse("0190f7a2-0000-7000-8000-000000000001")
	startedAt := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	uc.EXPECT().Create(gomock.Any(), wantInput()).DoAndReturn(
		func(_ any, in model.NewTrip) (model.Trip, error) {
			t, err := trip.New(id, in, startedAt)
			return model.Trip(t), err
		},
	)

	got, err := handle(uc, validRequest())

	require.NoError(t, err)
	want := &tripv1.Trip{
		Id:         id.String(),
		UserId:     userID,
		DriverId:   driverID,
		StartPoint: &tripv1.Coordinates{Latitude: 59.9398, Longitude: 30.3146},
		EndPoint:   &tripv1.Coordinates{Latitude: 59.9290, Longitude: 30.3626},
		Price:      1450,
		Status:     tripv1.TripStatus_TRIP_STATUS_ACTIVE,
		StartedAt:  timestamppb.New(startedAt),
	}
	assert.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
	assert.Nil(t, got.GetFinishedAt())
	assert.Nil(t, got.GetLastPositionAt())
}

func TestCreateRejectsInvalidRequest(t *testing.T) {
	tests := []struct {
		name        string
		change      func(*tripv1.CreateTripRequest)
		wantMessage string
	}{
		{
			name:        "missing user id",
			change:      func(r *tripv1.CreateTripRequest) { r.UserId = "" },
			wantMessage: "user_id is required",
		},
		{
			name:        "missing driver id",
			change:      func(r *tripv1.CreateTripRequest) { r.DriverId = "" },
			wantMessage: "driver_id is required",
		},
		{
			name:        "non-canonical uuid",
			change:      func(r *tripv1.CreateTripRequest) { r.UserId = "5cb72c04765045c9a79bbcdba0631e0c" },
			wantMessage: "user_id must be a UUID in the form xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
		},
		{
			name:        "not a uuid",
			change:      func(r *tripv1.CreateTripRequest) { r.DriverId = "driver-42" },
			wantMessage: "driver_id must be a UUID in the form xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
		},
		{
			name:        "missing start point",
			change:      func(r *tripv1.CreateTripRequest) { r.StartPoint = nil },
			wantMessage: "start_point is required",
		},
		{
			name:        "missing end point",
			change:      func(r *tripv1.CreateTripRequest) { r.EndPoint = nil },
			wantMessage: "end_point is required",
		},
		{
			name:        "missing price",
			change:      func(r *tripv1.CreateTripRequest) { r.Price = 0 },
			wantMessage: "price is required",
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

func TestCreateLeavesPriceRangeToDomain(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	in := wantInput()
	in.Price = -1
	uc.EXPECT().Create(gomock.Any(), in).
		Return(model.Trip{}, &trip.ValidationError{Field: "price", Reason: "must be greater than or equal to 0"})
	req := validRequest()
	req.Price = -1

	_, err := handle(uc, req)

	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	assert.Equal(t, "price must be greater than or equal to 0", status.Convert(err).Message())
}

func TestCreateRejectsEmptyRequest(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))

	_, err := handle(uc, nil)

	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	assert.Equal(t, "user_id is required", status.Convert(err).Message())
}

func TestCreateMapsUsecaseErrors(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		wantCode    codes.Code
		wantMessage string
	}{
		{
			name:        "domain validation",
			err:         &trip.ValidationError{Field: "price", Reason: "must be greater than or equal to 0"},
			wantCode:    codes.InvalidArgument,
			wantMessage: "price must be greater than or equal to 0",
		},
		{
			name:        "driver busy",
			err:         fmt.Errorf("%w: %w", trip.ErrDriverBusy, errors.New("duplicate key")),
			wantCode:    codes.AlreadyExists,
			wantMessage: "Driver already has an active trip",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uc := NewMockusecase(gomock.NewController(t))
			uc.EXPECT().Create(gomock.Any(), gomock.Any()).Return(model.Trip{}, tt.err)

			got, err := handle(uc, validRequest())

			assert.Nil(t, got)
			assert.Equal(t, tt.wantCode, status.Code(err))
			assert.Equal(t, tt.wantMessage, status.Convert(err).Message())
		})
	}
}

func TestCreateHidesInternalErrorDetails(t *testing.T) {
	uc := NewMockusecase(gomock.NewController(t))
	uc.EXPECT().Create(gomock.Any(), gomock.Any()).
		Return(model.Trip{}, errors.New("insert trip: dial tcp 10.0.0.7:5432: connect: connection refused"))

	_, err := handle(uc, validRequest())

	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Equal(t, "Internal server error", status.Convert(err).Message())
	assert.NotContains(t, err.Error(), "10.0.0.7")
}
