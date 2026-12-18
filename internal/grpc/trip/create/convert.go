package create

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/betharch/TripGo/internal/domain/trip"
	tripv1 "github.com/betharch/TripGo/internal/generated/trip/v1"
	"github.com/betharch/TripGo/internal/model"
)

func params(req *tripv1.CreateTripRequest) (model.NewTrip, error) {
	userID, err := parseID("user_id", req.GetUserId())
	if err != nil {
		return model.NewTrip{}, err
	}
	driverID, err := parseID("driver_id", req.GetDriverId())
	if err != nil {
		return model.NewTrip{}, err
	}
	start, err := point("start_point", req.GetStartPoint())
	if err != nil {
		return model.NewTrip{}, err
	}
	end, err := point("end_point", req.GetEndPoint())
	if err != nil {
		return model.NewTrip{}, err
	}
	if req.GetPrice() == 0 {
		return model.NewTrip{}, required("price")
	}
	return model.NewTrip{UserID: userID, DriverID: driverID, Start: start, End: end, Price: req.GetPrice()}, nil
}

func parseID(field, value string) (uuid.UUID, error) {
	if value == "" {
		return uuid.Nil, required(field)
	}
	id, err := uuid.Parse(value)
	if err != nil || len(value) != 36 {
		return uuid.Nil, &trip.ValidationError{
			Field:  field,
			Reason: "must be a UUID in the form xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
		}
	}
	return id, nil
}

func point(field string, c *tripv1.Coordinates) (model.Point, error) {
	if c == nil {
		return model.Point{}, required(field)
	}
	return model.Point{Latitude: c.GetLatitude(), Longitude: c.GetLongitude()}, nil
}

func required(field string) error {
	return &trip.ValidationError{Field: field, Reason: "is required"}
}

func toProto(t model.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id:             t.ID.String(),
		UserId:         t.UserID.String(),
		DriverId:       t.DriverID.String(),
		StartPoint:     &tripv1.Coordinates{Latitude: t.Start.Latitude, Longitude: t.Start.Longitude},
		EndPoint:       &tripv1.Coordinates{Latitude: t.End.Latitude, Longitude: t.End.Longitude},
		Price:          t.Price,
		Status:         toStatus(t.Status),
		StartedAt:      timestamppb.New(t.StartedAt),
		FinishedAt:     timestamp(t.FinishedAt),
		LastPositionAt: timestamp(t.LastPositionAt),
	}
}

func toStatus(s model.TripStatus) tripv1.TripStatus {
	switch s {
	case trip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

func timestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}
