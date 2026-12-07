package addposition

import (
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/betharch/TripGo/internal/domain/trip"
	tripv1 "github.com/betharch/TripGo/internal/generated/trip/v1"
	"github.com/betharch/TripGo/internal/model"
)

func params(req *tripv1.AddPositionRequest) (uuid.UUID, model.NewPosition, error) {
	tripID, err := parseID("trip_id", req.GetTripId())
	if err != nil {
		return uuid.Nil, model.NewPosition{}, err
	}
	coordinates := req.GetCoordinates()
	if coordinates == nil {
		return uuid.Nil, model.NewPosition{}, required("coordinates")
	}
	recordedAt := req.GetRecordedAt()
	if recordedAt == nil {
		return uuid.Nil, model.NewPosition{}, required("recorded_at")
	}
	if err := recordedAt.CheckValid(); err != nil {
		return uuid.Nil, model.NewPosition{}, &trip.ValidationError{Field: "recorded_at", Reason: "must be a valid timestamp"}
	}
	return tripID, model.NewPosition{
		Point:      model.Point{Latitude: coordinates.GetLatitude(), Longitude: coordinates.GetLongitude()},
		RecordedAt: recordedAt.AsTime(),
	}, nil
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

func required(field string) error {
	return &trip.ValidationError{Field: field, Reason: "is required"}
}

func toProto(p model.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          p.ID,
		TripId:      p.TripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: p.Point.Latitude, Longitude: p.Point.Longitude},
		RecordedAt:  timestamppb.New(p.RecordedAt),
	}
}
