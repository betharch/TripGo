package listpositions

import (
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/betharch/TripGo/internal/domain/trip"
	tripv1 "github.com/betharch/TripGo/internal/generated/trip/v1"
	"github.com/betharch/TripGo/internal/model"
)

func parseID(field, value string) (uuid.UUID, error) {
	if value == "" {
		return uuid.Nil, &trip.ValidationError{Field: field, Reason: "is required"}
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

func toProto(positions []model.Position) *tripv1.ListPositionsResponse {
	items := make([]*tripv1.Position, 0, len(positions))
	for _, p := range positions {
		items = append(items, &tripv1.Position{
			Id:          p.ID,
			TripId:      p.TripID.String(),
			Coordinates: &tripv1.Coordinates{Latitude: p.Point.Latitude, Longitude: p.Point.Longitude},
			RecordedAt:  timestamppb.New(p.RecordedAt),
		})
	}
	return &tripv1.ListPositionsResponse{Positions: items}
}
