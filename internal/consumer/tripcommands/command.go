package tripcommands

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/betharch/TripGo/internal/domain/trip"
	"github.com/betharch/TripGo/internal/model"
)

var errInvalidJSON = errors.New("command is not a JSON object")

type command struct {
	CommandID  *string `json:"command_id"`
	UserID     *string `json:"user_id"`
	DriverID   *string `json:"driver_id"`
	StartPoint *point  `json:"start_point"`
	EndPoint   *point  `json:"end_point"`
	Price      *int64  `json:"price"`
}

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func decode(value []byte) (uuid.UUID, model.NewTrip, error) {
	var cmd command
	if err := json.Unmarshal(value, &cmd); err != nil {
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) && typeErr.Field != "" {
			return uuid.Nil, model.NewTrip{}, &trip.ValidationError{Field: typeErr.Field, Reason: "has invalid type"}
		}
		return uuid.Nil, model.NewTrip{}, fmt.Errorf("%w: %w", errInvalidJSON, err)
	}
	commandID, err := parseID("command_id", cmd.CommandID)
	if err != nil {
		return uuid.Nil, model.NewTrip{}, err
	}
	userID, err := parseID("user_id", cmd.UserID)
	if err != nil {
		return uuid.Nil, model.NewTrip{}, err
	}
	driverID, err := parseID("driver_id", cmd.DriverID)
	if err != nil {
		return uuid.Nil, model.NewTrip{}, err
	}
	start, err := cmd.StartPoint.parse("start_point")
	if err != nil {
		return uuid.Nil, model.NewTrip{}, err
	}
	end, err := cmd.EndPoint.parse("end_point")
	if err != nil {
		return uuid.Nil, model.NewTrip{}, err
	}
	if cmd.Price == nil {
		return uuid.Nil, model.NewTrip{}, required("price")
	}
	return commandID, model.NewTrip{UserID: userID, DriverID: driverID, Start: start, End: end, Price: *cmd.Price}, nil
}

func parseID(field string, value *string) (uuid.UUID, error) {
	if value == nil {
		return uuid.Nil, required(field)
	}
	id, err := uuid.Parse(*value)
	if err != nil || len(*value) != 36 {
		return uuid.Nil, &trip.ValidationError{
			Field:  field,
			Reason: "must be a UUID in the form xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
		}
	}
	return id, nil
}

func (p *point) parse(field string) (model.Point, error) {
	switch {
	case p == nil:
		return model.Point{}, required(field)
	case p.Latitude == nil:
		return model.Point{}, required(field + ".latitude")
	case p.Longitude == nil:
		return model.Point{}, required(field + ".longitude")
	}
	return model.Point{Latitude: *p.Latitude, Longitude: *p.Longitude}, nil
}

func required(field string) error {
	return &trip.ValidationError{Field: field, Reason: "is required"}
}
