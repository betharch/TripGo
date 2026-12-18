package get

import (
	"context"
	"log/slog"

	tripv1 "github.com/betharch/TripGo/internal/generated/trip/v1"
	"github.com/betharch/TripGo/internal/grpc/domainerror"
)

type Handler struct {
	uc  usecase
	log *slog.Logger
}

func New(uc usecase, log *slog.Logger) *Handler {
	return &Handler{uc: uc, log: log}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	id, err := parseID("trip_id", req.GetTripId())
	if err != nil {
		return nil, domainerror.Respond(ctx, h.log, err)
	}
	t, err := h.uc.Get(ctx, id)
	if err != nil {
		return nil, domainerror.Respond(ctx, h.log, err)
	}
	return toProto(t), nil
}
