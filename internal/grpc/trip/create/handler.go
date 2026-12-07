package create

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

func (h *Handler) Handle(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	in, err := params(req)
	if err != nil {
		return nil, domainerror.Respond(ctx, h.log, err)
	}
	created, err := h.uc.Create(ctx, in)
	if err != nil {
		return nil, domainerror.Respond(ctx, h.log, err)
	}
	return toProto(created), nil
}
