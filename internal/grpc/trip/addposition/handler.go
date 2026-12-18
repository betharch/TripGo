package addposition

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

func (h *Handler) Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	tripID, in, err := params(req)
	if err != nil {
		return nil, domainerror.Respond(ctx, h.log, err)
	}
	saved, err := h.uc.Add(ctx, tripID, in)
	if err != nil {
		return nil, domainerror.Respond(ctx, h.log, err)
	}
	return toProto(saved), nil
}
