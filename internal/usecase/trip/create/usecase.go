package create

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/betharch/TripGo/internal/domain/trip"
	"github.com/betharch/TripGo/internal/model"
)

type Usecase struct {
	repo    tripRepository
	tx      txManager
	metrics tripMetrics
	log     *slog.Logger
	now     func() time.Time
}

func New(repo tripRepository, tx txManager, metrics tripMetrics, log *slog.Logger, now func() time.Time) *Usecase {
	return &Usecase{repo: repo, tx: tx, metrics: metrics, log: log, now: now}
}

func (u *Usecase) Create(ctx context.Context, in model.NewTrip) (model.Trip, error) {
	created, err := u.newTrip(in)
	if err != nil {
		return model.Trip{}, err
	}

	err = u.tx.Do(ctx, func(ctx context.Context) error {
		return u.save(ctx, created)
	})
	if err != nil {
		return model.Trip{}, err
	}

	u.report(ctx, created)
	return created, nil
}

func (u *Usecase) CreateByCommand(ctx context.Context, commandID uuid.UUID, in model.NewTrip) (bool, error) {
	created, err := u.newTrip(in)
	if err != nil {
		return false, err
	}

	isNew := false
	err = u.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		isNew, err = u.repo.SaveCommand(ctx, commandID, created.ID)
		if err != nil || !isNew {
			return err
		}
		return u.save(ctx, created)
	})
	if err != nil || !isNew {
		return false, err
	}

	u.report(ctx, created)
	return true, nil
}

func (u *Usecase) newTrip(in model.NewTrip) (model.Trip, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return model.Trip{}, fmt.Errorf("generate trip id: %w", err)
	}
	t, err := trip.New(id, in, u.now().UTC().Truncate(time.Microsecond))
	if err != nil {
		return model.Trip{}, err
	}
	return model.Trip(t), nil
}

func (u *Usecase) save(ctx context.Context, t model.Trip) error {
	if err := u.repo.Save(ctx, t); err != nil {
		return err
	}
	return u.repo.AddStatusChange(ctx, model.StatusChange{
		TripID:    t.ID,
		To:        trip.StatusActive,
		Reason:    "trip created",
		ChangedAt: t.StartedAt,
	})
}

func (u *Usecase) report(ctx context.Context, t model.Trip) {
	u.metrics.TripCreated(ctx)
	u.log.InfoContext(ctx, "trip created", "trip_id", t.ID.String())
}
