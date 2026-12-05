package applicationinteraction

import (
	domaininteraction "GCFeed/internal/domain/interaction"
	inframetrics "GCFeed/internal/infra/metrics"
	"context"
	"errors"
	"time"
)

type ActionEventConsumer interface {
	ConsumeActionChanged(ctx context.Context, handler func(context.Context, *ActionChangedEvent) error) error
}

type actionEventRepository interface {
	ApplyActionEvent(ctx context.Context, userID, videoID int64, actionType string, active bool, idempotencyKey string, version int64) (int, error)
}

type ActionWorker struct {
	repo     domaininteraction.Repository
	consumer ActionEventConsumer
	complete func(context.Context, *ActionChangedEvent) error
	effects  *Service
}

func NewActionWorker(repo domaininteraction.Repository, consumer ActionEventConsumer) *ActionWorker {
	return &ActionWorker{
		repo:     repo,
		consumer: consumer,
	}
}

func (w *ActionWorker) OnVersionedActionCommitted(complete func(context.Context, *ActionChangedEvent) error) {
	w.complete = complete
}

func (w *ActionWorker) WithDeferredEffects(service *Service) {
	w.effects = service
}

func (w *ActionWorker) Start(ctx context.Context) error {
	if w == nil || w.consumer == nil {
		return nil
	}
	return w.consumer.ConsumeActionChanged(ctx, w.HandleActionChanged)
}

func (w *ActionWorker) HandleActionChanged(ctx context.Context, event *ActionChangedEvent) error {
	start := time.Now()
	var err error
	defer func() {
		inframetrics.ObserveWorkerJob("interaction_action_changed", time.Since(start), err)
	}()

	if event == nil {
		return nil
	}
	if repo, ok := w.repo.(actionEventRepository); ok {
		var delta int
		delta, err = repo.ApplyActionEvent(ctx, event.UserID, event.VideoID, event.ActionType, event.Active, event.IdempotencyKey, event.Version)
		if err == nil && event.DeferredEffects && w.effects != nil {
			w.effects.ApplyActionEffects(ctx, event.UserID, event.VideoID, event.ActionType, delta)
		}
		if event.Version > 0 && w.complete != nil && (err == nil || errors.Is(err, domaininteraction.ErrVideoNotFound)) {
			err = w.complete(ctx, event)
		}
		return err
	}
	_, _, _, err = w.repo.SetAction(ctx, event.UserID, event.VideoID, event.ActionType, event.Active, event.IdempotencyKey)
	return err
}
