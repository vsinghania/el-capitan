package dispatch

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

const (
	publicationPollInterval = 100 * time.Millisecond
	publishingRetryDelay    = time.Second
	outboxOperationTimeout  = 5 * time.Second
	transportOpenTimeout    = 10 * time.Second
	deliveryConfirmTimeout  = 5 * time.Second
)

// Publisher delivers committed outbox records through the configured transport.
type Publisher struct {
	dispatchService IService
	transport       IPublishingTransport

	sessionMu     sync.RWMutex
	activeSession IPublishingSession
}

func NewPublisher(dispatchService IService, transport IPublishingTransport) (*Publisher, error) {
	if dispatchService == nil || transport == nil {
		return nil, errors.New("publisher requires a dispatch service and publishing transport")
	}
	return &Publisher{dispatchService: dispatchService, transport: transport}, nil
}

// Ready reports whether the active transport session can accept publications.
func (publisher *Publisher) Ready() bool {
	publisher.sessionMu.RLock()
	defer publisher.sessionMu.RUnlock()
	return publisher.activeSession != nil && publisher.activeSession.Ready()
}

// Run owns publication and reconnect until ctx is cancelled. The caller starts
// one Run per Publisher and joins it before closing the dispatch store.
func (publisher *Publisher) Run(ctx context.Context) {
	outageLogged := false
	for ctx.Err() == nil {
		session, err := publisher.openSession(ctx)
		if err == nil {
			publisher.setActiveSession(session)
			slog.InfoContext(ctx, "dispatch publisher ready")
			err = publisher.publishSession(ctx, session)
			publisher.setActiveSession(nil)
			session.Close()
			outageLogged = false
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil && !outageLogged {
			slog.WarnContext(ctx, "dispatch publisher interrupted", "error", "dispatch publication unavailable")
			outageLogged = true
		}
		waitForPublication(ctx, nil, publishingRetryDelay)
	}
}

func (publisher *Publisher) setActiveSession(session IPublishingSession) {
	publisher.sessionMu.Lock()
	defer publisher.sessionMu.Unlock()
	publisher.activeSession = session
}

func (publisher *Publisher) openSession(ctx context.Context) (IPublishingSession, error) {
	catalogCtx, cancelCatalog := context.WithTimeout(ctx, outboxOperationTimeout)
	taskTypes, err := publisher.dispatchService.ListRegisteredTaskTypes(catalogCtx)
	cancelCatalog()
	if err != nil {
		return nil, err
	}
	openCtx, cancelOpen := context.WithTimeout(ctx, transportOpenTimeout)
	defer cancelOpen()
	return publisher.transport.OpenPublisher(openCtx, taskTypes)
}

func (publisher *Publisher) publishSession(ctx context.Context, session IPublishingSession) error {
	sessionDone := session.Done()
	for ctx.Err() == nil {
		select {
		case <-sessionDone:
			return errors.New("publishing transport session closed")
		default:
		}
		if session.Ready() {
			published, err := publisher.publishNext(ctx, session)
			if err != nil {
				return err
			}
			if published {
				continue
			}
		}
		waitForPublication(ctx, sessionDone, publicationPollInterval)
	}
	return ctx.Err()
}

func (publisher *Publisher) publishNext(ctx context.Context, session IPublishingSession) (bool, error) {
	reserveCtx, cancelReserve := context.WithTimeout(ctx, outboxOperationTimeout)
	reservedPublication, err := publisher.dispatchService.ReserveNextPublication(reserveCtx)
	cancelReserve()
	if err != nil || reservedPublication == nil {
		return false, err
	}

	confirmCtx, cancelConfirm := context.WithTimeout(ctx, deliveryConfirmTimeout)
	err = session.Publish(confirmCtx, TaskReadyNotification{
		DispatchID: reservedPublication.DispatchID,
		TaskID:     reservedPublication.TaskID,
		TaskType:   reservedPublication.TaskType,
	})
	cancelConfirm()
	if err != nil {
		slog.WarnContext(ctx, "dispatch publication deferred", "dispatch_id", reservedPublication.DispatchID,
			"task_id", reservedPublication.TaskID, "error", "delivery not confirmed")
		return false, err
	}

	markCtx, cancelMark := context.WithTimeout(ctx, outboxOperationTimeout)
	defer cancelMark()
	if err := publisher.dispatchService.MarkPublished(markCtx, *reservedPublication); err != nil {
		return false, err
	}
	return true, nil
}

func waitForPublication(ctx context.Context, sessionDone <-chan struct{}, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-sessionDone:
	case <-timer.C:
	}
}
