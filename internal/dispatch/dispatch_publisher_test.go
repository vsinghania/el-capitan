package dispatch

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestPublisherMarksOutboxOnlyAfterConfirmedDelivery(t *testing.T) {
	for _, test := range []struct {
		name        string
		deliveryErr error
	}{
		{name: "confirmed"},
		{name: "unconfirmed", deliveryErr: errors.New("confirmation lost")},
	} {
		t.Run(test.name, func(t *testing.T) {
			publication := Publication{
				DispatchID:    "dispatch-1",
				TaskID:        "task-1",
				TaskType:      "test.task.v1",
				ReservationID: "reservation-1",
			}
			outbox := &publisherTestOutbox{
				publication: &publication,
				marked:      make(chan Publication, 1),
			}
			session := &publisherTestSession{
				started:        make(chan TaskReadyNotification, 1),
				deliveryResult: make(chan error, 1),
				done:           make(chan struct{}),
			}
			transport := &publisherTestTransport{
				session:        session,
				setupTaskTypes: make(chan []string, 1),
			}
			publisher, err := NewPublisher(outbox, transport)
			if err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			publisherDone := make(chan struct{})
			go func() {
				defer close(publisherDone)
				publisher.Run(ctx)
			}()
			defer func() {
				cancel()
				<-publisherDone
			}()

			select {
			case registeredTypes := <-transport.setupTaskTypes:
				if !slices.Equal(registeredTypes, []string{publication.TaskType}) {
					t.Fatalf("transport opened for %v, want %s", registeredTypes, publication.TaskType)
				}
			case <-ctx.Done():
				t.Fatal("publisher did not open the transport")
			}
			select {
			case notification := <-session.started:
				want := TaskReadyNotification{
					DispatchID: publication.DispatchID,
					TaskID:     publication.TaskID,
					TaskType:   publication.TaskType,
				}
				if notification != want {
					t.Fatalf("notification = %+v, want %+v", notification, want)
				}
			case <-ctx.Done():
				t.Fatal("publisher did not send the notification")
			}
			if !publisher.Ready() {
				t.Fatal("publisher did not reflect the ready transport")
			}
			select {
			case <-outbox.marked:
				t.Fatal("publication was marked before delivery returned")
			default:
			}

			session.deliveryResult <- test.deliveryErr
			if test.deliveryErr != nil {
				select {
				case <-session.done:
				case <-ctx.Done():
					t.Fatal("unconfirmed delivery did not close the session")
				}
				if publisher.Ready() {
					t.Fatal("publisher remained ready after the transport failed")
				}
				select {
				case <-outbox.marked:
					t.Fatal("unconfirmed delivery marked the outbox")
				default:
				}
				return
			}

			select {
			case markedPublication := <-outbox.marked:
				if markedPublication != publication {
					t.Fatalf("marked reservation = %+v, want %+v", markedPublication, publication)
				}
			case <-ctx.Done():
				t.Fatal("confirmed delivery was not marked")
			}
		})
	}
}

type publisherTestOutbox struct {
	publication *Publication
	marked      chan Publication
}

func (outbox *publisherTestOutbox) ListRegisteredTaskTypes(context.Context) ([]string, error) {
	return []string{"test.task.v1"}, nil
}

func (outbox *publisherTestOutbox) ReserveNextPublication(context.Context) (*Publication, error) {
	reservedPublication := outbox.publication
	outbox.publication = nil
	return reservedPublication, nil
}

func (outbox *publisherTestOutbox) MarkPublished(ctx context.Context, publication Publication) error {
	select {
	case outbox.marked <- publication:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type publisherTestTransport struct {
	session        *publisherTestSession
	setupTaskTypes chan []string
}

func (transport *publisherTestTransport) OpenPublisher(ctx context.Context, taskTypes []string) (IPublishingSession, error) {
	select {
	case transport.setupTaskTypes <- taskTypes:
		return transport.session, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type publisherTestSession struct {
	started        chan TaskReadyNotification
	deliveryResult chan error
	done           chan struct{}
	closeSession   sync.Once
}

func (session *publisherTestSession) Ready() bool {
	select {
	case <-session.done:
		return false
	default:
		return true
	}
}

func (session *publisherTestSession) Done() <-chan struct{} {
	return session.done
}

func (session *publisherTestSession) Close() {
	session.closeSession.Do(func() { close(session.done) })
}

func (session *publisherTestSession) Publish(ctx context.Context, notification TaskReadyNotification) error {
	select {
	case session.started <- notification:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-session.deliveryResult:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
