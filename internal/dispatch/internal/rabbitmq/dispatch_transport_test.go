package rabbitmq

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestPublisherConfirmsOnlyRoutedDelivery(t *testing.T) {
	for _, test := range []struct {
		name     string
		returned bool
		ack      bool
		wantOK   bool
	}{
		{"routed", false, true, true},
		{"returned with positive confirm", true, true, false},
		{"negative confirm", false, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			returnedMessages := make(chan amqp.Return, 1)
			if test.returned {
				returnedMessages <- amqp.Return{}
			}
			publishConfirmations := make(chan amqp.Confirmation, 1)
			publishConfirmations <- amqp.Confirmation{Ack: test.ack}
			session := publishingSession{returnedMessages: returnedMessages, publishConfirmations: publishConfirmations}
			for range 10 {
				err := session.awaitConfirmation(t.Context())
				if (err == nil) != test.wantOK {
					t.Fatalf("publication confirmation returned %v, want success %t", err, test.wantOK)
				}
				// Refill both buffers to cover select's ordering when either
				// notification is ready to be consumed.
				select {
				case <-returnedMessages:
				default:
				}
				select {
				case <-publishConfirmations:
				default:
				}
				if test.returned {
					returnedMessages <- amqp.Return{}
				}
				publishConfirmations <- amqp.Confirmation{Ack: test.ack}
			}
		})
	}
}
