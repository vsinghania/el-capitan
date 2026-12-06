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
			returns := make(chan amqp.Return, 1)
			if test.returned {
				returns <- amqp.Return{}
			}
			confirmations := make(chan amqp.Confirmation, 1)
			confirmations <- amqp.Confirmation{Ack: test.ack}
			publisher := publisher{returns: returns, confirmed: confirmations}
			for range 10 {
				err := publisher.awaitConfirmation(t.Context())
				if (err == nil) != test.wantOK {
					t.Fatalf("publication confirmation returned %v, want success %t", err, test.wantOK)
				}
				// Refill both buffers to cover select's ordering when either
				// notification is ready to be consumed.
				select {
				case <-returns:
				default:
				}
				select {
				case <-confirmations:
				default:
				}
				if test.returned {
					returns <- amqp.Return{}
				}
				confirmations <- amqp.Confirmation{Ack: test.ack}
			}
		})
	}
}
