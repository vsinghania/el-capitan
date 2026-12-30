package elcapitan

import (
	"sync"

	"github.com/vsinghania/el-capitan/sdk/go/internal/protocol"
)

// executionPools gives each subscription its own fixed slots. The slots last for
// the worker's lifetime, so a new broker session cannot raise the limit while
// assignments from an earlier session are still running.
type executionPools struct {
	pending map[string]chan workerDelivery
	slots   sync.WaitGroup
}

func startExecutionPools(subscriptions []protocol.Subscription, slotsPerSubscription int, process func(workerDelivery)) *executionPools {
	pools := &executionPools{pending: make(map[string]chan workerDelivery, len(subscriptions))}
	for _, subscription := range subscriptions {
		pending := make(chan workerDelivery)
		pools.pending[subscription.DefinitionVersionID] = pending
		for range slotsPerSubscription {
			pools.slots.Go(func() {
				for delivery := range pending {
					process(delivery)
					delivery.session.inFlight.Done()
				}
			})
		}
	}
	return pools
}

func (pools *executionPools) pendingFor(subscription protocol.Subscription) chan<- workerDelivery {
	return pools.pending[subscription.DefinitionVersionID]
}

// stop waits for every slot. No broker session may be forwarding deliveries.
func (pools *executionPools) stop() {
	for _, pending := range pools.pending {
		close(pending)
	}
	pools.slots.Wait()
}
