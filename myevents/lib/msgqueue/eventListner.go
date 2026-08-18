package msgqueue

import "context"

// EventStreamer hold a single consumer
// This proceess the messages using only
// single consumer only
type EventStreamer interface {
	Listen (eventName ...string) (<-chan Event, <-chan error, error)
}

// EventHandler processes a single event. Returning nil means the event is done
// and its offset may be committed; returning an error leaves the offset alone so
// the event is redelivered after a restart or rebalance (at-least-once).
//
// Handlers must therefore be idempotent: at-least-once means "possibly twice".
type EventHandler func(event Event) error

type EventConsumer interface {
	// Listen subscribes to the given event topics and invokes handler for every
	// message until ctx is cancelled. It returns a channel carrying non-fatal
	// errors (undecodable messages, transient broker errors, failed handlers)
	// which the caller should drain to avoid blocking the consumer.
	Listen(ctx context.Context, handler EventHandler, eventNames ...string) (<-chan error, error)

	// Close leaves the consumer group and releases the underlying resources.
	Close() error
}


