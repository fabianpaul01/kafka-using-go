package kafka

import (
	"context"
	"errors"
	"fmt"
	"kafka-with-go/myevents/lib/msgqueue"

	"github.com/IBM/sarama"
)

// kafkaEventListener consumes as a member of a consumer group. Partitions are
// assigned by the group coordinator, so running N copies of the process under
// the same group ID splits the topic's partitions between them instead of
// giving every copy the full stream.
type kafkaEventListener struct {
	group   sarama.ConsumerGroup
	groupID string
}

// NewKafkaEventlistener joins groupID. The group ID identifies the *service*,
// not the instance: every replica of the same service must pass the same value
// to share the work, and a different value gets an independent copy of the
// stream (fan-out).
func NewKafkaEventslistener(client sarama.Client, groupID string) (msgqueue.EventConsumer, error) {
	if groupID == "" {
		return nil, fmt.Errorf("a consumer group ID is required")
	}

	group, err := sarama.NewConsumerGroupFromClient(groupID, client)
	if err != nil {
		return nil, err
	}
	
	return &kafkaEventListener{group: group, groupID: groupID}, nil
}

func (k *kafkaEventListener) Listen(ctx context.Context, handler msgqueue.EventHandler, events ...string) (<-chan error, error) {
	if len(events) == 0 {
		return nil, fmt.Errorf("no event topics given to listen on")
	}
	if handler == nil {
		return nil, fmt.Errorf("no event handler given")
	}

	errorChan := make(chan error)
	consumerGroupHandler := &groupHandler{handler: handler, errors: errorChan}

	go func() {
		defer close(errorChan)

		for {
			// Consume returns every time the group rebalances (a member joins or
			// leaves), so it has to be called in a loop to rejoin.
			if err := k.group.Consume(ctx, events, consumerGroupHandler); err != nil {
				if errors.Is(err, sarama.ErrClosedConsumerGroup) || ctx.Err() != nil {
					return
				}
				select {
				case errorChan <- fmt.Errorf("consumer group %s: %w", k.groupID, err):
				case <-ctx.Done():
					return
				}
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	return errorChan, nil
}

func (k *kafkaEventListener) Close() error {
	return k.group.Close()
}
