package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"kafka-with-go/myevents/contracts"
	"kafka-with-go/myevents/lib/msgqueue"
	"log"
	"time"

	"github.com/IBM/sarama"
	"github.com/mitchellh/mapstructure"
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

// groupHandler adapts sarama's consumer group callbacks to msgqueue.EventHandler.
// One instance is shared across every partition claimed by this member, so it
// must stay free of per-partition state.
type groupHandler struct {
	handler msgqueue.EventHandler
	errors  chan<- error
}

func (h *groupHandler) Setup(session sarama.ConsumerGroupSession) error {
	log.Printf("consumer group session %s started, claims: %v", session.MemberID(), session.Claims())
	return nil
}

func (h *groupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	log.Printf("consumer group session %s ending", session.MemberID())
	return nil
}

// ConsumeClaim runs in its own goroutine per assigned partition. Messages within
// a claim are handled sequentially, which is what preserves per-partition (and
// therefore per-key) ordering.
func (h *groupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		event, err := decodeEnvelope(msg.Value)
		if err != nil {
			// A message we can never decode would block the partition forever if
			// we kept retrying it, so report it and move the offset past it. A
			// dead-letter topic would be the production answer here.
			h.report(session, fmt.Errorf("partition %d offset %d: %w", msg.Partition, msg.Offset, err))
			session.MarkMessage(msg, "")
			continue
		}

		if err := h.handler(event); err != nil {
			// The offset is deliberately left unmarked: the event will be
			// redelivered on the next session.
			h.report(session, fmt.Errorf("handling %s at partition %d offset %d: %w", event.EventName(), msg.Partition, msg.Offset, err))
			continue
		}

		session.MarkMessage(msg, "")
	}
	return nil
}

// report delivers a non-fatal error without deadlocking if nobody is draining
// the channel while the session is being torn down.
func (h *groupHandler) report(session sarama.ConsumerGroupSession, err error) {
	select {
	case h.errors <- err:
	case <-session.Context().Done():
	}
}

// decodeEnvelope turns a raw message body into the concrete contract type named
// by the envelope.
func decodeEnvelope(value []byte) (msgqueue.Event, error) {
	body := messageEnvelope{}
	if err := json.Unmarshal(value, &body); err != nil {
		return nil, fmt.Errorf("could not JSON decode-message: %w", err)
	}

	var event msgqueue.Event
	switch body.EventName {
	case "event.created":
		event = &contracts.EventCreatedEvent{}
	case "location.created":
		event = &contracts.LocationCreatedEvent{}
	default:
		return nil, fmt.Errorf("unknown event type %q", body.EventName)
	}

	cfg := mapstructure.DecoderConfig{
		Result:  event,
		TagName: "json",
		// The payload was decoded into interface{}, so timestamps arrive
		// as RFC 3339 strings and time.Time.UnmarshalJSON never runs.
		DecodeHook: mapstructure.StringToTimeHookFunc(time.RFC3339),
	}

	decoder, err := mapstructure.NewDecoder(&cfg)
	if err != nil {
		return nil, fmt.Errorf("could not map event %s: %w", body.EventName, err)
	}

	if err := decoder.Decode(body.Payload); err != nil {
		return nil, fmt.Errorf("could not map event %s: %w", body.EventName, err)
	}

	return event, nil
}
