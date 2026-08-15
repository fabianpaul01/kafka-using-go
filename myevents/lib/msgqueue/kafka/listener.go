package kafka

import (
	"encoding/json"
	"fmt"
	"kafka-with-go/myevents/contracts"
	"kafka-with-go/myevents/lib/msgqueue"
	"log"
	"time"

	"github.com/IBM/sarama"
	"github.com/mitchellh/mapstructure"
)

type kafkaEventListener struct {
	consumer sarama.Consumer
	partitions []int32
}

func (k *kafkaEventListener) Listen(events ...string) (<-chan msgqueue.Event, <-chan error, error) {
	if len(events) == 0 {
		return nil, nil, fmt.Errorf("no event topics given to listen on")
	}

	results := make(chan msgqueue.Event)
	errors := make(chan error)

	// One topic per event name, matching the topic the emitter publishes to.
	for _, topic := range events {
		partitions := k.partitions
		if len(partitions) == 0 {
			topicPartitions, err := k.consumer.Partitions(topic)
			if err != nil {
				return nil, nil, err
			}
			partitions = topicPartitions
		}

		log.Printf("topic %s has partitions: %v", topic, partitions)

		for _, partition := range partitions {
			
			con, err := k.consumer.ConsumePartition(topic, partition, sarama.OffsetNewest)
			if err != nil {
				return nil, nil, err
			}

			go func() {
				for msg := range con.Messages() {
					body := messageEnvelope{}
					err := json.Unmarshal(msg.Value, &body)
					if err != nil {
						errors <- fmt.Errorf("could not JSON decode-message: %s", err)
						continue
					}
					
					var event msgqueue.Event
					switch body.EventName {
						case "event.created":
							event = &contracts.EventCreatedEvent{}
						case "location.created":
							event = &contracts.LocationCreatedEvent{}
						default :
							errors <- fmt.Errorf("could not map event %s : %s", body.EventName, err)
					}

					cfg := mapstructure.DecoderConfig{
						Result : event,
						TagName : "json",
						// The payload was decoded into interface{}, so timestamps arrive
						// as RFC 3339 strings and time.Time.UnmarshalJSON never runs.
						DecodeHook : mapstructure.StringToTimeHookFunc(time.RFC3339),
					}

					decoder, err := mapstructure.NewDecoder(&cfg)
					if err != nil {
						errors <- fmt.Errorf("could not map event %s: %s", body.EventName, err)
						continue
					}

					err = decoder.Decode(body.Payload)
					if err != nil {
						errors <- fmt.Errorf("could not map event %s: %s", body.EventName, err)
	    				continue
					}

					results <-event
				}
			}()
		}
	}

	return results, errors, nil
}

func NewKafkaEventlistener(client sarama.Client, partitions []int32) (msgqueue.EventListener, error) {
	consumer, err := sarama.NewConsumerFromClient(client)
	if err != nil {
		return nil, err
	}

	listener := &kafkaEventListener{
		consumer : consumer,
		partitions : partitions,
	}

	return listener, nil
}