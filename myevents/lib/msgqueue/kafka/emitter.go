package kafka

import (
	"encoding/json"
	"kafka-with-go/myevents/lib/msgqueue"
	"log"

	"github.com/IBM/sarama"
)

type kafkaEventEmitter struct {
	producer sarama.SyncProducer
}

func NewKafkaEventEmitter(client sarama.Client) (msgqueue.EventEmitter, error) {
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		return nil, err
	}

	emitter := &kafkaEventEmitter{
		producer : producer,
	}

	return emitter, nil
}

func (e *kafkaEventEmitter) Emit(event msgqueue.Event) error {
	envelope := messageEnvelope{
		event.EventName(),
		event,
	}

	jsonBody, err := json.Marshal(&envelope)
	if err != nil {
		return err
	}

	// The key decides the partition: equal keys always land on the same
	// partition, and a partition is consumed by exactly one member of a group.
	// Without it records are spread round-robin and two events for the same
	// entity can be processed concurrently, out of order, by different consumers.
	message := &sarama.ProducerMessage{
		Topic : event.EventName(),
		Key : sarama.StringEncoder(event.PartitionKey()),
		Value : sarama.ByteEncoder(jsonBody),
	}

	partition, offset, err := e.producer.SendMessage(message)
	if err != nil {
		log.Printf("could not send message %s: %s", event.EventName(), err)
		return err
	}

	log.Printf("emitted %s key=%s to partition %d at offset %d", event.EventName(), event.PartitionKey(), partition, offset)
	return nil
}