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

	message := &sarama.ProducerMessage{
		Topic : event.EventName(),
		Value : sarama.ByteEncoder(jsonBody),
	}

	_, _, err = e.producer.SendMessage(message)
	if err != nil {
		log.Printf("Some error occured while sending the message", err)
	}
	return err
}