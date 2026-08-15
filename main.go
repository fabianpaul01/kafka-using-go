package main

import (
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"kafka-with-go/myevents/contracts"
	"kafka-with-go/myevents/lib/msgqueue/kafka"

	"github.com/IBM/sarama"
	"github.com/joho/godotenv"
)

// envOrDefault keeps the program runnable without a .env file.
func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// splitBrokers turns "host1:9092, host2:9092" into a bootstrap list, tolerating
// stray whitespace and trailing commas.
func splitBrokers(value string) []string {
	brokers := []string{}
	for _, broker := range strings.Split(value, ",") {
		if broker = strings.TrimSpace(broker); broker != "" {
			brokers = append(brokers, broker)
		}
	}
	return brokers
}

func main() {
	// A missing .env is not fatal: real deployments set the variables directly.
	if err := godotenv.Load(); err != nil {
		log.Printf("no .env file loaded (%s), falling back to the environment", err)
	}

	brokers := splitBrokers(envOrDefault("KAFKA_BROKERS", "localhost:9092"))
	topic := envOrDefault("KAFKA_TOPIC", "event.created")

	config := sarama.NewConfig()
	// The broker advertises localhost:9092, so no dialer override is needed.
	config.Version = sarama.V3_6_0_0
	// SyncProducer blocks on the success channel, so it has to be drained.
	config.Producer.Return.Successes = true
	config.Consumer.Return.Errors = true

	client, err := sarama.NewClient(brokers, config)
	if err != nil {
		panic(err)
	}
	defer client.Close()

	emitter, err := kafka.NewKafkaEventEmitter(client)
	if err != nil {
		panic(err)
	}

	listener, err := kafka.NewKafkaEventlistener(client, nil)
	if err != nil {
		panic(err)
	}

	events, errors, err := listener.Listen(topic)
	if err != nil {
		panic(err)
	}
	log.Printf("listening on %s via brokers %v", topic, brokers)

	go func() {
		for {
			select {
			case event := <-events:
				log.Printf("received event %s: %#v", event.EventName(), event)
			case err := <-errors:
				log.Printf("listener error: %s", err)
			}
		}
	}()

	event := &contracts.EventCreatedEvent{
		ID:         "b3a3f1c0-1f2e-4a5b-9c8d-000000000001",
		Name:       "event.created",
		LocationID: "loc-1",
		Message:    "Hi Fabian How are you!!!???",
		Start:      time.Now(),
		End:        time.Now().Add(2 * time.Hour),
	}

	if err := emitter.Emit(event); err != nil {
		panic(err)
	}
	log.Printf("emitted event %s", event.EventName())

	// messagesss, _, _ := listener.Listen(event.Name)
	// for v := range messagesss {
	// 	log.Println(v.EventName())
	// }
	// Block until Ctrl-C so the listener goroutine keeps consuming.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	<-sigs
	log.Println("shutting down")
}
