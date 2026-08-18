package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"kafka-with-go/myevents/lib/msgqueue"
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
	// The group ID names the service, not the instance. Start several copies of
	// this binary with the same value and Kafka splits the topic's partitions
	// between them; change the value and you get an independent full copy.
	groupID := envOrDefault("KAFKA_GROUP_ID", "event-processor")

	config := sarama.NewConfig()
	// The broker advertises localhost:9092, so no dialer override is needed.
	config.Version = sarama.V3_6_0_0

	config.Producer.Return.Successes = true
	config.Consumer.Return.Errors = true

	// A new group starts from the beginning of the log rather than
	// silently skipping everything published before it first connected.
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	// Sticky rebalancing keeps existing partition assignments where it can, so a
	// member joining or leaving disturbs the others as little as possible.
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategySticky()}

	client, err := sarama.NewClient(brokers, config)
	if err != nil {
		panic(err)
	}
	defer client.Close()

	// emitter, err := kafka.NewKafkaEventEmitter(client)
	// if err != nil {
	// 	panic(err)
	// }

	listener, err := kafka.NewKafkaEventslistener(client, groupID)
	if err != nil {
		panic(err)
	}

	// Cancelling ctx stops the consume loop; Close then leaves the group so the
	// remaining members rebalance immediately instead of waiting out the
	// session timeout.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handler := func(event msgqueue.Event) error {
		log.Printf("received event %s: %#v", event.EventName(), event)
		return nil
	}

	errors, err := listener.Listen(ctx, handler, topic)
	if err != nil {
		panic(err)
	}
	log.Printf("listening on %s as group %s via brokers %v", topic, groupID, brokers)

	go func() {
		for err := range errors {
			log.Printf("listener error: %s", err)
		}
	}()

	// event := &contracts.EventCreatedEvent{
	// 	ID:         "b3a3f1c0-1f2e-4a5b-9c8d-000000000001",
	// 	Name:       "event.created",
	// 	LocationID: "loc-1",
	// 	Message:    "Hi Fabian How are you!!!???",
	// 	Start:      time.Now(),
	// 	End:        time.Now().Add(2 * time.Hour),
	// }
	//
	// if err := emitter.Emit(event); err != nil {
	// 	panic(err)
	// }

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	<-sigs

	log.Println("shutting down")
	cancel()
	if err := listener.Close(); err != nil {
		log.Printf("error closing listener: %s", err)
	}
}
