package msgqueue

type Event interface {
	PartitionKey() string 
	EventName() string
}

type EventEmitter interface {
	Emit(event Event) error
}