package msgqueue

type EventListener interface {
	Listen (eventName ...string) (<-chan Event, <-chan error, error)
}