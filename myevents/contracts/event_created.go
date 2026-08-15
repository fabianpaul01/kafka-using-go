package contracts

import "time"

type EventCreatedEvent struct {
	ID string `json:"id"`
	Name string `json:"name"`
	LocationID string `json:"location"`
	Message string `json:"message"`
	Start time.Time `json:"start_time"`
	End time.Time `json:"end_time"`
}

type LocationCreatedEvent struct {
	ID string
	Event EventCreatedEvent
}

func (e *EventCreatedEvent) PartitionKey() string {
	return e.ID
}

func (e *EventCreatedEvent) EventName() string {
	return e.Name
}

func (l *LocationCreatedEvent) PartitionKey() string {
	return l.ID
}
func (l *LocationCreatedEvent) EventName() string {
	return l.Event.Name
}