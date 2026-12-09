package kafka

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

func TestCompletedRecord(t *testing.T) {
	at := time.Now().Truncate(time.Microsecond)
	value := trip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 100, StartedAt: at.Add(-time.Hour), FinishedAt: &at}
	record, err := completedRecord("events", value)
	if err != nil {
		t.Fatal(err)
	}
	var event completedEvent
	if err := json.Unmarshal(record.Value, &event); err != nil {
		t.Fatal(err)
	}
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	if record.Topic != "events" || string(record.Key) != value.ID.String() || event.TripID != value.ID ||
		event.UserID != value.UserID || event.DriverID != value.DriverID || event.Price != value.Price ||
		!event.StartedAt.Equal(value.StartedAt) || !event.FinishedAt.Equal(at) || event.OccurredAt.IsZero() {
		t.Fatalf("unexpected event: %+v", event)
	}
	if event.EventID == uuid.Nil || event.EventType != completedType || headers["event_id"] != event.EventID.String() ||
		headers["event_type"] != completedType || headers["content-type"] != "application/json" {
		t.Fatalf("unexpected headers: %v", headers)
	}
}
