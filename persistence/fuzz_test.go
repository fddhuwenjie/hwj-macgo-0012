package persistence

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
)

func FuzzMemoryStoreEventDecode(f *testing.F) {
	f.Add("sensor-1", "temp", 23.5, "2025-01-01T00:00:00Z")
	f.Fuzz(func(t *testing.T, sensorID, eventType string, value float64, timestamp string) {
		if sensorID == "" || eventType == "" || timestamp == "" {
			return
		}
		ts, err := time.Parse(time.RFC3339, timestamp)
		if err != nil {
			return
		}
		ev := domain.NewEvent(sensorID, eventType, value, ts, "")
		data, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		store := NewMemoryStore()
		ctx := context.Background()
		if err := store.Put(ctx, "events", ev.ID, string(data)); err != nil {
			t.Fatalf("put: %v", err)
		}
		val, err := store.Get(ctx, "events", ev.ID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		str, ok := val.(string)
		if !ok {
			t.Fatalf("stored value is %T, want string", val)
		}
		var decoded domain.Event
		if err := json.Unmarshal([]byte(str), &decoded); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if decoded.SensorID != sensorID || decoded.Type != eventType || decoded.Value != value || !decoded.Timestamp.Equal(ts) {
			t.Fatalf("round trip mismatch: got %+v", decoded)
		}
	})
}
