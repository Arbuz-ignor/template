package sequence

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
)

func TestSerializesOnlyMutationsForTheSameTrip(t *testing.T) {
	s := &Sequence{}
	id := uuid.New()
	unlock, err := s.Acquire(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.Acquire(t.Context(), uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	other()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Acquire(ctx, id); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled wait, got %v", err)
	}
	unlock()
	reacquired, err := s.Acquire(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	reacquired()
	if len(s.gates) != 0 {
		t.Fatal("finished trips left entries in the sequence")
	}
}
