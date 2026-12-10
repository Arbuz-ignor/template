package watchpositions

import (
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

func TestSlowSubscriberDoesNotBlockOthers(t *testing.T) {
	w := NewWatchers()
	id := uuid.New()
	slow, err := w.subscribe(id)
	if err != nil {
		t.Fatal(err)
	}
	fast, err := w.subscribe(id)
	if err != nil {
		t.Fatal(err)
	}
	for i := range subscriberBuffer + 2 {
		w.Publish(trip.Position{TripID: id, ID: int64(i)})
		select {
		case got := <-fast.points:
			if got.ID != int64(i) {
				t.Fatalf("unexpected point %v", got)
			}
		default:
			t.Fatal("fast watcher did not receive a point")
		}
	}
	select {
	case <-slow.done:
		if status.Code(slow.err) != codes.ResourceExhausted {
			t.Fatal(slow.err)
		}
	default:
		t.Fatal("slow watcher still subscribed")
	}
	w.Close()
	select {
	case <-fast.done:
	default:
		t.Fatal("watcher survived shutdown")
	}
}
