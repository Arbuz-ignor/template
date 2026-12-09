//go:build integration

package triprepo_test

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/usecase/trip/create"
)

func TestConcurrentDuplicateCommand(t *testing.T) {
	s := newStore(t)
	input, commandID := s.input(t), uuid.New()
	cmd := create.NewCommand(s.create, s.repo)
	start := make(chan struct{})
	var group sync.WaitGroup
	var duplicates atomic.Int32
	for range 2 {
		group.Go(func() {
			<-start
			duplicate, err := cmd.Execute(t.Context(), commandID, input)
			if err != nil {
				t.Error(err)
			}
			if duplicate {
				duplicates.Add(1)
			}
		})
	}
	close(start)
	group.Wait()
	var count int
	err := s.pool.QueryRow(t.Context(), "SELECT count(*) FROM trips WHERE driver_id = $1", input.DriverID).Scan(&count)
	if err != nil || count != 1 || duplicates.Load() != 1 {
		t.Fatalf("trip count=%d, duplicates=%d, err=%v", count, duplicates.Load(), err)
	}
}
