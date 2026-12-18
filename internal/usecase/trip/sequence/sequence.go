package sequence

import (
	"context"
	"sync"

	"github.com/google/uuid"
)

type tripGate struct {
	busy chan struct{}
	refs int
}

type Sequence struct {
	mu    sync.Mutex
	gates map[uuid.UUID]*tripGate
}

func (s *Sequence) Acquire(ctx context.Context, id uuid.UUID) (func(), error) {
	if s == nil {
		return func() {}, nil
	}
	s.mu.Lock()
	if s.gates == nil {
		s.gates = make(map[uuid.UUID]*tripGate)
	}
	gate := s.gates[id]
	if gate == nil {
		gate = &tripGate{busy: make(chan struct{}, 1)}
		s.gates[id] = gate
	}
	gate.refs++
	s.mu.Unlock()

	select {
	case gate.busy <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-gate.busy
			s.release(id, gate)
			return nil, err
		}
		return func() {
			<-gate.busy
			s.release(id, gate)
		}, nil
	case <-ctx.Done():
		s.release(id, gate)
		return nil, ctx.Err()
	}
}

func (s *Sequence) release(id uuid.UUID, gate *tripGate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	gate.refs--
	if gate.refs == 0 {
		delete(s.gates, id)
	}
}
