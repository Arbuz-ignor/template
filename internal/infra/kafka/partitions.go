package kafka

import (
	"context"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type activePartition struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type partitionWorkers struct {
	consumer *Consumer
	read     context.Context
	work     context.Context
	mu       sync.Mutex
	active   map[int32]activePartition
	changed  chan struct{}
	group    sync.WaitGroup
}

func newPartitionWorkers(c *Consumer, read, work context.Context) *partitionWorkers {
	return &partitionWorkers{
		consumer: c, read: read, work: work, active: make(map[int32]activePartition),
		changed: make(chan struct{}, 1),
	}
}

func (w *partitionWorkers) available() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return pollBatch - len(w.active)
}

func (w *partitionWorkers) start(client *kgo.Client, part kgo.FetchTopicPartition) {
	partition := map[string][]int32{part.Topic: {part.Partition}}
	ctx, cancel := context.WithCancel(w.work)
	item := activePartition{cancel: cancel, done: make(chan struct{})}
	w.mu.Lock()
	client.PauseFetchPartitions(partition)
	w.active[part.Partition] = item
	w.mu.Unlock()
	w.group.Go(func() {
		defer cancel()
		defer close(item.done)
		defer func() {
			w.mu.Lock()
			client.ResumeFetchPartitions(partition)
			delete(w.active, part.Partition)
			w.mu.Unlock()
			select {
			case w.changed <- struct{}{}:
			default:
			}
		}()
		w.consume(ctx, part.Records, client.CommitRecords)
	})
}

func (w *partitionWorkers) revoke(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	w.mu.Lock()
	var pending []chan struct{}
	for _, partition := range revoked[w.consumer.cfg.CommandsTopic] {
		if worker, ok := w.active[partition]; ok {
			worker.cancel()
			pending = append(pending, worker.done)
		}
	}
	w.mu.Unlock()
	for _, done := range pending {
		<-done
	}
}

func (w *partitionWorkers) consume(ctx context.Context, records []*kgo.Record, commit func(context.Context, ...*kgo.Record) error) {
	for _, record := range records {
		if w.read.Err() != nil || ctx.Err() != nil {
			return
		}
		if err := w.consumer.process(w.read, ctx, record); err != nil {
			if w.read.Err() == nil && ctx.Err() == nil {
				w.consumer.logger.ErrorContext(ctx, "cannot finish Kafka command", "partition", record.Partition, "offset", record.Offset, "error", err)
				select {
				case <-w.read.Done():
				case <-ctx.Done():
				}
			}
			return
		}
		for ctx.Err() == nil {
			ack, cancel := context.WithTimeout(ctx, w.consumer.cfg.Timeout)
			err := commit(ack, record)
			cancel()
			if err == nil {
				break
			}
			w.consumer.logger.WarnContext(ctx, "cannot commit Kafka command", "partition", record.Partition, "offset", record.Offset, "error", err)
			if !waitForRetry(w.read, ctx) {
				return
			}
		}
	}
}

func waitForRetry(read, work context.Context) bool {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-read.Done():
		return false
	case <-work.Done():
		return false
	case <-timer.C:
		return read.Err() == nil && work.Err() == nil
	}
}
