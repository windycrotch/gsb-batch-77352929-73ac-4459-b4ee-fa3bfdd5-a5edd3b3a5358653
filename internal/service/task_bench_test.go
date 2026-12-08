package service

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/arixbit/ginblade/internal/lifecycle"
)

// BenchmarkIdempotentReplay measures the hot retry path: a record already
// exists, so each submission is served by the indexed read fast path with no
// writes. This is the path hit by 199 of 200 concurrent duplicate submissions.
func BenchmarkIdempotentReplay(b *testing.B) {
	store := newFakeTaskStore()
	q := &fakeQueue{available: true}
	svc := newTaskService(store, q, lifecycle.NewGate())
	ctx := context.Background()
	if _, err := svc.SubmitTask(ctx, &SubmitTaskReq{Name: "n", RequestID: "bench-key"}); err != nil {
		b.Fatalf("seed submit: %v", err)
	}

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := svc.SubmitTask(ctx, &SubmitTaskReq{Name: "n", RequestID: "bench-key"}); err != nil {
				b.Fatalf("replay: %v", err)
			}
		}
	})
}

// BenchmarkIdempotentDistinctKeys measures first-submission throughput across
// distinct keys to bound the memory/latency cost of record creation.
func BenchmarkIdempotentDistinctKeys(b *testing.B) {
	store := newFakeTaskStore()
	q := &fakeQueue{available: true}
	svc := newTaskService(store, q, lifecycle.NewGate())
	ctx := context.Background()

	var counter int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := atomic.AddInt64(&counter, 1)
			key := "key-" + strconv.FormatInt(n, 10)
			if _, err := svc.SubmitTask(ctx, &SubmitTaskReq{Name: "n", RequestID: key}); err != nil {
				b.Fatalf("submit: %v", err)
			}
		}
	})
}
