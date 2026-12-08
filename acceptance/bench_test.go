package acceptance

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	subtitles "github.com/m314dev/m314ss"
	"github.com/m314dev/m314ss/fakesub"
	"github.com/m314dev/subapi"
)

// BenchmarkBatch is the budget probe: 20 candidates, concurrency cap 4,
// local fake sources and fake speech. Run with:
//
//	go test -bench BenchmarkBatch -benchmem -count=3 ./...
//
// The P95 end-to-end latency and the 64MiB resident-memory growth are
// asserted deterministically in TestBatchConcurrency; this benchmark reports
// per-run time and allocation volume for repeated observation.
func BenchmarkBatch(b *testing.B) {
	onsets, _ := fakesub.GridSpeech(80, 4, 2, 0)
	src := fakesub.New("bench-fake", perfSpecs(20, 10*time.Millisecond, 19)...)
	svc := subtitles.NewService([]subapi.Source{src}, subtitles.Config{
		Concurrency:    4,
		CoalesceWindow: -1,
	})
	req := subtitles.Request{
		Lang: "en", Onsets: onsets,
		MaxCandidates: 20, MaxPerSource: 20, Concurrency: 4,
	}
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := svc.Run(ctx, req)
		if out.Status != subtitles.StatusMatched {
			b.Fatalf("bench batch status=%s message=%s", out.Status, out.Message)
		}
	}
}

// BenchmarkBatchHTTP measures the same scenario through the real HTTP stack
// (encoding, routing, service path). It matches the BenchmarkBatch -bench
// prefix, so the probe runs both.
func BenchmarkBatchHTTP(b *testing.B) {
	onsets, _ := fakesub.GridSpeech(80, 4, 2, 0)
	src := fakesub.New("bench-http-fake", perfSpecs(20, 10*time.Millisecond, 19)...)
	svc := subtitles.NewService([]subapi.Source{src}, subtitles.Config{
		Concurrency:    4,
		CoalesceWindow: -1,
	})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	body, err := json.Marshal(subtitles.Request{
		Lang: "en", Onsets: onsets,
		MaxCandidates: 20, MaxPerSource: 20, Concurrency: 4,
	})
	if err != nil {
		b.Fatal(err)
	}
	client := &http.Client{Timeout: 15 * time.Second}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Post(srv.URL+"/subtitle", "application/json", bytes.NewReader(body))
		if err != nil {
			b.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b.Fatalf("status=%d", resp.StatusCode)
		}
	}
}
