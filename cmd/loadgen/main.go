// Command loadgen drives the broadcast budget scenario against a running
// verifyserver (or any server speaking the same Socket.IO protocol with the
// query-identity auth hook). It opens N concurrent Socket.IO connections,
// joins them all to one room, submits R messages/second/connection for D
// seconds, and measures per-message submit-to-last-recipient fan-out latency.
//
// It also samples the SERVER process RSS via /debug/runtime so the 60s memory
// growth budget (<= 64MB) is measured for the server process, not the
// generator.
//
// Typical full verification:
//
//	go run ./cmd/verifyserver -addr 127.0.0.1:19090 &
//	go run ./cmd/loadgen -url http://127.0.0.1:19090 -conns 200 -rate 5 \
//	    -duration 60s -report test-results/soak-60s.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/kwa0x2/swiftchat-backend/socket/verify"
)

type runtimeStats struct {
	HeapAlloc  uint64 `json:"heap_alloc_bytes"`
	HeapSys    uint64 `json:"heap_sys_bytes"`
	Sys        uint64 `json:"sys_bytes"`
	Goroutines int    `json:"goroutines"`
	RSSBytes   uint64 `json:"rss_bytes"`
}

type memorySample struct {
	At       time.Time     `json:"at"`
	RSSBytes uint64        `json:"rss_bytes"`
	HeapAlloc uint64       `json:"heap_alloc_bytes"`
	Goroutines int         `json:"goroutines"`
}

type reportFile struct {
	GeneratedAt       time.Time               `json:"generated_at"`
	TargetURL         string                  `json:"target_url"`
	Conns             int                     `json:"conns"`
	RatePerConn       float64                 `json:"rate_per_conn"`
	DurationSeconds   float64                 `json:"duration_seconds"`
	RoomID            string                  `json:"room_id"`
	MessagesSent      int64                   `json:"messages_sent"`
	FullFanoutMsgs    int64                   `json:"full_fanout_messages"`
	MissingDeliv      int64                   `json:"missing_deliveries"`
	DuplicateDeliv    int64                   `json:"duplicate_deliveries"`
	RosterViolations  int64                   `json:"roster_violations"`
	P50MS             float64                 `json:"p50_ms"`
	P95MS             float64                 `json:"p95_ms"`
	P99MS             float64                 `json:"p99_ms"`
	MaxMS             float64                 `json:"max_ms"`
	ThresholdP95MS    float64                 `json:"threshold_p95_ms"`
	ThresholdP99MS    float64                 `json:"threshold_p99_ms"`
	LatencySamples    int                     `json:"latency_samples"`
	ServerRSSStartMB  float64                 `json:"server_rss_start_mb"`
	ServerRSSEndMB    float64                 `json:"server_rss_end_mb"`
	ServerRSSMaxMB    float64                 `json:"server_rss_max_mb"`
	ServerRSSDeltaMB  float64                 `json:"server_rss_delta_mb"`
	ServerHeapStartMB float64                 `json:"server_heap_start_mb"`
	ServerHeapEndMB   float64                 `json:"server_heap_end_mb"`
	MemorySamples     []memorySample          `json:"memory_samples"`
	P95Pass           bool                    `json:"p95_pass"`
	P99Pass           bool                    `json:"p99_pass"`
	DeliveryPass      bool                    `json:"delivery_pass"`
	MemoryPass        bool                    `json:"memory_pass"`
	Passed            bool                    `json:"passed"`
	Line              string                  `json:"line"`
}

func fetchRuntime(baseURL string) (runtimeStats, error) {
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(baseURL + "/debug/runtime")
	if err != nil {
		return runtimeStats{}, err
	}
	defer resp.Body.Close()
	var st runtimeStats
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return runtimeStats{}, err
	}
	return st, nil
}

func main() {
	url := flag.String("url", "http://127.0.0.1:19090", "verifyserver base URL")
	conns := flag.Int("conns", 200, "concurrent Socket.IO connections")
	rate := flag.Float64("rate", 5, "messages per connection per second")
	duration := flag.Duration("duration", 60*time.Second, "send phase duration")
	drain := flag.Duration("drain", 15*time.Second, "post-send drain wait")
	room := flag.String("room", "s0000000-0000-4000-8000-000000000002", "room id")
	prefix := flag.String("prefix", "soak", "email/uid prefix")
	reportPath := flag.String("report", "test-results/loadgen-report.json", "JSON report output path")
	memBudgetMB := flag.Int64("mem-budget-mb", 64, "allowed server RSS growth in MB")
	flag.Parse()

	// Sample server memory every 2s for the whole run.
	var (
		sampleMu sync.Mutex
		samples  []memorySample
		maxRSS   uint64
	)
	stopSampler := make(chan struct{})
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		sample := func() {
			st, err := fetchRuntime(*url)
			if err != nil {
				return
			}
			sampleMu.Lock()
			samples = append(samples, memorySample{
				At: time.Now(), RSSBytes: st.RSSBytes, HeapAlloc: st.HeapAlloc, Goroutines: st.Goroutines,
			})
			if st.RSSBytes > maxRSS {
				maxRSS = st.RSSBytes
			}
			sampleMu.Unlock()
		}
		sample()
		for {
			select {
			case <-ticker.C:
				sample()
			case <-stopSampler:
				sample()
				return
			}
		}
	}()

	baseline, err := fetchRuntime(*url)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot reach %s/debug/runtime: %v\n(Start cmd/verifyserver first.)\n", *url, err)
		close(stopSampler)
		<-samplerDone
		os.Exit(2)
	}
	// Give the server a moment to settle baseline after any prior run.
	time.Sleep(500 * time.Millisecond)

	report, err := verify.RunBudget(context.Background(), verify.BudgetConfig{
		BaseURL:     *url,
		Namespace:   "/chat",
		Conns:       *conns,
		RatePerConn: *rate,
		Duration:    *duration,
		Drain:       *drain,
		RoomID:      *room,
		EmailPrefix: *prefix,
		OnLog:       func(format string, args ...any) { fmt.Printf(format+"\n", args...) },
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "load run failed: %v\n", err)
		close(stopSampler)
		<-samplerDone
		os.Exit(2)
	}

	close(stopSampler)
	<-samplerDone

	final, err := fetchRuntime(*url)
	if err != nil {
		fmt.Fprintf(os.Stderr, "final runtime fetch failed: %v\n", err)
	}

	sampleMu.Lock()
	memSamples := append([]memorySample(nil), samples...)
	maxRSSLocal := maxRSS
	sampleMu.Unlock()
	sort.Slice(memSamples, func(i, j int) bool { return memSamples[i].At.Before(memSamples[j].At) })

	rssStart := baseline.RSSBytes
	rssEnd := final.RSSBytes
	if rssEnd < rssStart {
		// RSS can be reclaimed by the OS; growth is measured against the max
		// observed during the run as well as end-start.
	}
	deltaEnd := int64(rssEnd) - int64(rssStart)
	deltaMax := int64(maxRSSLocal) - int64(rssStart)
	memPass := deltaEnd <= *memBudgetMB*1024*1024 && deltaMax <= *memBudgetMB*1024*1024

	p95Pass := report.P95 <= 150*time.Millisecond
	p99Pass := report.P99 <= 400*time.Millisecond
	deliveryPass := report.MissingDeliv == 0 && report.DuplicateDeliv == 0 && report.RosterViolations == 0
	passed := p95Pass && p99Pass && deliveryPass && memPass

	out := reportFile{
		GeneratedAt: time.Now(), TargetURL: *url,
		Conns: report.Conns, RatePerConn: report.RatePerConn,
		DurationSeconds: report.Duration.Seconds(), RoomID: *room,
		MessagesSent: report.MessagesSent, FullFanoutMsgs: report.FullFanoutMsgs,
		MissingDeliv: report.MissingDeliv, DuplicateDeliv: report.DuplicateDeliv,
		RosterViolations: report.RosterViolations,
		P50MS: float64(report.P50) / float64(time.Millisecond),
		P95MS: float64(report.P95) / float64(time.Millisecond),
		P99MS: float64(report.P99) / float64(time.Millisecond),
		MaxMS: float64(report.Max) / float64(time.Millisecond),
		ThresholdP95MS: 150, ThresholdP99MS: 400,
		LatencySamples: len(report.Latencies),
		ServerRSSStartMB: float64(rssStart) / 1024 / 1024,
		ServerRSSEndMB:   float64(rssEnd) / 1024 / 1024,
		ServerRSSMaxMB:  float64(maxRSSLocal) / 1024 / 1024,
		ServerRSSDeltaMB: float64(deltaEnd) / 1024 / 1024,
		ServerHeapStartMB: float64(baseline.HeapAlloc) / 1024 / 1024,
		ServerHeapEndMB:   float64(final.HeapAlloc) / 1024 / 1024,
		MemorySamples: memSamples,
		P95Pass: p95Pass, P99Pass: p99Pass, DeliveryPass: deliveryPass,
		MemoryPass: memPass, Passed: passed, Line: report.ReportLine(),
	}

	if dir := dirOf(*reportPath); dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	if err := os.WriteFile(*reportPath, b, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "write report: %v\n", err)
	}

	fmt.Println()
	fmt.Println("================ VERIFICATION SUMMARY ================")
	fmt.Println(report.ReportLine())
	fmt.Printf("server RSS: start=%.1fMB end=%.1fMB max=%.1fMB delta_end=%.1fMB delta_max=%.1fMB (budget %dMB) -> memory_pass=%v\n",
		out.ServerRSSStartMB, out.ServerRSSEndMB, out.ServerRSSMaxMB,
		out.ServerRSSDeltaMB, float64(deltaMax)/1024/1024, *memBudgetMB, memPass)
	fmt.Printf("SLO: p95<=150ms %v (%.2fms); p99<=400ms %v (%.2fms); delivery exactly-once %v; report=%s\n",
		p95Pass, out.P95MS, p99Pass, out.P99MS, deliveryPass, *reportPath)
	if !passed {
		os.Exit(1)
	}
	fmt.Println("ALL BUDGETS PASSED")
}

func dirOf(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' || p[i] == '\\' {
			return p[:i]
		}
	}
	return ""
}
