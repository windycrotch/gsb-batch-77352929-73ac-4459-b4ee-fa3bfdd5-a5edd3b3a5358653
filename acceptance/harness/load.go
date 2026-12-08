package harness

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// LoadResult is what a load mode prints and what the orchestrator reads back.
type LoadResult struct {
	Mode              string        `json:"mode"`
	TriggerCalls      int           `json:"triggerCalls"`
	TriggerErrors     int           `json:"triggerErrors"`
	BatchCalls        int           `json:"batchCalls"`
	BatchErrors       int           `json:"batchErrors"`
	ClientP50         time.Duration `json:"clientP50"`
	ClientP95         time.Duration `json:"clientP95"`
	RejectedAfterStop int           `json:"rejectedAfterStop"`
	AdmittedAfterStop int           `json:"admittedAfterStop"`
	OverlapSkipped    int           `json:"overlapSkipped"`
	OverlapRuns       int           `json:"overlapRuns"`
	FailedIDs         []string      `json:"failedIds,omitempty"`
}

// RunLoad executes one load mode against a running harness server.
func RunLoad(args []string) error {
	fs := flag.NewFlagSet("load", flag.ContinueOnError)
	url := fs.String("url", "http://127.0.0.1:8080", "harness server base URL")
	mode := fs.String("mode", "normal", "normal | overlap | drain | poison")
	triggers := fs.Int("triggers", 200, "number of trigger calls in normal mode")
	concurrency := fs.Int("concurrency", 200, "concurrent in-flight trigger calls")
	batchSize := fs.Int("batch-size", 10, "events per batch")
	batches := fs.Int("batches", 20, "number of batches in normal mode")
	work := fs.Duration("work", 10*time.Millisecond, "simulated work per unit")
	out := fs.String("out", "", "write JSON result to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var (
		result LoadResult
		err    error
	)
	switch *mode {
	case "normal":
		result, err = loadNormal(*url, *triggers, *concurrency, *batchSize, *batches, *work)
	case "overlap":
		result, err = loadOverlap(*url, *work)
	case "drain":
		result, err = loadDrain(*url, *work)
	case "poison":
		result, err = loadPoison(*url, *batchSize)
	default:
		return fmt.Errorf("unknown load mode %q", *mode)
	}
	if err != nil {
		return err
	}
	result.Mode = *mode

	encoded, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(encoded))
	if *out != "" {
		if err := writeFileAll(*out, encoded); err != nil {
			return err
		}
	}
	return nil
}

// loadNormal fires 200 concurrent triggers and the configured number of
// batches. It is the steady-state the 200ms admission P95 budget applies to.
func loadNormal(baseURL string, triggers, concurrency, batchSize, batches int, work time.Duration) (LoadResult, error) {
	result := LoadResult{TriggerCalls: triggers, BatchCalls: batches}
	client := &http.Client{Timeout: 15 * time.Second}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		latency []time.Duration
	)
	sem := make(chan struct{}, concurrency)

	for i := 0; i < triggers; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			start := time.Now()
			// Unique task names: the steady-state budget measures admission
			// under concurrency, not the overlap guard, which has its own
			// scenario.
			resp, err := client.Get(fmt.Sprintf("%s/trigger?name=load%%2D%d&work=%s", baseURL, i, work))
			d := time.Since(start)
			mu.Lock()
			latency = append(latency, d)
			mu.Unlock()
			if err != nil || resp.StatusCode != http.StatusOK {
				mu.Lock()
				result.TriggerErrors++
				mu.Unlock()
				if resp != nil {
					resp.Body.Close()
				}
				return
			}
			resp.Body.Close()
		}(i)
	}

	for b := 0; b < batches; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			payload := buildBatchPayload(b, batchSize, false)
			resp, err := client.Post(fmt.Sprintf("%s/batch?consumer=default&work=%s", baseURL, work),
				"application/json", bytes.NewReader(payload))
			if err != nil || resp.StatusCode != http.StatusOK {
				mu.Lock()
				result.BatchErrors++
				mu.Unlock()
				if resp != nil {
					resp.Body.Close()
				}
				return
			}
			resp.Body.Close()
		}(b)
	}
	wg.Wait()

	result.ClientP50 = Percentile(latency, 50)
	result.ClientP95 = Percentile(latency, 95)
	return result, nil
}

// loadOverlap hammers one task name so the overlap guard is exercised: the
// runner may execute the task only once at a time, and every skipped firing
// must be observable rather than silently lost.
func loadOverlap(baseURL string, work time.Duration) (LoadResult, error) {
	result := LoadResult{}
	client := &http.Client{Timeout: 15 * time.Second}

	// A long first invocation gives the following calls something to collide
	// with. Fire it, then immediately send many more to the same name.
	go func() {
		resp, err := client.Get(fmt.Sprintf("%s/trigger?name=overlapper&work=2s", baseURL))
		if err == nil {
			resp.Body.Close()
		}
	}()
	time.Sleep(100 * time.Millisecond)

	const followers = 25
	var wg sync.WaitGroup
	for i := 0; i < followers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := client.Get(fmt.Sprintf("%s/trigger?name=overlapper&work=%s", baseURL, work))
			if err != nil {
				result.TriggerErrors++
				return
			}
			defer resp.Body.Close()
			var tr triggerResponse
			if err := json.NewDecoder(resp.Body).Decode(&tr); err != nil {
				result.TriggerErrors++
				return
			}
			if tr.Skipped {
				result.OverlapSkipped++
			} else if tr.Admitted {
				result.OverlapRuns++
			}
		}()
	}
	wg.Wait()
	return result, nil
}

// loadDrain starts long-running work, asks for shutdown, and then keeps firing
// new work. Everything offered after the shutdown call must be refused —
// admittedAfterStop must stay zero.
func loadDrain(baseURL string, work time.Duration) (LoadResult, error) {
	result := LoadResult{}
	client := &http.Client{Timeout: 15 * time.Second}

	// Occupy the process with long-running, uncooperative workers and a long
	// batch. They deliberately ignore cancellation: the guarantee under test is
	// that the coordinator still moves them to an incomplete terminal state when
	// the grace ends, rather than logging success.
	for i := 0; i < 5; i++ {
		go func(i int) {
			resp, err := client.Get(fmt.Sprintf("%s/trigger?name=drain%%2D%d&work=5.5s&ignoreCancel=true", baseURL, i))
			if err == nil {
				resp.Body.Close()
			}
		}(i)
	}
	go func() {
		// Half a second per record keeps the batch alive past the 4.5s grace.
		payload := buildBatchPayload(900, 10, false)
		resp, err := client.Post(fmt.Sprintf("%s/batch?consumer=drain&work=500ms&ignoreCancel=true", baseURL),
			"application/json", bytes.NewReader(payload))
		if err == nil {
			resp.Body.Close()
		}
	}()
	time.Sleep(200 * time.Millisecond)

	// Request shutdown; the 202 returns while the drain begins.
	resp, err := client.Post(baseURL+"/shutdown", "application/json", nil)
	if err != nil {
		return result, fmt.Errorf("shutdown request: %w", err)
	}
	resp.Body.Close()

	// Keep offering work throughout the drain. Gate rejections answer quickly,
	// so a tight but bounded loop is sufficient.
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		trResp, err := client.Get(fmt.Sprintf("%s/trigger?name=late&work=10ms", baseURL))
		if err != nil {
			// Connection refused means the listener has fully stopped; that is a
			// valid end state, not a test error.
			break
		}
		var tr triggerResponse
		_ = json.NewDecoder(trResp.Body).Decode(&tr)
		trResp.Body.Close()
		if tr.Rejected {
			result.RejectedAfterStop++
		} else if tr.Admitted {
			result.AdmittedAfterStop++
		}

		batchResp, err := client.Post(fmt.Sprintf("%s/batch?consumer=late", baseURL),
			"application/json", bytes.NewReader(buildBatchPayload(700, 10, false)))
		if err != nil {
			break
		}
		var br batchResponse
		_ = json.NewDecoder(batchResp.Body).Decode(&br)
		batchResp.Body.Close()
		if br.Rejected {
			result.RejectedAfterStop++
		}
		time.Sleep(25 * time.Millisecond)
	}
	return result, nil
}

// loadPoison sends a batch in which one record fails on its first attempt. The
// per-record response must keep the other nine distinguishable as successes,
// and the batch must not be all-success.
func loadPoison(baseURL string, batchSize int) (LoadResult, error) {
	result := LoadResult{}
	client := &http.Client{Timeout: 15 * time.Second}

	payload := buildBatchPayload(1, batchSize, true)
	resp, err := client.Post(baseURL+"/batch?consumer=poison", "application/json",
		bytes.NewReader(payload))
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var br batchResponse
	if err := json.Unmarshal(body, &br); err != nil {
		return result, fmt.Errorf("decoding poison response %q: %w", body, err)
	}
	result.FailedIDs = br.FailedIDs
	return result, nil
}

// buildBatchPayload renders one batch of events. When poison is true the middle
// event carries the failOnce marker the server honors.
func buildBatchPayload(seed, size int, poison bool) []byte {
	type ev struct {
		ID         string            `json:"id"`
		Body       map[string]bool   `json:"body"`
		Attributes map[string]string `json:"attributes,omitempty"`
	}
	events := make([]ev, 0, size)
	for i := 0; i < size; i++ {
		id := fmt.Sprintf("evt-%d-%d", seed, i)
		body := map[string]bool{}
		if poison && i == size/2 {
			body["failOnce"] = true
		}
		events = append(events, ev{ID: id, Body: body})
	}
	encoded, _ := json.Marshal(struct {
		Events []ev `json:"events"`
	}{Events: events})
	return encoded
}

func writeFileAll(path string, data []byte) error {
	return osWriteFile(path, data, 0o644)
}
