package url

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/majidgolshadi/url-shortner/internal/domain"
	intErr "github.com/majidgolshadi/url-shortner/internal/infrastructure/errors"
	"github.com/majidgolshadi/url-shortner/internal/token"
)

// acceptMemRepo is a concurrency-safe in-memory storage.Repository that mirrors
// the MySQL adapter's observable behavior (Delete/Update on a missing token
// are no-ops at the storage layer; Fetch reports NotFound).
type acceptMemRepo struct {
	mu          sync.Mutex
	rows        map[string]*domain.URL
	updateCalls []string
	saveCalls   int
}

func newAcceptMemRepo() *acceptMemRepo {
	return &acceptMemRepo{rows: make(map[string]*domain.URL)}
}

func (r *acceptMemRepo) Save(_ context.Context, u *domain.URL) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.saveCalls++
	cp := *u
	if u.Headers != nil {
		cp.Headers = make(map[string]string, len(u.Headers))
		for k, v := range u.Headers {
			cp.Headers[k] = v
		}
	}
	r.rows[u.Token] = &cp
	return nil
}

func (r *acceptMemRepo) Delete(_ context.Context, token string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.rows, token)
	return nil
}

func (r *acceptMemRepo) Fetch(_ context.Context, token string) (*domain.URL, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	u, ok := r.rows[token]
	if !ok {
		return nil, intErr.NotFoundErr
	}
	cp := *u
	return &cp, nil
}

func (r *acceptMemRepo) UpdateOgHTML(_ context.Context, token, ogHTML string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updateCalls = append(r.updateCalls, ogHTML)
	if u, ok := r.rows[token]; ok {
		u.OgHTML = ogHTML
	}
	// Mirrors the real UPDATE ... WHERE token=? which succeeds with 0 rows.
	return nil
}

func (r *acceptMemRepo) CountByCustomer(_ context.Context, customerID string) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, u := range r.rows {
		if u.CustomerID == customerID {
			n++
		}
	}
	return n, nil
}

func (r *acceptMemRepo) customerCount(customerID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, u := range r.rows {
		if u.CustomerID == customerID {
			n++
		}
	}
	return n
}

func (r *acceptMemRepo) ogHTML(token string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if u, ok := r.rows[token]; ok {
		return u.OgHTML
	}
	return ""
}

// acceptCountingIDProvider counts issued IDs so tests can prove rejected
// creates never consume an ID.
type acceptCountingIDProvider struct {
	mu sync.Mutex
	n  uint
}

func (p *acceptCountingIDProvider) GetNextID(_ context.Context) (uint, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.n++
	return p.n, nil
}

func (p *acceptCountingIDProvider) calls() uint {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.n
}

// acceptBlockingFetcher blocks inside FetchOgHTML until release is closed or
// the context is canceled, then returns html.
type acceptBlockingFetcher struct {
	entered     chan struct{}
	release     chan struct{}
	html        string
	enteredOnce sync.Once
	calls       atomic.Int32
}

func newAcceptBlockingFetcher(html string) *acceptBlockingFetcher {
	return &acceptBlockingFetcher{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		html:    html,
	}
}

func (f *acceptBlockingFetcher) FetchOgHTML(ctx context.Context, _ string) string {
	f.calls.Add(1)
	f.enteredOnce.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.html
	case <-ctx.Done():
		return ""
	}
}

// acceptSequenceFetcher returns a distinct HTML payload per call index and
// optionally rendezvous on barrier before returning.
type acceptSequenceFetcher struct {
	mu       sync.Mutex
	call     int
	payloads []string
	barrier  chan struct{} // closed by the test once both calls entered
	entered  chan struct{}
	enteredN atomic.Int32
}

func (f *acceptSequenceFetcher) FetchOgHTML(ctx context.Context, _ string) string {
	n := f.enteredN.Add(1)
	if n == 1 {
		close(f.entered)
	}
	if f.barrier != nil {
		select {
		case <-f.barrier:
		case <-ctx.Done():
			return ""
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	idx := int(n) - 1
	if idx >= len(f.payloads) {
		idx = len(f.payloads) - 1
	}
	return f.payloads[idx]
}

func newAcceptTestService(t *testing.T, repo *acceptMemRepo, fetcher OgFetcher, budget int) (*Service, *acceptCountingIDProvider) {
	t.Helper()
	idp := &acceptCountingIDProvider{}
	s := NewService(idp, &token.Base62TokenGenerator{}, repo, fetcher, budget, testLogger())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.DrainBackground(ctx)
		s.FinishShutdown()
	})
	return s, idp
}

// TestAcceptanceConcurrentBudgetExactlyLimit mirrors A1/A3/A5 semantics at
// the usecase layer: 200 concurrent creates for one customer with budget 50
// must yield exactly 50 persisted rows, 150 BudgetExceeded responses and
// exactly 50 consumed IDs.
func TestAcceptanceConcurrentBudgetExactlyLimit(t *testing.T) {
	const (
		concurrency = 200
		budget      = 50
		customerID  = "customer-budget"
	)

	repo := newAcceptMemRepo()
	fetcher := &ogFetcherMock{} // returns non-empty HTML; async jobs write after the test
	s, idp := newAcceptTestService(t, repo, fetcher, budget)

	ctx := context.Background()
	var wg sync.WaitGroup
	results := make(chan error, concurrency)
	tokens := make(chan string, concurrency)
	start := make(chan struct{})

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			tok, err := s.Add(ctx, fmt.Sprintf("http://example.com/path-%d", i), nil, customerID)
			if err != nil {
				results <- err
				return
			}
			tokens <- tok
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)
	close(tokens)

	var budgetRejects, otherErrors int
	for err := range results {
		if assert.ErrorIs(t, err, intErr.BudgetExceededErr) {
			budgetRejects++
		} else {
			otherErrors++
			t.Errorf("unexpected add error: %v", err)
		}
	}

	var successTokens []string
	seen := make(map[string]struct{})
	for tok := range tokens {
		successTokens = append(successTokens, tok)
		if _, dup := seen[tok]; dup {
			t.Errorf("duplicate token issued: %s", tok)
		}
		seen[tok] = struct{}{}
	}

	assert.Equal(t, budget, len(successTokens), "exactly budget tokens must succeed")
	assert.Equal(t, concurrency-budget, budgetRejects, "all remaining requests must get 402-equivalent BudgetExceeded")
	assert.Equal(t, 0, otherErrors)
	assert.Equal(t, budget, repo.customerCount(customerID), "persisted rows for customer must equal budget")
	assert.Equal(t, budget, int(idp.calls()), "rejected creates must not consume IDs")

	// Let the post-create async jobs settle (they may attempt OG writes).
	drainCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	require.NoError(t, s.DrainBackground(drainCtx))
	cancel()
	assert.Equal(t, budget, repo.customerCount(customerID), "background OG writes must not change row count")
}

// TestAcceptanceDeleteRacingOgFetchNoResurrection mirrors A2: across 100
// rounds, a preview fetch blocked in flight when Delete commits must not
// write metadata back or make the token queryable again.
func TestAcceptanceDeleteRacingOgFetchNoResurrection(t *testing.T) {
	const rounds = 100

	for i := 0; i < rounds; i++ {
		html := `<meta property="og:title" content="race-` + strconv.Itoa(i) + `" />`
		fetcher := newAcceptBlockingFetcher(html)
		repo := newAcceptMemRepo()
		s, _ := newAcceptTestService(t, repo, fetcher, 1000)

		ctx := context.Background()
		customerID := "customer-race"
		tok, err := s.Add(ctx, "http://example.com/race/"+strconv.Itoa(i), nil, customerID)
		require.NoError(t, err, "round %d: create failed", i)
		require.NotEmpty(t, tok)

		// Wait until the background preview fetch is in flight (blocked).
		select {
		case <-fetcher.entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("round %d: og fetcher never started", i)
		}

		// Delete while the fetch is still blocked.
		require.NoError(t, s.Delete(ctx, tok), "round %d: delete failed", i)

		// Release the in-flight fetch and let the guarded write attempt run.
		close(fetcher.release)

		drainCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		require.NoError(t, s.DrainBackground(drainCtx), "round %d: background job did not finish", i)
		cancel()

		// The token must be gone at the storage layer and via the service.
		_, err = repo.Fetch(ctx, tok)
		assert.ErrorIs(t, err, intErr.NotFoundErr, "round %d: repo still has token", i)

		_, err = s.Fetch(ctx, tok)
		assert.ErrorIs(t, err, intErr.NotFoundErr, "round %d: service Fetch must report not found", i)

		// The late OG write must have been suppressed entirely.
		repo.mu.Lock()
		updateCalls := len(repo.updateCalls)
		repo.mu.Unlock()
		assert.Equal(t, 0, updateCalls, "round %d: late OG write resurrected/touched deleted token", i)

		// A second delete keeps succeeding-ish semantics at the lifecycle level
		// (storage delete is idempotent) and query stays not-found.
		_ = s.Delete(ctx, tok)
		_, err = s.Fetch(ctx, tok)
		assert.ErrorIs(t, err, intErr.NotFoundErr)
	}
}

// TestAcceptanceRefreshAndAutoFetchSingleConsistentWrite mirrors A7: the
// post-create automatic fetch and a concurrent manual refresh both write the
// same token; the final og_html must be one complete payload, never a
// half/interleaved value.
func TestAcceptanceRefreshAndAutoFetchSingleConsistentWrite(t *testing.T) {
	const (
		autoHTML    = `<meta property="og:title" content="AUTO-PAYLOAD" />`
		refreshHTML = `<meta property="og:title" content="REFRESH-PAYLOAD" />`
	)

	repo := newAcceptMemRepo()
	fetcher := &acceptSequenceFetcher{
		payloads: []string{autoHTML, refreshHTML},
		barrier:  make(chan struct{}),
		entered:  make(chan struct{}),
	}
	s, _ := newAcceptTestService(t, repo, fetcher, 100)

	ctx := context.Background()
	tok, err := s.Add(ctx, "http://example.com/preview", nil, "customer-og")
	require.NoError(t, err)

	// Wait for the automatic fetch to enter the fetcher, then start the
	// manual refresh concurrently.
	select {
	case <-fetcher.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("automatic og fetch never started")
	}

	refreshErr := make(chan error, 1)
	go func() {
		refreshErr <- s.RefreshOG(ctx, tok)
	}()

	// Wait until both fetcher calls are rendezvoused, then release.
	require.Eventually(t, func() bool { return fetcher.enteredN.Load() >= 2 }, 2*time.Second, 5*time.Millisecond)
	close(fetcher.barrier)

	select {
	case err := <-refreshErr:
		assert.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("RefreshOG did not complete")
	}

	drainCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	require.NoError(t, s.DrainBackground(drainCtx))
	cancel()

	final := repo.ogHTML(tok)
	assert.True(t, final == autoHTML || final == refreshHTML,
		"final og_html must be exactly one complete payload, got %q", final)
	assert.Contains(t, final, "og:title")
	assert.NotContains(t, final, "AUTO-PAYLOAD</meta><meta") // no concatenation of two writes

	repo.mu.Lock()
	calls := len(repo.updateCalls)
	repo.mu.Unlock()
	assert.Equal(t, 2, calls, "both serialized writes should be attempted")
}

// TestAcceptanceShutdownRejectsAndCutsWrites mirrors A4/A8 at the usecase
// layer: after BeginShutdown new creates/refresh are rejected; background
// jobs are drained within budget; the cutoff cancels stuck jobs and blocks
// further writes; already committed rows remain readable from the repo.
func TestAcceptanceShutdownRejectsAndCutsWrites(t *testing.T) {
	fetcher := newAcceptBlockingFetcher(`<meta property="og:title" content="stuck" />`)
	repo := newAcceptMemRepo()
	s, idp := newAcceptTestService(t, repo, fetcher, 50)

	ctx := context.Background()
	committedTok, err := s.Add(ctx, "http://example.com/before-shutdown", nil, "customer-shutdown")
	require.NoError(t, err)

	select {
	case <-fetcher.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("background fetch never started")
	}

	// The committed create is durable and queryable before shutdown.
	u, err := repo.Fetch(ctx, committedTok)
	require.NoError(t, err)
	assert.Equal(t, "customer-shutdown", u.CustomerID)

	s.BeginShutdown()

	// New create and refresh are rejected without consuming IDs.
	idBefore := idp.calls()
	_, err = s.Add(ctx, "http://example.com/after", nil, "customer-shutdown")
	assert.ErrorIs(t, err, intErr.ShuttingDownErr)
	assert.Equal(t, idBefore, idp.calls(), "rejected shutdown create must not consume ID")

	err = s.RefreshOG(ctx, committedTok)
	assert.ErrorIs(t, err, intErr.ShuttingDownErr)

	// Drain with a short budget while the job is stuck: times out.
	drainCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	assert.ErrorIs(t, s.DrainBackground(drainCtx), context.DeadlineExceeded)
	cancel()

	// Cutoff cancels the stuck job's context and closes the write gate.
	s.FinishShutdown()

	select {
	case <-fetcher.release:
	default:
		// Release channel not closed by the test; ctx cancellation must unblock.
	}

	// The tracked job must now exit via context cancellation and Drain succeeds.
	drainCtx2, cancel2 := context.WithTimeout(ctx, 2*time.Second)
	assert.NoError(t, s.DrainBackground(drainCtx2))
	cancel2()

	// Any write attempted after cutoff is rejected.
	assert.ErrorIs(t, s.storeOGHTML(ctx, committedTok, "x"), intErr.ShuttingDownErr)

	// Only the pre-shutdown row exists; the rejected create never persisted;
	// the canceled preview never wrote og_html.
	assert.Equal(t, 1, repo.customerCount("customer-shutdown"))
	assert.Empty(t, repo.ogHTML(committedTok))
}
