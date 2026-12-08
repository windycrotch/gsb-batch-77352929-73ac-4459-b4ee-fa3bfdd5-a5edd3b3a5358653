package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/hibiken/asynq"

	"github.com/arixbit/ginblade/internal/errcode"
	"github.com/arixbit/ginblade/internal/lifecycle"
	"github.com/arixbit/ginblade/internal/model"
	"github.com/arixbit/ginblade/internal/repository"
	"github.com/arixbit/ginblade/internal/service"
	"github.com/arixbit/ginblade/pkg/response"
)

type httpTaskStore struct {
	mu      sync.Mutex
	records map[string]*model.TaskRecord
	nextID  uint64
}

func newHTTPTaskStore() *httpTaskStore {
	return &httpTaskStore{records: map[string]*model.TaskRecord{}, nextID: 1}
}

func (s *httpTaskStore) Create(_ context.Context, r *model.TaskRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.records[r.RequestID]; ok {
		return repository.ErrDuplicateRequestID
	}
	r.ID = s.nextID
	s.nextID++
	cp := *r
	s.records[r.RequestID] = &cp
	return nil
}

func (s *httpTaskStore) GetByRequestID(_ context.Context, id string) (*model.TaskRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[id]
	if !ok {
		return nil, repository.ErrTaskNotFound
	}
	cp := *r
	return &cp, nil
}

func (s *httpTaskStore) MarkFailed(_ context.Context, id uint64, reason string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.records {
		if r.ID == id {
			r.State = model.TaskStateFailed
			r.ErrorReason = reason
		}
	}
	return nil
}

type httpQueue struct{ count int }

func (q *httpQueue) Available() bool { return true }
func (q *httpQueue) Enqueue(_ context.Context, _ *asynq.Task, _ ...asynq.Option) (*asynq.TaskInfo, error) {
	q.count++
	return &asynq.TaskInfo{}, nil
}

func setupTaskRouter(store service.TaskStore, q service.ExampleQueue, gate *lifecycle.Gate) *gin.Engine {
	gin.SetMode(gin.TestMode)
	svc := service.NewTaskService(store, q, gate, time.Hour)
	h := NewTaskHandler(svc)
	r := gin.New()
	r.Use(func(c *gin.Context) {
		c.Set("trace_id", "test-trace")
		c.Next()
	})
	r.POST("/tasks", h.Submit)
	r.GET("/tasks/:request_id", h.Get)
	return r
}

func TestSubmitTaskHTTPSuccess(t *testing.T) {
	router := setupTaskRouter(newHTTPTaskStore(), &httpQueue{}, lifecycle.NewGate())

	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"name":"demo","request_id":"req-1"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	var body response.Response
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.Code != 0 {
		t.Fatalf("code = %d, want 0", body.Code)
	}
}

func TestSubmitTaskHTTPInvalidKeyReturnsBusinessCode(t *testing.T) {
	router := setupTaskRouter(newHTTPTaskStore(), &httpQueue{}, lifecycle.NewGate())

	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"name":"demo","request_id":"bad key"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	var body response.Response
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.Code != errcode.IdempotencyKeyInvalid.Code() {
		t.Fatalf("code = %d, want %d", body.Code, errcode.IdempotencyKeyInvalid.Code())
	}
	if body.Reason != errcode.IdempotencyKeyInvalid.Reason() {
		t.Fatalf("reason = %q", body.Reason)
	}
}

func TestSubmitTaskHTTPRejectedDuringShutdown(t *testing.T) {
	gate := lifecycle.NewGate()
	gate.Shutdown()
	router := setupTaskRouter(newHTTPTaskStore(), &httpQueue{}, gate)

	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"name":"demo","request_id":"req-1"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	var body response.Response
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.Code != errcode.ServiceUnavailable.Code() {
		t.Fatalf("code = %d, want %d", body.Code, errcode.ServiceUnavailable.Code())
	}
}

func TestGetTaskHTTPFoundAndNotFound(t *testing.T) {
	store := newHTTPTaskStore()
	router := setupTaskRouter(store, &httpQueue{}, lifecycle.NewGate())

	// Seed via submit.
	submit := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"name":"demo","request_id":"req-9"}`))
	submit.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(httptest.NewRecorder(), submit)

	get := httptest.NewRequest(http.MethodGet, "/tasks/req-9", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, get)
	var body response.Response
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.Code != 0 {
		t.Fatalf("found lookup code = %d, want 0", body.Code)
	}

	missing := httptest.NewRequest(http.MethodGet, "/tasks/never", nil)
	w2 := httptest.NewRecorder()
	router.ServeHTTP(w2, missing)
	var missBody response.Response
	if err := json.Unmarshal(w2.Body.Bytes(), &missBody); err != nil {
		t.Fatalf("unmarshal missing: %v", err)
	}
	if missBody.Code != errcode.TaskNotFound.Code() {
		t.Fatalf("missing code = %d, want %d", missBody.Code, errcode.TaskNotFound.Code())
	}
}

func TestSubmitTaskHTTPValidationError(t *testing.T) {
	router := setupTaskRouter(newHTTPTaskStore(), &httpQueue{}, lifecycle.NewGate())

	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	var body response.Response
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.Code != errcode.InvalidParams.Code() {
		t.Fatalf("code = %d, want %d", body.Code, errcode.InvalidParams.Code())
	}
}
