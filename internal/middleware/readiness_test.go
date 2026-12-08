package middleware

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/arixbit/ginblade/internal/errcode"
	"github.com/arixbit/ginblade/internal/lifecycle"
	"github.com/arixbit/ginblade/pkg/response"
)

func TestRejectWhenShuttingDownAllowsWhileOpen(t *testing.T) {
	gin.SetMode(gin.TestMode)
	gate := lifecycle.NewGate()
	r := gin.New()
	r.Use(RejectWhenShuttingDown(gate))
	r.POST("/tasks", func(c *gin.Context) {
		response.WriteSuccess(c, gin.H{"ok": true})
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/tasks", nil)
	r.ServeHTTP(w, req)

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

func TestRejectWhenShuttingDownBlocksAfterClose(t *testing.T) {
	gin.SetMode(gin.TestMode)
	gate := lifecycle.NewGate()
	gate.Shutdown()
	r := gin.New()
	r.Use(RejectWhenShuttingDown(gate))
	r.POST("/tasks", func(c *gin.Context) {
		response.WriteSuccess(c, gin.H{"ok": true})
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/tasks", nil)
	r.ServeHTTP(w, req)

	var body response.Response
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.Code != errcode.ServiceUnavailable.Code() {
		t.Fatalf("code = %d, want %d", body.Code, errcode.ServiceUnavailable.Code())
	}
	if body.Reason != errcode.ServiceUnavailable.Reason() {
		t.Fatalf("reason = %q, want %q", body.Reason, errcode.ServiceUnavailable.Reason())
	}
}

func TestRejectWhenShuttingDownNilGateAllows(t *testing.T) {
	gin.SetMode(gin.TestMode)
	called := false
	r := gin.New()
	r.Use(RejectWhenShuttingDown(nil))
	r.POST("/tasks", func(c *gin.Context) {
		called = true
		response.WriteSuccess(c, gin.H{"ok": true})
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/tasks", nil)
	r.ServeHTTP(w, req)

	if !called {
		t.Fatal("handler should run with nil gate")
	}
}
