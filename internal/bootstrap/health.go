package bootstrap

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"

	adapter "github.com/NARUBROWN/spine/contract/http"
	"github.com/NARUBROWN/spine/internal/configuration"
	"github.com/NARUBROWN/spine/internal/openapi/resourcepath"
)

// ErrShutdownTimeout은 정리가 설정한 종료 기한 안에 끝나지 않았음을 나타냅니다.
// 기한 초과 뒤에도 남은 자원 회수는 계속 시도되며, Run과 RunContext는
// 회수를 마친 뒤 이 원인을 포함한 오류를 반환합니다. 프로세스는 이 오류로
// 정상 종료와 기한 초과 강제 종료의 종료 코드를 구분할 수 있습니다.
var ErrShutdownTimeout = errors.New("shutdown exceeded the configured timeout")

// healthState는 앱 생명주기 단계입니다. Failed는 종말 상태로 다시 Ready가 되지 않습니다.
type healthState int32

const (
	healthPreparing healthState = iota
	healthReady
	healthShuttingDown
	healthClosed
	healthFailed
)

// healthTracker는 프로브가 관찰하는 앱 단계의 단일 기록입니다.
// 모든 전이는 한 방향이며 준비 실패와 시작 취소는 되돌릴 수 없습니다.
type healthTracker struct{ state atomic.Int32 }

func newHealthTracker() *healthTracker { return &healthTracker{} }

// markReady는 준비가 모두 끝난 뒤 한 번만 성공합니다.
func (h *healthTracker) markReady() {
	h.state.CompareAndSwap(int32(healthPreparing), int32(healthReady))
}

// markShuttingDown은 종료 시작을 기록합니다. 실패한 앱은 실패 상태를 유지합니다.
func (h *healthTracker) markShuttingDown() {
	for {
		current := healthState(h.state.Load())
		if current != healthPreparing && current != healthReady {
			return
		}
		if h.state.CompareAndSwap(int32(current), int32(healthShuttingDown)) {
			return
		}
	}
}

func (h *healthTracker) markClosed() {
	h.state.CompareAndSwap(int32(healthShuttingDown), int32(healthClosed))
}

// markFailed는 준비 실패나 시작 취소를 기록하는 종말 전이입니다.
func (h *healthTracker) markFailed() {
	for {
		current := healthState(h.state.Load())
		if current == healthFailed {
			return
		}
		if h.state.CompareAndSwap(int32(current), int32(healthFailed)) {
			return
		}
	}
}

func (h *healthTracker) ready() bool { return healthState(h.state.Load()) == healthReady }

func (h *healthTracker) live() bool {
	switch healthState(h.state.Load()) {
	case healthPreparing, healthReady, healthShuttingDown:
		return true
	}
	return false
}

// healthProbes는 관리 프로브의 제공 경로입니다.
type healthProbes struct {
	enabled   bool
	liveness  string
	readiness string
}

func resolveHealthProbes(options *configuration.HTTPOptions) healthProbes {
	if options == nil || options.Health.Disabled {
		return healthProbes{}
	}
	return healthProbes{
		enabled:   true,
		liveness:  options.Health.Liveness(),
		readiness: options.Health.Readiness(),
	}
}

// serve는 요청이 프로브 경로와 일치하면 현재 단계의 고정 응답을 쓰고 true를 반환합니다.
// 원자적 상태 읽기와 고정 본문만 사용하므로 동시 프로브에서도 지연이 일정합니다.
func (p healthProbes) serve(scope adapter.HTTPContext, health *healthTracker) (bool, error) {
	if !p.enabled {
		return false, nil
	}
	method := scope.Method()
	if method != http.MethodGet && method != http.MethodHead {
		return false, nil
	}
	var ok bool
	switch scope.RawPath() {
	case p.liveness:
		ok = health.live()
	case p.readiness:
		ok = health.ready()
	default:
		return false, nil
	}
	writer := scope.Writer()
	writer.SetHeader("Cache-Control", "no-cache")
	status := http.StatusOK
	body := `{"status":"ok"}`
	if !ok {
		status = http.StatusServiceUnavailable
		body = `{"status":"unavailable"}`
	}
	if method == http.MethodHead {
		return true, writer.WriteStatus(status)
	}
	writer.SetHeader("Content-Type", "application/json")
	return true, writer.WriteString(status, body)
}

// healthCollisionIssues는 관리 프로브 경로와 앱 등록 경로의 충돌을 검사합니다.
func healthCollisionIssues(config Config, resources []configuration.OpenAPIResource) []configuration.ConfigIssue {
	probes := resolveHealthProbes(config.HTTP)
	if !probes.enabled {
		return nil
	}
	var issues []configuration.ConfigIssue
	prefix := strings.TrimSuffix(config.HTTP.GlobalPrefix, "/")
	for _, probe := range []struct {
		name string
		path string
	}{
		{"LivenessPath", probes.liveness},
		{"ReadinessPath", probes.readiness},
	} {
		if !resourcepath.Valid(probe.path) {
			continue // ValidateHealth가 보고합니다.
		}
		collided := false
		collision := func() {
			if collided {
				return
			}
			collided = true
			issues = append(issues, configuration.ConfigIssue{
				Path: "HTTP.Health." + probe.name, Code: "HEALTH_PATH_CONFLICT",
				Message: fmt.Sprintf("Health probe %q conflicts with an application route.", probe.path),
				Hint:    "Choose another probe path or disable managed probes.",
			})
		}
		if config.HTTP.OpenAPI.Enabled && configuration.DocumentPath(config.HTTP.OpenAPI) == probe.path {
			collision()
		}
		for _, resource := range resources {
			if resource.Path == probe.path {
				collision()
			}
		}
		for _, route := range config.Routes {
			if route.Method != http.MethodGet && route.Method != http.MethodHead {
				continue
			}
			fullPath, err := joinPath(prefix, route.Path)
			if err == nil && assertNoAmbiguousRoute(route.Method, probe.path, []string{fullPath}) != nil {
				collision()
			}
		}
		if config.WebSocketRegistry != nil {
			for _, registration := range config.WebSocketRegistry.Registrations() {
				if assertNoAmbiguousRoute(http.MethodGet, probe.path, []string{registration.Path}) != nil {
					collision()
				}
			}
		}
	}
	return issues
}
