package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/NARUBROWN/spine/contract/description"
	"github.com/NARUBROWN/spine/internal/endpoint"
	"log"
	"sync"
	"time"

	adapter "github.com/NARUBROWN/spine/contract/http"
	"github.com/NARUBROWN/spine/core"
	"github.com/NARUBROWN/spine/internal/event/consumer"
	"github.com/NARUBROWN/spine/internal/ws"
)

var ErrInvalidContext = errors.New("context must not be nil")

type consumerRuntime struct {
	name    string
	runtime *consumer.Runtime
}

type publisherCloser struct {
	name  string
	close func(context.Context) error
}

// Application은 준비가 성공한 자원만 보관하고 공통 정리 순서를 관리합니다.
type Application struct {
	config          Config
	description     description.HTTP
	descriptionOnce sync.Once
	descriptionErr  error
	server          adapter.HTTPAdapter
	listener        *managedHTTPListener
	wsRuntime       *ws.Runtime
	wsSender        *ws.Sender
	consumers       []consumerRuntime
	transports      []core.CustomTransport
	publishers      []publisherCloser
	shutdownHooks   []func(context.Context) error
	stopPublishing  func()
	health          *healthTracker
	closeOnce       sync.Once
	closeDone       chan struct{}
	closeErr        error
}

func (a *Application) HTTPAdapter() adapter.HTTPAdapter { return a.server }

func (a *Application) shutdownTimeout() time.Duration {
	if a.config.ShutdownTimeout > 0 {
		return a.config.ShutdownTimeout
	}
	return 10 * time.Second
}

func (a *Application) closeWithTimeout() error {
	ctx, cancel := context.WithTimeout(context.Background(), a.shutdownTimeout())
	defer cancel()
	err := a.Close(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		// 정리는 호출자 기한과 무관하게 계속됩니다. closeResources는 같은 기한으로
		// 스스로 제한되므로 완료를 기다려도 기한을 사실상 넘지 않습니다.
		<-a.closeDone
		return a.closeErr
	}
	return err
}

// Close는 정리를 한 번 시작하고 각 호출의 context로 완료를 기다립니다.
// 첫 호출의 취소를 정리 작업에 전파하지 않아 진행 중인 요청의 자원을 보존합니다.
func (a *Application) Close(ctx context.Context) error {
	if isNilHTTPValue(ctx) {
		return ErrInvalidContext
	}
	a.closeOnce.Do(func() {
		a.health.markShuttingDown()
		if a.server != nil {
			a.server.StopAccepting()
		}
		go a.closeResources(time.Now().Add(a.shutdownTimeout()))
	})
	select {
	case <-a.closeDone:
		return a.closeErr
	default:
	}
	select {
	case <-a.closeDone:
		return a.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// closeResources는 등록 순서 규칙을 지키며 각 단계를 같은 기한으로 제한합니다.
// 한 단계가 기한을 넘기면 남은 단계를 동시에 호출하고 짧은 유예 안에 완료를 기다려
// 기한 초과 뒤에도 자원 회수를 보장합니다. 전체 정리는 기한의 1.2배를 넘지 않습니다.
func (a *Application) closeResources(deadline time.Time) {
	defer close(a.closeDone)
	defer a.health.markClosed()
	type cleanupStep struct {
		name  string
		close func(context.Context) error
	}
	var steps []cleanupStep
	if a.wsSender != nil {
		steps = append(steps, cleanupStep{"WebSocket sender", func(context.Context) error { a.wsSender.Close(); return nil }})
	}
	if a.wsRuntime != nil {
		steps = append(steps, cleanupStep{"WebSocket runtime", func(context.Context) error { a.wsRuntime.Stop(); return nil }})
	}
	if a.server != nil {
		steps = append(steps, cleanupStep{"HTTP adapter", func(ctx context.Context) error { return a.server.Shutdown(ctx) }})
	}
	if a.listener != nil {
		steps = append(steps, cleanupStep{"HTTP listener", func(context.Context) error { return a.listener.Close() }})
	}
	for i := len(a.consumers) - 1; i >= 0; i-- {
		runtime := a.consumers[i]
		steps = append(steps, cleanupStep{runtime.name + " consumer", func(context.Context) error { return runtime.runtime.Stop() }})
	}
	for i := len(a.transports) - 1; i >= 0; i-- {
		transport := a.transports[i]
		steps = append(steps, cleanupStep{"custom transport", func(ctx context.Context) error { return transport.Stop(ctx) }})
	}
	for index, hook := range a.shutdownHooks {
		steps = append(steps, cleanupStep{fmt.Sprintf("shutdown hook[%d]", index), hook})
	}
	if a.stopPublishing != nil {
		steps = append(steps, cleanupStep{"event publisher gate", func(context.Context) error { a.stopPublishing(); return nil }})
	}
	for i := len(a.publishers) - 1; i >= 0; i-- {
		publisher := a.publishers[i]
		steps = append(steps, cleanupStep{publisher.name + " publisher", func(ctx context.Context) error { return publisher.close(ctx) }})
	}

	// closeErr는 이 고루틴만 씁니다. 유예 기한을 넘긴 단계 고루틴은 버퍼 채널로만
	// 결과를 전달해 closeDone이 닫힌 뒤의 쓰기 경합을 막습니다.
	record := func(err error) {
		if err == nil {
			return
		}
		a.closeErr = errors.Join(a.closeErr, err)
		log.Printf("[Bootstrap] %v", err)
	}
	timedOut := false
	remaining := len(steps)
	for i, step := range steps {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		done := make(chan error, 1)
		go func() { done <- closeResource(step.name, func() error { return step.close(ctx) }) }()
		select {
		case err := <-done:
			cancel()
			record(err)
		case <-ctx.Done():
			cancel()
			timedOut = true
			// 기한을 넘긴 단계는 이미 호출됐으므로 나머지 목록에서 제외합니다.
			remaining = i + 1
			record(fmt.Errorf("%s cleanup did not finish before the shutdown deadline", step.name))
		}
		if timedOut {
			break
		}
	}
	if timedOut {
		// 기한을 넘긴 단계와 무관하게 남은 자원은 계속 회수합니다.
		// 유예는 종료 기한의 1/5로 제한해 전체 정리가 기한의 1.2배를 넘지 않습니다.
		grace := a.shutdownTimeout() / 5
		if grace <= 0 {
			grace = 50 * time.Millisecond
		}
		rest := steps[remaining:]
		results := make(chan error, len(rest))
		var waits sync.WaitGroup
		for _, step := range rest {
			waits.Add(1)
			go func(step cleanupStep) {
				defer waits.Done()
				results <- closeResource(step.name, func() error { return step.close(context.Background()) })
			}(step)
		}
		finished := make(chan struct{})
		go func() { waits.Wait(); close(finished) }()
		select {
		case <-finished:
		case <-time.After(grace):
			record(fmt.Errorf("cleanup did not finish within the post-deadline grace"))
		}
		drained := 0
		for drained < len(rest) {
			select {
			case err := <-results:
				record(err)
				drained++
			default:
				drained = len(rest)
			}
		}
		a.closeErr = errors.Join(a.closeErr, ErrShutdownTimeout)
	}
}

// 정리 콜백 하나의 패닉이 다른 자원 회수를 생략하거나 소유 고루틴을 중단하지 않게 합니다.
func closeResource(name string, close func() error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("%s cleanup panicked: %v", name, value)
		}
	}()
	if err = close(); err != nil {
		return fmt.Errorf("%s cleanup failed: %w", name, err)
	}
	return nil
}

// DescribeHTTP는 준비 시 고정한 등록에서 명세를 한 번 만들고 독립 복사본을 반환합니다.
func (a *Application) DescribeHTTP() (description.HTTP, error) {
	a.descriptionOnce.Do(func() {
		a.description, a.descriptionErr = endpoint.Describe(a.config.Routes, a.config.HTTP, a.config.Validator)
	})
	if a.descriptionErr != nil {
		return description.HTTP{}, a.descriptionErr
	}
	data, err := json.Marshal(a.description)
	if err != nil {
		return description.HTTP{}, err
	}
	var result description.HTTP
	err = json.Unmarshal(data, &result)
	return result, err
}
