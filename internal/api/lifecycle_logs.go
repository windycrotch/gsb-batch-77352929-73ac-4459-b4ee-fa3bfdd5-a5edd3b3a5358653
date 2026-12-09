package api

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/charmbracelet/log"
	"github.com/gin-gonic/gin"
)

// lifecycleLogCaptureToken admits one log capture at a time: capturing redirects
// the process-wide logger, so overlapping captures would mix each other's lines.
var lifecycleLogCaptureToken = make(chan struct{}, 1)

// lifecycleLogCaptureWait bounds how long a read-only path waits for the
// capture token before it runs without captured logs.
const lifecycleLogCaptureWait = 150 * time.Millisecond

var lifecycleInfoWarnErrorPattern = regexp.MustCompile(`^(?:\d{2}:\d{2}:\d{2}|\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) (INFO|WARN|ERRO|ERROR|FATAL|PANIC)\b`)
var lifecycleAnsiEscapePattern = regexp.MustCompile(`\x1b\[[0-9;?]*[ -/]*[@-~]`)

const lifecycleScannerMaxBytes = 1024 * 1024

// lifecycleStreamEvent is one NDJSON line of a lifecycle response. The last
// line is always a terminal event: type "done" with a message on success, or
// type "error" with a code and an error message on failure. Blank lines only
// keep the connection open.
type lifecycleStreamEvent struct {
	Type    string `json:"type"`
	Line    string `json:"line,omitempty"`
	Stream  string `json:"stream,omitempty"`
	Message string `json:"message,omitempty"`
	// Code is the stable reason of a terminal error event. It matches the code
	// of the non-streaming response for the same failure.
	Code string `json:"code,omitempty"`
	// Status is the HTTP status the non-streaming response would have used for
	// the same failure. The stream itself already sent 200, so this is how a
	// streaming caller learns the result the other shape reports.
	Status int    `json:"status,omitempty"`
	Error  string `json:"error,omitempty"`
}

// lifecycleStreamOptions carries what a streaming lifecycle writer needs: the
// lines emitted before the run, the lines emitted after a successful run, and
// the classification a failure shares with the non-streaming response.
type lifecycleStreamOptions struct {
	Preamble  []string
	OnSuccess func() []string
	// Classify maps a run error to the status and code the non-streaming
	// response would use. Nil means the default lifecycle classification.
	Classify func(error) (status int, code string)
}

func captureLifecycleLogs(run func() error) ([]string, error) {
	return captureLifecycleLogsWithSink(run, nil)
}

// captureLifecycleLogsBestEffort captures logs when the capture token is free
// within lifecycleLogCaptureWait, and otherwise runs without capturing.
// Read-only requests use it so a lifecycle stream cannot hold them behind the
// token for more than a moment.
func captureLifecycleLogsBestEffort(run func() error) ([]string, error) {
	select {
	case lifecycleLogCaptureToken <- struct{}{}:
		defer func() { <-lifecycleLogCaptureToken }()
	case <-time.After(lifecycleLogCaptureWait):
		return nil, run()
	}
	return captureLifecycleLogsHoldingToken(run, nil)
}

func captureLifecycleLogsWithSink(run func() error, onLine func(string)) ([]string, error) {
	lifecycleLogCaptureToken <- struct{}{}
	defer func() { <-lifecycleLogCaptureToken }()
	return captureLifecycleLogsHoldingToken(run, onLine)
}

// captureLifecycleLogsHoldingToken captures the lifecycle logs; the caller
// holds the capture token.
func captureLifecycleLogsHoldingToken(run func() error, onLine func(string)) ([]string, error) {
	logReader, logWriter := io.Pipe()
	defer logReader.Close()

	linesCh := make(chan string, 256)
	scannerErrCh := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(logReader)
		scanner.Buffer(make([]byte, 0, 64*1024), lifecycleScannerMaxBytes)
		for scanner.Scan() {
			line := normalizeLifecycleLogLine(scanner.Text())
			if !shouldKeepLifecycleLogLine(line) {
				continue
			}
			if onLine != nil {
				onLine(line)
			}
			linesCh <- line
		}
		close(linesCh)
		scannerErrCh <- scanner.Err()
	}()

	log.SetOutput(io.MultiWriter(os.Stderr, logWriter))
	defer log.SetOutput(os.Stderr)

	runErr := run()
	_ = logWriter.Close()

	logs := make([]string, 0, 64)
	for line := range linesCh {
		logs = append(logs, line)
	}

	if scanErr := <-scannerErrCh; scanErr != nil && runErr == nil {
		runErr = scanErr
	}

	return logs, runErr
}

func streamLifecycleCommand(c *gin.Context, run func() error, successMessage string) {
	streamLifecycleCommandWithOptions(c, run, successMessage, nil)
}

func streamLifecycleCommandWithOptions(c *gin.Context, run func() error, successMessage string, opts *lifecycleStreamOptions) {
	c.Writer.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	c.Writer.Header().Set("X-Content-Type-Options", "nosniff")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("X-Accel-Buffering", "no")

	c.Status(http.StatusOK)
	c.Writer.WriteHeaderNow()
	if flusher, ok := c.Writer.(http.Flusher); ok {
		flusher.Flush()
	}

	if opts != nil {
		for _, line := range opts.Preamble {
			normalized := normalizeLifecycleLogLine(line)
			if normalized == "" {
				continue
			}
			_ = writeLifecycleStreamEvent(c, lifecycleStreamEvent{
				Type:   "log",
				Line:   normalized,
				Stream: inferLifecycleLogStream(normalized),
			})
		}
	}

	_, runErr := captureLifecycleLogsWithSink(run, func(line string) {
		_ = writeLifecycleStreamEvent(c, lifecycleStreamEvent{
			Type:   "log",
			Line:   line,
			Stream: inferLifecycleLogStream(line),
		})
	})
	if runErr != nil {
		status, code := classifyLifecycleError(runErr)
		if opts != nil && opts.Classify != nil {
			status, code = opts.Classify(runErr)
		}
		_ = writeLifecycleStreamEvent(c, lifecycleStreamEvent{
			Type:   "error",
			Code:   code,
			Status: status,
			Error:  runErr.Error(),
		})
		return
	}

	if opts != nil && opts.OnSuccess != nil {
		for _, line := range opts.OnSuccess() {
			normalized := normalizeLifecycleLogLine(line)
			if normalized == "" {
				continue
			}
			_ = writeLifecycleStreamEvent(c, lifecycleStreamEvent{
				Type:   "log",
				Line:   normalized,
				Stream: inferLifecycleLogStream(normalized),
			})
		}
	}

	_ = writeLifecycleStreamEvent(c, lifecycleStreamEvent{
		Type:    "done",
		Message: successMessage,
	})
}

func writeLifecycleStreamEvent(c *gin.Context, event lifecycleStreamEvent) bool {
	payload, err := json.Marshal(event)
	if err != nil {
		return false
	}
	if _, err := c.Writer.Write(append(payload, '\n')); err != nil {
		return false
	}
	if flusher, ok := c.Writer.(http.Flusher); ok {
		flusher.Flush()
	}
	return true
}

func inferLifecycleLogStream(line string) string {
	upper := strings.ToUpper(line)
	if strings.Contains(upper, " ERROR ") ||
		strings.Contains(upper, " FATAL ") ||
		strings.Contains(upper, "PANIC") ||
		strings.HasPrefix(upper, "STDERR:") {
		return "stderr"
	}
	return "stdout"
}

func shouldKeepLifecycleLogLine(line string) bool {
	trimmed := normalizeLifecycleLogLine(line)
	if trimmed == "" {
		return false
	}

	// Suppress API wrapper context lines; keep lifecycle output closer to native CLI.
	if strings.Contains(trimmed, " username=") {
		return false
	}

	// Keep the same high-signal output users see in VS Code lifecycle logs.
	if lifecycleInfoWarnErrorPattern.MatchString(trimmed) {
		return true
	}
	return strings.HasPrefix(trimmed, "notice=") ||
		strings.HasPrefix(trimmed, "│") ||
		strings.HasPrefix(trimmed, "╭") ||
		strings.HasPrefix(trimmed, "├") ||
		strings.HasPrefix(trimmed, "╰") ||
		strings.HasPrefix(trimmed, "🎉=") ||
		strings.HasPrefix(trimmed, "deprecated type=")
}

func normalizeLifecycleLogLine(line string) string {
	normalized := strings.TrimSpace(strings.TrimRight(line, "\r"))
	if normalized == "" {
		return ""
	}
	return strings.TrimSpace(lifecycleAnsiEscapePattern.ReplaceAllString(normalized, ""))
}
