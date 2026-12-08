package logger

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Level represents the log severity level.
type Level int

const (
	LevelDebug Level = iota
	LevelInfo
	LevelWarn
	LevelError
)

func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarn:
		return "WARN"
	case LevelError:
		return "ERROR"
	default:
		return "UNKNOWN"
	}
}

// ParseLevel converts a string to a Level.
func ParseLevel(s string) Level {
	switch strings.ToLower(s) {
	case "debug":
		return LevelDebug
	case "info":
		return LevelInfo
	case "warn", "warning":
		return LevelWarn
	case "error":
		return LevelError
	default:
		return LevelInfo
	}
}

// Logger provides structured file-based logging with daily rotation or single-file mode.
type Logger struct {
	mu            sync.Mutex
	mode          string // "daily" or "single"
	prefix        string // file name prefix (e.g. "hookrun", "deploy")
	logDir        string
	retentionDays int
	maxSizeMB     int64        // bytes, 0 = unlimited (only for single mode)
	minLevel      atomic.Int32 // read on the hot log path; set via SetLevel
	currentDate   string
	file          *os.File
	closed        bool // Close is final: no further file is opened
	console       bool // also print to stdout/stderr
	// Async file writes: when enabled, log calls enqueue lines on a buffered
	// channel drained by a single writer goroutine. This keeps request
	// handling off the file mutex under load while preserving per-logger
	// ordering. Flush/Close sync the queue so tests and shutdowns observe
	// every line.
	async     bool
	lines     chan logEntry
	flushCh   chan struct{}
	flushAck  chan struct{}
	stopCh    chan struct{}
	doneCh    chan struct{}
	startOnce sync.Once
	stopOnce  sync.Once  // closes the writer once
	closeOnce sync.Once  // finalizes the file once
	flushMu   sync.Mutex // serializes concurrent Flush calls
}

// Options holds configuration for creating a new Logger.
type Options struct {
	Mode          string // "daily" (default) | "single"
	Prefix        string // file name prefix (default: "hookrun")
	Path          string // directory path
	RetentionDays int    // only for daily mode (default: 30)
	MaxSizeMB     int    // only for single mode, 0 = unlimited
	MinLevel      Level  // minimum log level (default: Info)
	Console       bool   // also print to stdout/stderr (default: true)
	Async         bool   // write file output from a background goroutine
}

// New creates a new Logger with the given options.
func New(opts Options) *Logger {
	if opts.Prefix == "" {
		opts.Prefix = "hookrun"
	}
	if opts.Mode == "" {
		opts.Mode = "daily"
	}
	if opts.RetentionDays <= 0 {
		opts.RetentionDays = 30
	}

	l := &Logger{
		mode:          opts.Mode,
		prefix:        opts.Prefix,
		logDir:        opts.Path,
		retentionDays: opts.RetentionDays,
		maxSizeMB:     int64(opts.MaxSizeMB) * 1024 * 1024,
		console:       opts.Console,
		async:         opts.Async,
	}
	l.minLevel.Store(int32(opts.MinLevel))
	if opts.Async {
		// Unbounded-ish buffer: bursts of webhook logging should not block on
		// channel capacity; 65536 lines is far above any realistic burst.
		l.lines = make(chan logEntry, 65536)
		l.flushCh = make(chan struct{})
		l.stopCh = make(chan struct{})
		l.doneCh = make(chan struct{})
	}

	// Ensure log directory exists
	_ = os.MkdirAll(opts.Path, 0755)

	// Initial cleanup (only for daily mode)
	if l.mode == "daily" {
		l.Cleanup()
	}

	return l
}

// NewRuleLogger creates a logger for a specific rule config file.
// Inherits mode, retention from global settings. Console output is disabled.
func NewRuleLogger(logPath string, mode string, retentionDays int, maxSizeMB int) *Logger {
	dir := filepath.Dir(logPath)
	base := filepath.Base(logPath)
	prefix := strings.TrimSuffix(base, filepath.Ext(base))

	return New(Options{
		Mode:          mode,
		Prefix:        prefix,
		Path:          dir,
		RetentionDays: retentionDays,
		MaxSizeMB:     maxSizeMB,
		MinLevel:      LevelInfo,
		Console:       false, // rule-level loggers don't print to console
	})
}

// SetLevel sets the minimum log level.
func (l *Logger) SetLevel(level Level) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.minLevel.Store(int32(level))
}

// SetConsole enables or disables console output.
func (l *Logger) SetConsole(enabled bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.console = enabled
}

// Debug logs a message at DEBUG level.
func (l *Logger) Debug(format string, args ...interface{}) {
	l.log(LevelDebug, format, args...)
}

// Info logs a message at INFO level.
func (l *Logger) Info(format string, args ...interface{}) {
	l.log(LevelInfo, format, args...)
}

// Warn logs a message at WARN level.
func (l *Logger) Warn(format string, args ...interface{}) {
	l.log(LevelWarn, format, args...)
}

// Error logs a message at ERROR level.
func (l *Logger) Error(format string, args ...interface{}) {
	l.log(LevelError, format, args...)
}

// log writes a log entry at the given level.
func (l *Logger) log(level Level, format string, args ...interface{}) {
	if int32(level) < l.minLevel.Load() {
		return
	}

	now := time.Now()
	msg := fmt.Sprintf(format, args...)
	line := fmt.Sprintf("[%s] [%s] %s\n", now.Format("2006-01-02 15:04:05"), level.String(), msg)

	// Console output is synchronous: it is a debugging channel, not the hot
	// path, and merging it into the file writer would make output harder to
	// follow.
	if l.async {
		// Both console and file output run on the writer goroutine: writing to
		// a console that a test harness or service manager is draining can
		// block for tens of milliseconds, which must never land on a request
		// path. The queue keeps per-logger ordering.
		l.startWriter()
		select {
		case l.lines <- logEntry{line: line, level: level}:
		default:
			// Buffer full: drop rather than stall request handling.
		}
		return
	}

	if l.console {
		l.writeConsole(line, level)
	}
	l.writeLine(line, now)
}

// startWriter launches the async file writer once.
func (l *Logger) startWriter() {
	l.startOnce.Do(func() {
		go l.writeLoop()
	})
}

// writeLoop drains queued lines, honoring flush requests and stopping when
// stopCh is closed (after draining whatever is already queued).
func (l *Logger) writeLoop() {
	defer close(l.doneCh)
	for {
		select {
		case entry := <-l.lines:
			l.writeEntry(entry, time.Now())
		case <-l.stopCh:
			for {
				select {
				case entry := <-l.lines:
					l.writeEntry(entry, time.Now())
				default:
					return
				}
			}
		case <-l.flushCh:
		drain:
			for {
				select {
				case entry := <-l.lines:
					l.writeEntry(entry, time.Now())
				default:
					l.mu.Lock()
					ack := l.flushAck
					l.flushAck = nil
					l.mu.Unlock()
					if ack != nil {
						close(ack)
					}
					break drain
				}
			}
		}
	}
}

// logEntry is a formatted line plus its level, so the writer goroutine can
// route console output the same way the synchronous path does.
type logEntry struct {
	line  string
	level Level
}

// writeEntry emits one queued entry to the console (if enabled) and the file.
func (l *Logger) writeEntry(entry logEntry, now time.Time) {
	if l.console {
		l.writeConsole(entry.line, entry.level)
	}
	l.writeLine(entry.line, now)
}

// writeConsole prints a prepared log line to the console stream for its level.
func (l *Logger) writeConsole(line string, level Level) {
	if level >= LevelError {
		fmt.Fprint(os.Stderr, line)
	} else {
		fmt.Fprint(os.Stdout, line)
	}
}

// writeLine appends a prepared log line to the file (serialized by l.mu).
func (l *Logger) writeLine(line string, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.ensureFile(now)
	if l.file != nil {
		_, _ = l.file.WriteString(line)
	}
}

// ensureFile opens or rotates the log file as needed.
func (l *Logger) ensureFile(now time.Time) {
	switch l.mode {
	case "daily":
		today := now.Format("2006-01-02")
		if l.file == nil || l.currentDate != today {
			l.rotateDaily(today)
		}
	case "single":
		if l.file == nil {
			l.openSingle()
		} else if l.maxSizeMB > 0 {
			l.rotateSingleIfNeeded()
		}
	}
}

// rotateDaily opens a new daily log file: {prefix}-{date}.log
func (l *Logger) rotateDaily(date string) {
	if l.file != nil {
		_ = l.file.Close()
	}

	filename := fmt.Sprintf("%s-%s.log", l.prefix, date)
	path := filepath.Join(l.logDir, filename)

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] Failed to open log file %s: %v\n", path, err)
		l.file = nil
		return
	}

	l.file = f
	l.currentDate = date
}

// openSingle opens the single log file: {prefix}.log
func (l *Logger) openSingle() {
	if l.file != nil {
		_ = l.file.Close()
	}

	filename := fmt.Sprintf("%s.log", l.prefix)
	path := filepath.Join(l.logDir, filename)

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] Failed to open log file %s: %v\n", path, err)
		l.file = nil
		return
	}

	l.file = f
}

// rotateSingleIfNeeded rotates the single file when it exceeds max size.
func (l *Logger) rotateSingleIfNeeded() {
	info, err := l.file.Stat()
	if err != nil || info.Size() < l.maxSizeMB {
		return
	}

	// Close current file
	_ = l.file.Close()

	// Rotate: prefix.log -> prefix-1.log (shift existing)
	basePath := filepath.Join(l.logDir, fmt.Sprintf("%s.log", l.prefix))
	rotatedPath := filepath.Join(l.logDir, fmt.Sprintf("%s-1.log", l.prefix))

	// Remove oldest rotated file if exists
	_ = os.Remove(rotatedPath)
	// Rename current to rotated
	_ = os.Rename(basePath, rotatedPath)

	// Open fresh file
	f, err := os.OpenFile(basePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] Failed to reopen log file %s: %v\n", basePath, err)
		l.file = nil
		return
	}

	l.file = f
}

// Cleanup removes log files older than retentionDays (daily mode only).
// Matches files with pattern: {prefix}-YYYY-MM-DD.log
func (l *Logger) Cleanup() {
	cutoff := time.Now().AddDate(0, 0, -l.retentionDays)

	entries, err := os.ReadDir(l.logDir)
	if err != nil {
		return
	}

	matchPrefix := l.prefix + "-"
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		// Match pattern: {prefix}-YYYY-MM-DD.log
		if !strings.HasPrefix(name, matchPrefix) || !strings.HasSuffix(name, ".log") {
			continue
		}
		dateStr := strings.TrimPrefix(name, matchPrefix)
		dateStr = strings.TrimSuffix(dateStr, ".log")
		t, err := time.Parse("2006-01-02", dateStr)
		if err != nil {
			continue
		}
		if t.Before(cutoff) {
			_ = os.Remove(filepath.Join(l.logDir, name))
		}
	}
}

// Flush blocks until every line enqueued before this call has been written.
// For the synchronous logger it is a no-op. Concurrent flushes are serialized
// so the writer's single acknowledgment channel is never overwritten.
func (l *Logger) Flush() {
	if !l.async {
		return
	}
	l.flushMu.Lock()
	defer l.flushMu.Unlock()
	l.startWriter()
	ack := make(chan struct{})
	l.mu.Lock()
	l.flushAck = ack
	l.mu.Unlock()
	select {
	case l.flushCh <- struct{}{}:
	case <-l.doneCh:
		return
	}
	select {
	case <-ack:
	case <-l.doneCh:
	}
}

// Close flushes pending async lines, stops the writer and closes the file.
// It is final: later writes are dropped instead of silently reopening the
// file, so a shutdown that outlives its drain (e.g. an aborted goroutine
// logging late) cannot resurrect a deleted log file.
func (l *Logger) Close() {
	if l.async {
		l.startWriter()
		// Stop the writer first (it drains what is already queued), then wait
		// for it to exit.
		l.stopOnce.Do(func() {
			close(l.stopCh)
		})
		<-l.doneCh
	}
	l.closeOnce.Do(func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.closed = true
		if l.file != nil {
			_ = l.file.Close()
			l.file = nil
		}
	})
}
