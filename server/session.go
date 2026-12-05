package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"remote-mcp/internal/protocol"
)

type sessionCreateParams struct {
	Command            string            `json:"command"`
	Args               []string          `json:"args"`
	Cwd                string            `json:"cwd"`
	Cols               *int              `json:"cols"`
	Rows               *int              `json:"rows"`
	Env                map[string]string `json:"env"`
	IdleTimeoutSeconds *int              `json:"idle_timeout_seconds"`
	RetentionSeconds   *int              `json:"retention_seconds"`
	OutputLimitBytes   *int              `json:"output_limit_bytes"`
}

type sessionWriteParams struct {
	SessionID string `json:"session_id"`
	Input     string `json:"input"`
}

type sessionReadParams struct {
	SessionID string `json:"session_id"`
	Offset    *int64 `json:"offset"`
	MaxBytes  int    `json:"max_bytes"`
	TimeoutMS *int64 `json:"timeout_ms"`
	SettleMS  int64  `json:"settle_ms"`
	SinceLast bool   `json:"since_last"`
	StripANSI bool   `json:"strip_ansi"`
	// WaitMS is the legacy name for TimeoutMS and is used only when TimeoutMS is omitted.
	WaitMS int64 `json:"wait_ms"`
}

// sessionConfig contains the effective settings for a new session.
type sessionConfig struct {
	Cols        int
	Rows        int
	Env         map[string]string
	IdleTimeout time.Duration
	Retention   time.Duration
	OutputLimit int
}

type incompleteTerminalCleanup struct{}

func (incompleteTerminalCleanup) Error() string { return "incomplete session process cleanup" }

// Session holds the terminal, output tail, and lifecycle state independent of the write lock.
type Session struct {
	id, instance, command, cwd string
	args                       []string
	cols, rows                 int
	idleTimeout                time.Duration
	retention                  time.Duration
	outputLimit                int
	term                       terminal
	created                    time.Time
	writeMu                    sync.Mutex
	cursorMu                   sync.Mutex
	closeOnce                  sync.Once
	closeErr                   error

	mu           sync.Mutex
	out          output
	changed      chan struct{}
	done         chan struct{}
	lastActive   time.Time
	lastOutputAt time.Time
	ended        time.Time
	exitCode     int
	closeReason  string

	// Protected by cursorMu.
	cursor int64
}

// SessionManager manages session quota and reaping for a single instance.
type SessionManager struct {
	instance string
	limit    int

	mu       sync.Mutex
	sessions map[string]*Session
	starting int
	starts   sync.WaitGroup
	closed   bool
}

func newSessionManager(instance string) *SessionManager {
	return &SessionManager{
		instance: instance, limit: maxSessions,
		sessions: make(map[string]*Session),
	}
}

func (m *SessionManager) create(p sessionCreateParams) (*Session, error) {
	if strings.TrimSpace(p.Command) == "" {
		return nil, errors.New("command must not be empty")
	}
	config, err := sessionConfigFromParams(p)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("session manager is closed")
	}
	if len(m.sessions)+m.starting >= m.limit {
		var oldestID string
		var oldestEnd time.Time
		for id, s := range m.sessions {
			s.mu.Lock()
			ended := s.ended
			s.mu.Unlock()
			if !ended.IsZero() && (oldestEnd.IsZero() || ended.Before(oldestEnd)) {
				oldestID, oldestEnd = id, ended
			}
		}
		if oldestID != "" {
			delete(m.sessions, oldestID)
		}
	}
	if len(m.sessions)+m.starting >= m.limit {
		m.mu.Unlock()
		return nil, &protocol.Error{Code: "SESSION_LIMIT", Message: "session limit reached"}
	}
	m.starting++
	m.starts.Add(1)
	m.mu.Unlock()
	defer m.starts.Done()

	id, start := newSessionID(), time.Now()
	term, err := newTerminal(p.Command, p.Args, p.Cwd, terminalOptions{Cols: config.Cols, Rows: config.Rows, Env: config.Env})
	now := time.Now()
	m.mu.Lock()
	m.starting--
	if err != nil {
		m.mu.Unlock()
		slog.Warn("[session start failed]", "instance", m.instance, "session", id, "reason", "terminal_start", "duration", now.Sub(start).Round(time.Millisecond))
		return nil, errors.New("terminal start failed; check the command, arguments, and working directory")
	}
	s := &Session{
		id: id, instance: m.instance, command: p.Command, cwd: p.Cwd,
		args: append([]string{}, p.Args...), cols: config.Cols, rows: config.Rows,
		idleTimeout: config.IdleTimeout, retention: config.Retention, outputLimit: config.OutputLimit,
		term: term, created: now, lastActive: now, exitCode: -1,
		out: output{limit: config.OutputLimit}, changed: make(chan struct{}), done: make(chan struct{}),
	}
	m.sessions[id] = s
	m.mu.Unlock()
	slog.Info("[session started]", "instance", m.instance, "session", id, "duration", now.Sub(start).Round(time.Millisecond))
	go s.readOutput(m)
	return s, nil
}

func sessionConfigFromParams(p sessionCreateParams) (sessionConfig, error) {
	config := sessionConfig{
		Cols: terminalCols, Rows: terminalRows, Env: p.Env,
		IdleTimeout: defaultSessionIdleTimeout, Retention: defaultSessionRetention, OutputLimit: defaultSessionOutput,
	}
	if p.Cols != nil {
		config.Cols = *p.Cols
	}
	if p.Rows != nil {
		config.Rows = *p.Rows
	}
	if p.IdleTimeoutSeconds != nil {
		seconds := *p.IdleTimeoutSeconds
		if seconds < 0 || seconds > int(maxSessionDuration/time.Second) {
			return config, fmt.Errorf("idle_timeout_seconds must be between 0 and %d", maxSessionDuration/time.Second)
		}
		config.IdleTimeout = time.Duration(seconds) * time.Second
	}
	if p.RetentionSeconds != nil {
		seconds := *p.RetentionSeconds
		if seconds < 0 || seconds > int(maxSessionDuration/time.Second) {
			return config, fmt.Errorf("retention_seconds must be between 0 and %d", maxSessionDuration/time.Second)
		}
		config.Retention = time.Duration(seconds) * time.Second
	}
	if p.OutputLimitBytes != nil {
		config.OutputLimit = *p.OutputLimitBytes
	}
	switch {
	case config.Cols < 1 || config.Cols > terminalSizeLimit:
		return config, fmt.Errorf("cols must be between 1 and %d", terminalSizeLimit)
	case config.Rows < 1 || config.Rows > terminalSizeLimit:
		return config, fmt.Errorf("rows must be between 1 and %d", terminalSizeLimit)
	case config.IdleTimeout < 0 || config.IdleTimeout > maxSessionDuration:
		return config, fmt.Errorf("idle_timeout_seconds must be between 0 and %d", maxSessionDuration/time.Second)
	case config.Retention < 0 || config.Retention > maxSessionDuration:
		return config, fmt.Errorf("retention_seconds must be between 0 and %d", maxSessionDuration/time.Second)
	case config.OutputLimit < minSessionOutput || config.OutputLimit > maxSessionOutput:
		return config, fmt.Errorf("output_limit_bytes must be between %d and %d", minSessionOutput, maxSessionOutput)
	}
	return config, nil
}

func (m *SessionManager) get(id string) (*Session, error) {
	m.mu.Lock()
	s := m.sessions[id]
	m.mu.Unlock()
	if s == nil {
		return nil, &protocol.Error{Code: "SESSION_NOT_FOUND", Message: "session not found"}
	}
	return s, nil
}

func (m *SessionManager) list() []map[string]any {
	m.mu.Lock()
	sessions := make([]*Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		sessions = append(sessions, s)
	}
	m.mu.Unlock()
	sort.Slice(sessions, func(i, j int) bool { return sessions[i].created.Before(sessions[j].created) })
	result := make([]map[string]any, 0, len(sessions))
	for _, s := range sessions {
		s.mu.Lock()
		_, base, _, end := s.out.ReadLimit(0, 0)
		result = append(result, map[string]any{
			"session_id": s.id, "command": s.command, "args": append([]string{}, s.args...),
			"cwd": s.cwd, "cols": s.cols, "rows": s.rows, "running": s.runningLocked(),
			"exit_code": s.exitCode, "created_at": s.created.Format(time.RFC3339),
			"last_active": s.lastActive.Format(time.RFC3339), "buffered_bytes": int(end - base),
		})
		s.mu.Unlock()
	}
	return result
}

func (m *SessionManager) reap(now time.Time) {
	m.mu.Lock()
	var idle []*Session
	for id, s := range m.sessions {
		s.mu.Lock()
		if !s.ended.IsZero() {
			if now.Sub(s.ended) >= s.retention {
				s.markClosedLocked("expired")
				delete(m.sessions, id)
			}
		} else if s.closeReason == "" && s.idleTimeout > 0 && now.Sub(s.lastActive) >= s.idleTimeout {
			s.markClosedLocked("idle")
			delete(m.sessions, id)
			idle = append(idle, s)
		}
		s.mu.Unlock()
	}
	m.mu.Unlock()
	for _, s := range idle {
		_ = s.closeTerminal()
	}
}

func (m *SessionManager) closeAll() {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	m.starts.Wait()

	m.mu.Lock()
	sessions := make([]*Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		s.beginClose("shutdown", time.Time{})
		sessions = append(sessions, s)
	}
	m.mu.Unlock()
	for _, s := range sessions {
		_ = s.closeTerminal()
	}
}

func (m *SessionManager) removeLocked(s *Session) {
	if m.sessions[s.id] == s {
		delete(m.sessions, s.id)
	}
}

func (s *Session) runningLocked() bool {
	return s.ended.IsZero() && s.closeReason == ""
}

func (s *Session) changedLocked() chan struct{} {
	if s.changed == nil {
		s.changed = make(chan struct{})
	}
	return s.changed
}

func (s *Session) notifyLocked() {
	close(s.changedLocked())
	s.changed = make(chan struct{})
}

func (s *Session) markClosedLocked(reason string) {
	if s.closeReason == "" {
		s.closeReason = reason
		s.notifyLocked()
	}
}

func (s *Session) readOutput(m *SessionManager) {
	buf := make([]byte, 32*1024)
	for {
		n, err := s.term.Read(buf)
		if n > 0 {
			s.mu.Lock()
			_, _ = s.out.Write(buf[:n])
			s.lastOutputAt = time.Now()
			s.notifyLocked()
			s.mu.Unlock()
		}
		if err != nil {
			break
		}
	}
	code, waitErr := s.term.Wait()
	_ = s.closeTerminal()
	if s.retention == 0 {
		m.mu.Lock()
	}
	s.mu.Lock()
	s.ended, s.exitCode = time.Now(), code
	reason, duration := s.closeReason, s.ended.Sub(s.created).Round(time.Millisecond)
	s.notifyLocked()
	close(s.done)
	s.mu.Unlock()
	if s.retention == 0 {
		m.removeLocked(s)
		m.mu.Unlock()
	}
	if reason == "" {
		reason = "natural"
		if waitErr != nil {
			reason = "wait_failed"
		}
	}
	slog.Info("[session ended]", "instance", s.instance, "session", s.id, "reason", reason, "duration", duration, "exit_code", code)
}

func (s *Session) beginClose(reason string, idleBefore time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.runningLocked() || (!idleBefore.IsZero() && s.lastActive.After(idleBefore)) {
		return false
	}
	s.closeReason = reason
	s.notifyLocked()
	return true
}

func (s *Session) closeTerminal() error {
	s.closeOnce.Do(func() {
		start := time.Now()
		s.closeErr = s.term.Close()
		if s.closeErr != nil {
			slog.Warn("[session cleanup incomplete]", "instance", s.instance, "session", s.id, "reason", "terminal_cleanup", "duration", time.Since(start).Round(time.Millisecond), "code", "SESSION_CLEANUP_INCOMPLETE")
		}
	})
	return s.closeErr
}

func (s *Session) write(input string) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	running := s.runningLocked()
	s.mu.Unlock()
	if !running {
		return 0, sessionWriteError("SESSION_ENDED", "session has ended or is closing", 0)
	}
	if input == "" {
		return 0, nil
	}
	n, err := s.term.Write([]byte(input))
	s.mu.Lock()
	if n > 0 {
		s.lastActive = time.Now()
	}
	running = s.runningLocked()
	s.mu.Unlock()
	if err != nil || n != len(input) {
		switch {
		case !running:
			return n, sessionWriteError("SESSION_ENDED", "session has ended or is closing", n)
		case errors.Is(err, os.ErrDeadlineExceeded) || os.IsTimeout(err):
			return n, sessionWriteError("SESSION_WRITE_TIMEOUT", "session write timed out", n)
		default:
			return n, sessionWriteError("REQUEST_FAILED", "session write failed", n)
		}
	}
	return n, nil
}

func sessionWriteError(code, message string, n int) *protocol.Error {
	return &protocol.Error{Code: code, Message: message, Data: map[string]any{"bytes_written": n}}
}

func (s *Session) read(p sessionReadParams) (map[string]any, error) {
	timeoutMS := int64(0)
	if p.TimeoutMS != nil {
		timeoutMS = *p.TimeoutMS
	} else {
		timeoutMS = p.WaitMS
	}
	timeoutMS = min(max(timeoutMS, 0), int64(maxReadTimeout/time.Millisecond))
	settleMS := min(max(p.SettleMS, 0), int64(maxReadSettle/time.Millisecond))
	deadline := time.Now().Add(time.Duration(timeoutMS) * time.Millisecond)
	settle := time.Duration(settleMS) * time.Millisecond

	var requested int64
	useCursor := p.SinceLast && p.Offset == nil
	if p.Offset != nil {
		if *p.Offset < 0 {
			return nil, errors.New("offset must not be negative")
		}
		requested = *p.Offset
	} else if useCursor {
		if !s.cursorMu.TryLock() {
			return nil, &protocol.Error{Code: "SESSION_CURSOR_BUSY", Message: "another cursor read is in progress for this session"}
		}
		defer s.cursorMu.Unlock()
		requested = s.cursor
	}
	limit := min(p.MaxBytes, maxReadLimit)
	if limit <= 0 {
		limit = defaultReadLimit
	}

	s.mu.Lock()
	for {
		_, base, _, end := s.out.ReadLimit(0, 0)
		// An offset beyond the current end starts at the tail, even when waiting.
		requested = min(requested, end)
		offset := max(requested, base)
		available := end - offset
		running := s.runningLocked()
		wake := deadline
		if quiet := s.lastOutputAt.Add(settle); available > 0 && settle > 0 && quiet.Before(wake) {
			wake = quiet
		}
		if !running || available >= int64(limit) || (available > 0 && settle <= 0) || !time.Now().Before(wake) {
			data, start, _, end := s.out.ReadLimit(offset, limit+utf8.UTFMax-1)
			chunk := sessionOutputChunk(data, limit, running)
			next := start + int64(len(chunk))
			if len(chunk) > 0 {
				s.lastActive = time.Now()
			}
			if useCursor {
				s.cursor = next
			}
			truncated, code := requested < base, s.exitCode
			if p.StripANSI {
				chunk = stripSessionANSI(chunk)
			}
			result := map[string]any{
				"session_id": s.id, "output": string(chunk), "next_offset": next,
				"base_offset": base, "truncated": truncated, "running": running,
				"exit_code": code, "pending_bytes": end - next,
			}
			s.mu.Unlock()
			return result, nil
		}
		changed := s.changedLocked()
		timer := time.NewTimer(time.Until(wake))
		s.mu.Unlock()
		select {
		case <-changed:
		case <-timer.C:
		}
		timer.Stop()
		s.mu.Lock()
	}
}

// sessionOutputChunk returns at most limit bytes without cutting a complete
// UTF-8 character when the session may still produce more output.
func sessionOutputChunk(data []byte, limit int, running bool) []byte {
	chunk := data[:min(len(data), limit)]
	if len(chunk) == limit && (len(data) > limit || running) {
		chunk = trimPartialRune(chunk)
	}
	return chunk
}

func trimPartialRune(chunk []byte) []byte {
	for start := len(chunk) - 1; start >= max(0, len(chunk)-utf8.UTFMax); start-- {
		if utf8.RuneStart(chunk[start]) {
			// If the first rune does not fit, keep the bytes to make progress.
			if start > 0 && !utf8.FullRune(chunk[start:]) {
				return chunk[:start]
			}
			break
		}
	}
	return chunk
}

func stripSessionANSI(data []byte) []byte {
	const (
		text = iota
		escape
		intermediate
		csi
		osc
		oscEscape
	)
	state := text
	result := data[:0]
	for _, b := range data {
		switch state {
		case text:
			if b == 0x1b {
				state = escape
			} else {
				result = append(result, b)
			}
		case escape:
			switch {
			case b == '[':
				state = csi
			case b == ']':
				state = osc
			case b >= 0x20 && b <= 0x2f:
				state = intermediate
			case b != 0x1b:
				state = text
			}
		case intermediate, csi:
			if b == 0x1b {
				state = escape
			} else if b >= 0x30 && b <= 0x7e && (state == intermediate || b >= 0x40) {
				state = text
			}
		case osc:
			if b == 0x07 {
				state = text
			} else if b == 0x1b {
				state = oscEscape
			}
		case oscEscape:
			if b == '\\' || b == 0x07 {
				state = text
			} else if b != 0x1b {
				state = osc
			}
		}
	}
	return result
}

func newSessionID() string {
	var value [8]byte
	if _, err := rand.Read(value[:]); err != nil {
		return fmt.Sprintf("session-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(value[:])
}

func (m *SessionManager) request(req protocol.Message) (any, error) {
	invalid := errors.New("invalid session request parameters")
	switch req.Method {
	case "session.create":
		var p sessionCreateParams
		if json.Unmarshal(req.Params, &p) != nil {
			return nil, invalid
		}
		s, err := m.create(p)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"session_id": s.id, "command": s.command, "cols": s.cols, "rows": s.rows,
			"idle_timeout_seconds": int(s.idleTimeout / time.Second),
			"retention_seconds":    int(s.retention / time.Second),
			"output_limit_bytes":   s.outputLimit,
		}, nil
	case "session.write":
		var p sessionWriteParams
		if json.Unmarshal(req.Params, &p) != nil {
			return nil, sessionWriteError("REQUEST_FAILED", invalid.Error(), 0)
		}
		s, err := m.get(p.SessionID)
		if err != nil {
			return nil, sessionWriteError("SESSION_NOT_FOUND", "session not found", 0)
		}
		n, err := s.write(p.Input)
		if err != nil {
			return nil, err
		}
		return map[string]any{"session_id": s.id, "bytes_written": n}, nil
	case "session.read":
		var p sessionReadParams
		if json.Unmarshal(req.Params, &p) != nil {
			return nil, invalid
		}
		if p.Offset != nil && *p.Offset < 0 {
			return nil, invalid
		}
		s, err := m.get(p.SessionID)
		if err != nil {
			return nil, err
		}
		return s.read(p)
	case "session.close":
		var p struct {
			SessionID string `json:"session_id"`
		}
		if json.Unmarshal(req.Params, &p) != nil {
			return nil, invalid
		}
		s, err := m.get(p.SessionID)
		if err != nil {
			return nil, err
		}
		s.beginClose("requested", time.Time{})
		closeErr := s.closeTerminal()
		incomplete := closeErr != nil
		timer := time.NewTimer(closeSessionTimeout)
		select {
		case <-s.done:
		case <-timer.C:
			incomplete = true
		}
		timer.Stop()
		m.mu.Lock()
		m.removeLocked(s)
		m.mu.Unlock()
		result := map[string]any{"session_id": s.id, "closed": true, "cleanup_incomplete": incomplete}
		var cleanup incompleteTerminalCleanup
		if closeErr != nil && !errors.As(closeErr, &cleanup) {
			return nil, &protocol.Error{Code: "SESSION_CLEANUP_INCOMPLETE", Message: "terminal cleanup failed", Data: result}
		}
		return result, nil
	case "session.list":
		sessions := m.list()
		return map[string]any{"sessions": sessions, "count": len(sessions)}, nil
	default:
		return nil, &protocol.Error{Code: "METHOD_NOT_FOUND", Message: "unknown session method"}
	}
}
