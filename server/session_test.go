//go:build !windows

package main

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"remote-mcp/internal/protocol"
)

func testSessionEngine(t *testing.T) *Engine {
	t.Helper()
	e := NewEngine("session-test", "")
	t.Cleanup(e.Close)
	return e
}

func sessionTestRequest(e *Engine, method string, params []byte) protocol.Message {
	return e.Handle(protocol.Message{
		Version: protocol.Version, Type: "request", ClientID: "test", RequestID: newID(),
		InstanceID: e.id, Method: method, Params: params,
	})
}

func sessionTestResult(t *testing.T, e *Engine, method string, params any) map[string]any {
	t.Helper()
	data, err := json.Marshal(params)
	if err != nil {
		t.Fatal(err)
	}
	response := sessionTestRequest(e, method, data)
	if response.Error != nil {
		t.Fatalf("%s: %v", method, response.Error)
	}
	return response.Result.(map[string]any)
}

func intPointer(value int) *int       { return &value }
func int64Pointer(value int64) *int64 { return &value }

func createTestSession(t *testing.T, e *Engine, params sessionCreateParams) *Session {
	t.Helper()
	created := sessionTestResult(t, e, "session.create", params)
	s, err := e.sessions.get(created["session_id"].(string))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func startTestSession(t *testing.T, e *Engine, command string, args ...string) *Session {
	t.Helper()
	return createTestSession(t, e, sessionCreateParams{Command: command, Args: args})
}

func awaitSessionCondition(t *testing.T, description string, ready func() bool) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatalf("timed out waiting: %s", description)
		}
	}
}

func awaitSessionEnd(t *testing.T, s *Session) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		t.Fatal("session did not end")
	}
}

func readSessionUntil(t *testing.T, e *Engine, id string, matches func(string) bool) (string, int64) {
	t.Helper()
	var collected strings.Builder
	var offset int64
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got := sessionTestResult(t, e, "session.read", sessionReadParams{SessionID: id, Offset: &offset, WaitMS: 200})
		output := got["output"].(string)
		collected.WriteString(output)
		offset = got["next_offset"].(int64)
		if matches(collected.String()) {
			return collected.String(), offset
		}
		if output == "" && !got["running"].(bool) {
			break
		}
	}
	t.Fatalf("did not read expected output; read %q", collected.String())
	return "", 0
}

func readResult(t *testing.T, s *Session, params sessionReadParams) map[string]any {
	t.Helper()
	params.SessionID = s.id
	result, err := s.read(params)
	if err != nil {
		t.Fatalf("session.read: %v", err)
	}
	return result
}

type readOutcome struct {
	result map[string]any
	err    error
}

// startCursorRead starts a since_last read and waits until it owns the cursor.
func startCursorRead(t *testing.T, s *Session, params sessionReadParams) <-chan readOutcome {
	t.Helper()
	params.SessionID = s.id
	params.SinceLast = true
	params.Offset = nil
	reading := make(chan readOutcome, 1)
	go func() {
		result, err := s.read(params)
		reading <- readOutcome{result: result, err: err}
	}()
	awaitSessionCondition(t, "cursor read did not start waiting", func() bool {
		if s.cursorMu.TryLock() {
			s.cursorMu.Unlock()
			return false
		}
		return true
	})
	return reading
}

func waitForRead(t *testing.T, reading <-chan readOutcome) readOutcome {
	t.Helper()
	select {
	case got := <-reading:
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("blocked read did not return")
		return readOutcome{}
	}
}

func createReadySession(t *testing.T, e *Engine, script string, params sessionCreateParams) *Session {
	t.Helper()
	params.Command = "/bin/sh"
	params.Args = []string{"-c", `stty -echo || exit 1; printf ready; ` + script}
	s := createTestSession(t, e, params)
	got := readResult(t, s, sessionReadParams{SinceLast: true, MaxBytes: len("ready"), TimeoutMS: int64Pointer(3000)})
	if got["output"] != "ready" {
		t.Fatalf("session did not become ready: %v", got)
	}
	return s
}

func TestSessionShellRoundTrip(t *testing.T) {
	e := testSessionEngine(t)
	cwd := t.TempDir()
	args := []string{"-i"}
	created := sessionTestResult(t, e, "session.create", sessionCreateParams{Command: "/bin/sh", Args: args, Cwd: cwd})
	id, ok := created["session_id"].(string)
	if !ok || len(id) != 16 {
		t.Fatalf("unexpected session ID: %v", created["session_id"])
	}
	if _, err := hex.DecodeString(id); err != nil {
		t.Fatalf("session ID is not hexadecimal: %q", id)
	}
	if created["command"] != "/bin/sh" || created["cols"] != terminalCols || created["rows"] != terminalRows {
		t.Fatalf("unexpected create response: %v", created)
	}
	if created["idle_timeout_seconds"] != 1800 || created["retention_seconds"] != 600 || created["output_limit_bytes"] != defaultSessionOutput {
		t.Fatalf("unexpected default settings: %v", created)
	}
	for _, key := range []string{"args", "cwd"} {
		if _, found := created[key]; found {
			t.Fatalf("create response should not echo %s: %v", key, created)
		}
	}
	const input = "echo hi\n"
	written := sessionTestResult(t, e, "session.write", sessionWriteParams{SessionID: id, Input: input})
	if written["session_id"] != id || written["bytes_written"] != len(input) {
		t.Fatalf("unexpected write response: %v", written)
	}
	_, offset := readSessionUntil(t, e, id, func(s string) bool { return strings.Contains(s, "\nhi\r\n") })
	listed := sessionTestResult(t, e, "session.list", struct{}{})
	sessions := listed["sessions"].([]map[string]any)
	if listed["count"] != 1 || len(sessions) != 1 {
		t.Fatalf("unexpected list response: %v", listed)
	}
	row := sessions[0]
	if row["session_id"] != id || row["running"] != true || row["exit_code"] != -1 {
		t.Fatalf("unexpected list row: %v", row)
	}
	if !slices.Equal(row["args"].([]string), args) || row["cwd"] != cwd {
		t.Fatalf("list did not preserve session metadata: %v", row)
	}
	if row["buffered_bytes"].(int) <= 0 || int64(row["buffered_bytes"].(int)) < offset {
		t.Fatalf("buffered_bytes = %v, read offset = %v", row["buffered_bytes"], offset)
	}
	for _, key := range []string{"started_at", "last_active_at", "output_bytes"} {
		if _, found := row[key]; found {
			t.Fatalf("list should not include legacy field %s: %v", key, row)
		}
	}
	closed := sessionTestResult(t, e, "session.close", map[string]string{"session_id": id})
	if closed["session_id"] != id || closed["closed"] != true || closed["cleanup_incomplete"] != false {
		t.Fatalf("unexpected close response: %v", closed)
	}
	if got := sessionTestResult(t, e, "session.list", struct{}{}); got["count"] != 0 {
		t.Fatalf("closed session was not removed immediately: %v", got)
	}
}

func TestSessionWaitForOutput(t *testing.T) {
	e := testSessionEngine(t)
	s := startTestSession(t, e, "/bin/sh", "-c", `stty -echo; printf ready; read -r line; printf X; read -r line`)
	_, offset := readSessionUntil(t, e, s.id, func(value string) bool { return value == "ready" })

	readers := make(chan readOutcome, 2)
	for range 2 {
		go func() {
			result, err := s.read(sessionReadParams{SessionID: s.id, Offset: int64Pointer(offset), TimeoutMS: int64Pointer(2000)})
			readers <- readOutcome{result: result, err: err}
		}()
	}
	select {
	case got := <-readers:
		t.Fatalf("read returned early without output: %v, %v", got.result, got.err)
	case <-time.After(40 * time.Millisecond):
	}
	if n, err := s.write("wake\n"); n != 5 || err != nil {
		t.Fatalf("write wake command = %d, %v", n, err)
	}
	early := time.NewTimer(time.Second)
	defer early.Stop()
	for range 2 {
		select {
		case got := <-readers:
			if got.err != nil || got.result["output"] != "X" || got.result["next_offset"] != offset+1 {
				t.Fatalf("unexpected output wake result: %v, %v", got.result, got.err)
			}
		case <-early.C:
			t.Fatal("output arrived but did not wake readers early")
		}
	}
	start := time.Now()
	got := readResult(t, s, sessionReadParams{Offset: int64Pointer(offset + 1), WaitMS: 100})
	if elapsed := time.Since(start); elapsed < 90*time.Millisecond || elapsed > time.Second || got["output"] != "" || got["next_offset"] != offset+1 {
		t.Fatalf("empty-output wait %s, result: %v", elapsed, got)
	}
}

func TestSessionConfig(t *testing.T) {
	t.Setenv("TERM", "")
	if err := os.Unsetenv("TERM"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("REMOTE_MCP_TEST_OVERRIDE", "parent")
	t.Setenv("REMOTE_MCP_TEST_INHERITED", "inherited")
	e := testSessionEngine(t)
	created := sessionTestResult(t, e, "session.create", map[string]any{
		"command": "/bin/sh",
		"args":    []string{"-c", `stty size; printf 'term:%s override:%s inherited:%s' "$TERM" "$REMOTE_MCP_TEST_OVERRIDE" "$REMOTE_MCP_TEST_INHERITED"`},
		"cols":    101, "rows": 27, "idle_timeout_seconds": 0, "output_limit_bytes": 4096,
		"env": map[string]string{"REMOTE_MCP_TEST_OVERRIDE": "child"},
	})
	if created["cols"] != 101 || created["rows"] != 27 || created["idle_timeout_seconds"] != 0 || created["retention_seconds"] != 600 || created["output_limit_bytes"] != 4096 {
		t.Fatalf("unexpected create result: %v", created)
	}
	s, err := e.sessions.get(created["session_id"].(string))
	if err != nil {
		t.Fatal(err)
	}
	awaitSessionEnd(t, s)

	merged := mergedEnvironment(map[string]string{"REMOTE_MCP_TEST_OVERRIDE": "child"})
	if !slices.IsSorted(merged) {
		t.Fatal("merged environment is not sorted")
	}
	for _, want := range []string{"TERM=xterm-256color", "REMOTE_MCP_TEST_OVERRIDE=child", "REMOTE_MCP_TEST_INHERITED=inherited"} {
		if !slices.Contains(merged, want) {
			t.Fatalf("merged environment is missing %q: %v", want, merged)
		}
	}
	result := readResult(t, s, sessionReadParams{MaxBytes: 4096})
	output := strings.ReplaceAll(result["output"].(string), "\r\n", "\n")
	if output != "27 101\nterm:xterm-256color override:child inherited:inherited" || result["exit_code"] != 0 {
		t.Fatalf("unexpected terminal size or environment: %v", result)
	}
}

func TestSessionCustomPATH(t *testing.T) {
	const command = "remote-mcp-test-command"
	first, cwd := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(first, command), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	resolvedPath := filepath.Join(cwd, command)
	if err := os.WriteFile(resolvedPath, []byte("#!/bin/sh\nprintf '%s' \"$TERM\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TERM", "parent-term")
	env := map[string]string{"PATH": first + string(os.PathListSeparator) + ".", "TERM": "child-term"}
	if got := resolveCommand(command, cwd, env); got != resolvedPath {
		t.Fatalf("resolveCommand = %q, want %q", got, resolvedPath)
	}
	e := testSessionEngine(t)
	s := createTestSession(t, e, sessionCreateParams{Command: command, Cwd: cwd, Env: env})
	awaitSessionEnd(t, s)
	result := readResult(t, s, sessionReadParams{})
	if result["output"] != "child-term" {
		t.Fatalf("custom PATH did not run the resolved command: %v", result)
	}
}

func TestResolveCommandEmptyPATH(t *testing.T) {
	cwd := t.TempDir()
	const command = "remote-mcp-empty-path-command"
	path := filepath.Join(cwd, command)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	if got := resolveCommand(command, cwd, map[string]string{"PATH": ""}); got != path {
		t.Fatalf("empty PATH should search the working directory: got %q, want %q", got, path)
	}
	if got := resolveCommand(command, cwd, nil); got != command {
		t.Fatalf("command without a PATH override should be unchanged: %q", got)
	}
	if got := resolveCommand(filepath.Join(cwd, command), cwd, map[string]string{"PATH": ""}); got != filepath.Join(cwd, command) {
		t.Fatalf("command with a separator should be unchanged: %q", got)
	}
}

func TestTerminalSizeLimit(t *testing.T) {
	if maxTerminalSize != 65535 || terminalSizeLimit != 65535 {
		t.Fatalf("unexpected terminal size limits: protocol=%d platform=%d", maxTerminalSize, terminalSizeLimit)
	}
	for _, size := range []int{1, 65535} {
		if _, err := sessionConfigFromParams(sessionCreateParams{Command: "test", Cols: &size, Rows: &size}); err != nil {
			t.Fatalf("size %d should be accepted: %v", size, err)
		}
	}
	tooLarge := 65536
	if _, err := sessionConfigFromParams(sessionCreateParams{Command: "test", Cols: &tooLarge}); err == nil || !strings.Contains(err.Error(), "65535") {
		t.Fatalf("cols above the platform limit should report 65535: %v", err)
	}
	if _, err := sessionConfigFromParams(sessionCreateParams{Command: "test", Rows: &tooLarge}); err == nil || !strings.Contains(err.Error(), "65535") {
		t.Fatalf("rows above the platform limit should report 65535: %v", err)
	}
}

func TestSessionCreateValidation(t *testing.T) {
	e := testSessionEngine(t)
	for _, params := range []string{
		`{"command":"/bin/cat","cols":0}`,
		`{"command":"/bin/cat","cols":65536}`,
		`{"command":"/bin/cat","rows":0}`,
		`{"command":"/bin/cat","rows":65536}`,
		`{"command":"/bin/cat","idle_timeout_seconds":-1}`,
		`{"command":"/bin/cat","idle_timeout_seconds":604801}`,
		`{"command":"/bin/cat","retention_seconds":-1}`,
		`{"command":"/bin/cat","retention_seconds":604801}`,
		`{"command":"/bin/cat","output_limit_bytes":4095}`,
		`{"command":"/bin/cat","output_limit_bytes":16777217}`,
		`{"command":"   "}`,
	} {
		if got := sessionTestRequest(e, "session.create", []byte(params)).Error; got == nil {
			t.Fatalf("create accepted invalid parameters: %s", params)
		}
	}
	created := sessionTestResult(t, e, "session.create", map[string]any{"command": "/bin/cat", "idle_timeout_seconds": 0, "retention_seconds": 0})
	if created["idle_timeout_seconds"] != 0 || created["retention_seconds"] != 0 {
		t.Fatalf("explicit zero timeouts were not preserved: %v", created)
	}
	if _, err := e.sessions.get(created["session_id"].(string)); err != nil {
		t.Fatal(err)
	}
	closed := sessionTestResult(t, e, "session.close", map[string]string{"session_id": created["session_id"].(string)})
	if closed["cleanup_incomplete"] != false {
		t.Fatalf("unexpected close result: %v", closed)
	}
}

func TestSessionOutputLimit(t *testing.T) {
	e := testSessionEngine(t)
	s := createTestSession(t, e, sessionCreateParams{
		Command: "/bin/sh", Args: []string{"-c", `printf '%5000s' 56789`}, OutputLimitBytes: intPointer(4096),
	})
	awaitSessionEnd(t, s)
	result := readResult(t, s, sessionReadParams{MaxBytes: 3})
	if result["output"] != "   " || result["base_offset"] != int64(904) || result["next_offset"] != int64(907) || result["pending_bytes"] != int64(4093) || result["truncated"] != true {
		t.Fatalf("unexpected truncated read result: %v", result)
	}
	offset := int64(4995)
	result = readResult(t, s, sessionReadParams{Offset: &offset, MaxBytes: 3})
	if result["output"] != "567" || result["next_offset"] != int64(4998) || result["pending_bytes"] != int64(2) || result["truncated"] != false {
		t.Fatalf("unexpected read within retained output: %v", result)
	}
	offset = 6000
	result = readResult(t, s, sessionReadParams{Offset: &offset})
	if result["output"] != "" || result["next_offset"] != int64(5000) || result["pending_bytes"] != int64(0) || result["truncated"] != false {
		t.Fatalf("unexpected read past the retained output: %v", result)
	}
}

func TestSessionSettle(t *testing.T) {
	e := testSessionEngine(t)
	s := createReadySession(t, e, `while IFS= read -r line; do printf '%s' "$line"; done`, sessionCreateParams{})
	const settle = 250 * time.Millisecond
	reading := startCursorRead(t, s, sessionReadParams{TimeoutMS: int64Pointer(3000), SettleMS: 250})
	if _, err := s.write("first\n"); err != nil {
		t.Fatal(err)
	}
	awaitSessionCondition(t, "first output chunk was not received", func() bool {
		data, _, _ := s.out.Read(0)
		return string(data) == "readyfirst"
	})
	if _, err := s.write("second\n"); err != nil {
		t.Fatal(err)
	}
	got := waitForRead(t, reading)
	if got.err != nil || got.result["output"] != "firstsecond" || got.result["running"] != true {
		t.Fatalf("settled read did not aggregate both chunks: %v, %v", got.result, got.err)
	}
	s.mu.Lock()
	quiet := time.Since(s.lastOutputAt)
	s.mu.Unlock()
	if quiet < settle {
		t.Fatalf("read returned after %v of silence, want at least %v", quiet, settle)
	}
	for _, timeout := range []int64{60, 0} {
		result := readResult(t, s, sessionReadParams{TimeoutMS: int64Pointer(timeout), SettleMS: 5000})
		if result["output"] != "readyfirstsecond" {
			t.Fatalf("settle exceeded timeout budget %d: %v", timeout, result)
		}
	}
}

func TestSessionCursor(t *testing.T) {
	e := testSessionEngine(t)
	s := startTestSession(t, e, "/bin/sh", "-c", "printf abcdef")
	awaitSessionEnd(t, s)
	offset := int64(4)
	for _, test := range []struct {
		params sessionReadParams
		want   string
		next   int64
	}{
		{sessionReadParams{SinceLast: true, MaxBytes: 2}, "ab", 2},
		{sessionReadParams{SinceLast: true, Offset: &offset, MaxBytes: 1}, "e", 5},
		{sessionReadParams{SinceLast: true, MaxBytes: 2}, "cd", 4},
		{sessionReadParams{}, "abcdef", 6},
		{sessionReadParams{SinceLast: true}, "ef", 6},
		{sessionReadParams{SinceLast: true}, "", 6},
	} {
		got := readResult(t, s, test.params)
		if got["output"] != test.want || got["next_offset"] != test.next || got["pending_bytes"] != 6-test.next {
			t.Fatalf("expected %q at offset %d, got %v", test.want, test.next, got)
		}
	}
}

func TestSessionCursorBusyAndExplicitOffset(t *testing.T) {
	e := testSessionEngine(t)
	s := createReadySession(t, e, `IFS= read -r line; printf after; exec /bin/cat`, sessionCreateParams{})
	reading := startCursorRead(t, s, sessionReadParams{TimeoutMS: int64Pointer(2000), SettleMS: 50})
	if _, err := s.read(sessionReadParams{SessionID: s.id, SinceLast: true}); !isSessionError(err, "SESSION_CURSOR_BUSY") {
		t.Fatalf("did not reject concurrent cursor read: %v", err)
	}
	offset := int64(0)
	result := readResult(t, s, sessionReadParams{SinceLast: true, Offset: &offset})
	if result["output"] != "ready" {
		t.Fatalf("an explicit offset did not bypass the cursor lock: %v", result)
	}
	if _, err := s.write("go\n"); err != nil {
		t.Fatal(err)
	}
	got := waitForRead(t, reading)
	if got.err != nil || got.result["output"] != "after" {
		t.Fatalf("concurrent cursor read failed: %v, %v", got.result, got.err)
	}
	next := readResult(t, s, sessionReadParams{SinceLast: true})
	if next["output"] != "" || next["next_offset"] != int64(10) {
		t.Fatalf("cursor did not advance exactly once: %v", next)
	}
}

func TestSessionCursorTimeoutDoesNotAdvance(t *testing.T) {
	e := testSessionEngine(t)
	s := startTestSession(t, e, "/bin/sh", "-c", `stty -echo; exec /bin/cat`)
	start := time.Now()
	result := readResult(t, s, sessionReadParams{SinceLast: true, TimeoutMS: int64Pointer(60)})
	if elapsed := time.Since(start); elapsed < 50*time.Millisecond || result["output"] != "" {
		t.Fatalf("empty cursor read %s, result: %v", elapsed, result)
	}
	if _, err := s.write("x\n"); err != nil {
		t.Fatal(err)
	}
	result = readResult(t, s, sessionReadParams{SinceLast: true, TimeoutMS: int64Pointer(2000)})
	if result["output"] != "x\r\n" || result["next_offset"] != int64(3) {
		t.Fatalf("timed out cursor read consumed output or moved the cursor: %v", result)
	}
}

func isSessionError(err error, code string) bool {
	var remoteErr *protocol.Error
	return errors.As(err, &remoteErr) && remoteErr.Code == code
}

func TestSessionReadUTF8Boundary(t *testing.T) {
	for _, test := range []struct {
		name    string
		output  string
		limit   int
		running bool
		want    string
	}{
		{"split_rune", "\u4f60\u597d!", 4, false, "\u4f60"},
		{"small_limit", "\u4f60!", 1, false, "\xe4"},
		{"at_running_tail", "x\xe4\xbd", 3, true, "x"},
		{"at_ended_tail", "x\xe4\xbd", 3, false, "x\xe4\xbd"},
		{"below_limit", "x\xe4\xbd", 4, true, "x\xe4\xbd"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := &Session{id: "test", out: output{data: []byte(test.output)}, exitCode: -1, changed: make(chan struct{})}
			if !test.running {
				s.ended = time.Now()
			}
			result, err := s.read(sessionReadParams{SessionID: s.id, MaxBytes: test.limit})
			if err != nil || result["output"] != test.want || result["next_offset"] != int64(len(test.want)) || result["pending_bytes"] != int64(len(test.output)-len(test.want)) {
				t.Fatalf("expected %q, got %v, %v", test.want, result, err)
			}
		})
	}
}

func TestSessionUTF8AndANSI(t *testing.T) {
	s := &Session{id: "test", exitCode: -1, changed: make(chan struct{})}
	_, _ = s.out.Write([]byte("a\u00e9\u754c\U0001f600z"))
	var offset int64
	for _, page := range []struct {
		limit int
		want  string
	}{{2, "a"}, {4, "\u00e9"}, {6, "\u754c"}, {4, "\U0001f600"}, {1, "z"}} {
		got := readResult(t, s, sessionReadParams{Offset: int64Pointer(offset), MaxBytes: page.limit})
		str := got["output"].(string)
		if str != page.want || !utf8.ValidString(str) || got["next_offset"] != offset+int64(len(page.want)) {
			t.Fatalf("UTF-8 pagination error: offset=%d limit=%d got=%v", offset, page.limit, got)
		}
		offset = got["next_offset"].(int64)
	}
	const ansi = "\x1b[31mred\x1b[0m\x1b]0;title\x07\x1b]8;;link\x1b\\link\x1b(B\r"
	_, _ = s.out.Write([]byte(ansi))
	got := readResult(t, s, sessionReadParams{Offset: int64Pointer(offset), StripANSI: true})
	if got["output"] != "redlink\r" || got["next_offset"] != offset+int64(len(ansi)) {
		t.Fatalf("ANSI stripping or offset error: %v", got)
	}
	if raw := readResult(t, s, sessionReadParams{Offset: int64Pointer(offset)})["output"]; raw != ansi {
		t.Fatalf("default read should preserve ANSI: %q", raw)
	}
}

func TestSessionReadByteLimits(t *testing.T) {
	s := &Session{id: "test", out: output{data: make([]byte, maxReadLimit+1)}, exitCode: -1, changed: make(chan struct{})}
	for _, test := range []struct{ limit, want int }{
		{0, defaultReadLimit},
		{-5, defaultReadLimit},
		{128 << 10, 128 << 10},
		{maxReadLimit + 1, maxReadLimit},
	} {
		got := readResult(t, s, sessionReadParams{MaxBytes: test.limit})
		if text := got["output"].(string); len(text) != test.want || got["next_offset"] != int64(test.want) {
			t.Fatalf("read limit %d: want %d bytes, got %d", test.limit, test.want, len(text))
		}
	}
}

func TestSessionReadBounds(t *testing.T) {
	e := testSessionEngine(t)
	s := startTestSession(t, e, "/bin/sh", "-c", "printf hello")
	awaitSessionEnd(t, s)
	// The MCP input schema rejects values above these limits in the client;
	// the server defensively clamps them so direct protocol clients stay safe.
	for _, params := range []map[string]any{
		{"session_id": s.id, "max_bytes": 1048576, "timeout_ms": 60000, "settle_ms": 5000},
		{"session_id": s.id, "max_bytes": 1048577, "timeout_ms": 60001, "settle_ms": 5001},
		{"session_id": s.id, "max_bytes": 0, "timeout_ms": 0, "settle_ms": 0},
	} {
		got := sessionTestResult(t, e, "session.read", params)
		if got["output"] != "hello" {
			t.Fatalf("boundary read failed for %v: %v", params, got)
		}
	}
}

func TestSessionBlockedWriteDoesNotBlockRead(t *testing.T) {
	e := testSessionEngine(t)
	s := startTestSession(t, e, "/bin/sh", "-c", `stty raw -echo || exit 1; while :; do printf 'tick\n'; sleep 0.02; done`)
	var offset int64
	awaitSessionCondition(t, "initial output was not read", func() bool {
		result := readResult(t, s, sessionReadParams{MaxBytes: 4096})
		offset = result["next_offset"].(int64)
		return strings.Contains(result["output"].(string), "tick\n")
	})
	writeResult := make(chan error, 1)
	go func() {
		_, err := s.write(strings.Repeat("x", 2*defaultSessionOutput))
		writeResult <- err
	}()
	awaitSessionCondition(t, "write did not block due to terminal backpressure", func() bool {
		if s.writeMu.TryLock() {
			s.writeMu.Unlock()
			return false
		}
		return true
	})
	readDone := make(chan error, 1)
	go func() {
		for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			result, err := s.read(sessionReadParams{SessionID: s.id, Offset: &offset, MaxBytes: 4096})
			if err != nil || strings.Contains(result["output"].(string), "tick\n") {
				readDone <- err
				return
			}
		}
		readDone <- errors.New("no new output was read while the write was blocked")
	}()
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("read was stuck behind the blocked write")
	}
	select {
	case err := <-writeResult:
		t.Fatalf("write returned before close: %v", err)
	default:
	}
}

func TestSessionCloseInterruptsWriteAndRead(t *testing.T) {
	e := testSessionEngine(t)
	s := startTestSession(t, e, "/bin/sh", "-c", `stty -echo -icanon; printf ready; exec /bin/sleep 300`)
	_, offset := readSessionUntil(t, e, s.id, func(value string) bool { return value == "ready" })
	written := make(chan error, 1)
	go func() {
		_, err := s.write(strings.Repeat("x", 8<<20))
		written <- err
	}()
	read := make(chan readOutcome, 1)
	go func() {
		result, err := s.read(sessionReadParams{SessionID: s.id, Offset: int64Pointer(offset), TimeoutMS: int64Pointer(5000)})
		read <- readOutcome{result: result, err: err}
	}()
	select {
	case err := <-written:
		t.Fatalf("write should block before close: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	start := time.Now()
	closed := sessionTestResult(t, e, "session.close", map[string]string{"session_id": s.id})
	if closed["cleanup_incomplete"] != false || time.Since(start) >= closeSessionTimeout {
		t.Fatalf("close did not finish in time: %v", closed)
	}
	select {
	case err := <-written:
		var remoteErr *protocol.Error
		if !errors.As(err, &remoteErr) || remoteErr.Code != "SESSION_ENDED" || remoteErr.Data["bytes_written"] == nil {
			t.Fatalf("blocked write returned an error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("close did not interrupt write")
	}
	select {
	case got := <-read:
		if got.err != nil || got.result["running"] != false {
			t.Fatalf("read still reports running after close: %v, %v", got.result, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("close did not wake readers")
	}
}

func TestSessionProcessCleanup(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name     string
		exitCode int
	}{{"requested", -1}, {"natural", 7}} {
		t.Run(test.name, func(t *testing.T) {
			e := testSessionEngine(t)
			s := startTestSession(t, e, executable, "-test.run=^TestSessionCleanupFixture$", "--", "session-cleanup-fixture")
			got, _ := readSessionUntil(t, e, s.id, func(value string) bool {
				return strings.HasPrefix(value, "child:") && strings.Contains(value, "\n")
			})
			pid, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(got, "child:")))
			if err != nil || pid <= 0 {
				t.Fatalf("cannot parse child process: %q", got)
			}
			group, err := syscall.Getpgid(pid)
			if err != nil || group == s.term.Pid() {
				t.Fatalf("child was not started in a different process group: pgid=%d err=%v", group, err)
			}
			if test.name == "requested" {
				closed := sessionTestResult(t, e, "session.close", map[string]string{"session_id": s.id})
				if closed["closed"] != true || closed["cleanup_incomplete"] != false {
					t.Fatalf("child process cleanup failed: %v", closed)
				}
			} else if _, err := s.write("exit\n"); err != nil {
				t.Fatal(err)
			}
			awaitSessionEnd(t, s)
			awaitSessionCondition(t, "background child process terminated", func() bool { return !sessionPIDAlive(pid) })
			final := readResult(t, s, sessionReadParams{})
			if final["running"] != false || final["exit_code"] != test.exitCode {
				t.Fatalf("unexpected exit status: %v", final)
			}
			params, _ := json.Marshal(sessionWriteParams{SessionID: s.id, Input: "x"})
			failed := sessionTestRequest(e, "session.write", params).Error
			wantCode := "SESSION_ENDED"
			if test.name == "requested" {
				wantCode = "SESSION_NOT_FOUND"
			}
			if failed == nil || failed.Code != wantCode || failed.Data["bytes_written"] != 0 {
				t.Fatalf("unexpected write error on ended session: %#v", failed)
			}
		})
	}
}

func TestSessionCleanupFixture(t *testing.T) {
	if os.Args[len(os.Args)-1] != "session-cleanup-fixture" {
		return
	}
	child := exec.Command("/bin/sh", "-c", `trap '' HUP; sleep 300 & child=$!; printf 'child:%d\n' "$child"; wait "$child"`)
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	child.Stdout, child.Stderr = os.Stdout, os.Stderr
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	os.Exit(7)
}

func sessionPIDAlive(pid int) bool {
	if syscall.Kill(pid, 0) == syscall.ESRCH {
		return false
	}
	if runtime.GOOS == "linux" {
		// PID 1 in a container may not reap orphan zombies; zombies can no longer execute or hold the terminal.
		stat, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
		if end := bytes.LastIndexByte(stat, ')'); err == nil && end >= 0 {
			fields := bytes.Fields(stat[end+1:])
			return len(fields) == 0 || string(fields[0]) != "Z"
		}
	}
	return true
}

func TestSessionCleanupFallback(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("this test simulates Darwin enumeration failure by disabling ps")
	}
	t.Setenv("PATH", t.TempDir())
	e := testSessionEngine(t)
	s := startTestSession(t, e, "/bin/sleep", "300")
	got := sessionTestResult(t, e, "session.close", map[string]string{"session_id": s.id})
	if got["closed"] != true || got["cleanup_incomplete"] != true || !errors.Is(s.closeTerminal(), errCleanupIncomplete) {
		t.Fatalf("degradation was not reported when process enumeration was missing: %v", got)
	}
	awaitSessionEnd(t, s)
	if sessionPIDAlive(s.term.Pid()) {
		t.Fatal("did not fall back to process group cleanup after enumeration failed")
	}
}

func TestProcStatSessionID(t *testing.T) {
	sid, err := procStatSessionID([]byte("42 (name with ) parens)) S 11 22 33 0"))
	if err != nil || sid != 33 {
		t.Fatalf("parse /proc stat = %d, %v", sid, err)
	}
}

func TestSessionQuota(t *testing.T) {
	e := testSessionEngine(t)
	oldest := startTestSession(t, e, "/bin/sh", "-c", "exit 0")
	awaitSessionEnd(t, oldest)
	retained := startTestSession(t, e, "/bin/sh", "-c", "exit 0")
	awaitSessionEnd(t, retained)
	for range maxSessions - 2 {
		startTestSession(t, e, "/bin/sleep", "300")
	}
	startTestSession(t, e, "/bin/sleep", "300")
	if _, err := e.sessions.get(oldest.id); err == nil {
		t.Fatal("the ninth session did not evict the oldest ended entry")
	}
	if _, err := e.sessions.get(retained.id); err != nil {
		t.Fatalf("a newer ended entry was evicted early: %v", err)
	}
	startTestSession(t, e, "/bin/sleep", "300")
	got := sessionTestRequest(e, "session.create", []byte(`{"command":"/bin/sleep","args":["300"]}`))
	if got.Error == nil || got.Error.Code != "SESSION_LIMIT" {
		t.Fatalf("creation was not rejected when running sessions were full: %#v", got)
	}
}

func TestSessionConcurrentQuota(t *testing.T) {
	e := testSessionEngine(t)
	e.sessions.limit = 2
	const attempts = 8
	start := make(chan struct{})
	results := make(chan error, attempts)
	for range attempts {
		go func() {
			<-start
			_, err := e.sessions.create(sessionCreateParams{Command: "/bin/sleep", Args: []string{"300"}})
			results <- err
		}()
	}
	close(start)
	var accepted int
	for range attempts {
		err := <-results
		if err == nil {
			accepted++
		} else if !isSessionError(err, "SESSION_LIMIT") {
			t.Errorf("concurrent create returned a non-quota error: %v", err)
		}
	}
	if accepted != 2 {
		t.Fatalf("concurrent creations accepted = %d, want 2", accepted)
	}
}

func TestSessionEmptyReadDoesNotRefreshIdle(t *testing.T) {
	e := testSessionEngine(t)
	s := startTestSession(t, e, "/bin/sh", "-c", `stty -echo; printf ready; exec /bin/cat`)
	awaitSessionCondition(t, "background output was not received", func() bool {
		data, _, _ := s.out.Read(0)
		return string(data) == "ready"
	})
	s.mu.Lock()
	created := s.created
	lastActive := s.lastActive
	s.mu.Unlock()
	if !lastActive.Equal(created) {
		t.Fatal("background output renewed the session")
	}
	offset := int64(5)
	start := time.Now()
	got := readResult(t, s, sessionReadParams{Offset: &offset, TimeoutMS: int64Pointer(50)})
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond || got["output"] != "" {
		t.Fatalf("empty read %s, result: %v", elapsed, got)
	}
	if n, err := s.write(""); n != 0 || err != nil {
		t.Fatalf("empty write = %d, %v", n, err)
	}
	s.mu.Lock()
	lastActive = s.lastActive
	s.mu.Unlock()
	if !lastActive.Equal(created) {
		t.Fatal("empty reads/writes renewed the session")
	}
	if got := readResult(t, s, sessionReadParams{MaxBytes: 5}); got["output"] != "ready" {
		t.Fatalf("unexpected output read: %v", got)
	}
	s.mu.Lock()
	lastActive = s.lastActive
	s.mu.Unlock()
	if !lastActive.After(created) {
		t.Fatal("successful read did not renew the session")
	}
}

func TestSessionPerSessionIdle(t *testing.T) {
	e := testSessionEngine(t)
	defaultSession := startTestSession(t, e, "/bin/cat")
	short := createTestSession(t, e, sessionCreateParams{Command: "/bin/cat", IdleTimeoutSeconds: intPointer(1)})
	disabled := createTestSession(t, e, sessionCreateParams{Command: "/bin/cat", IdleTimeoutSeconds: intPointer(0)})
	reading := startCursorRead(t, short, sessionReadParams{TimeoutMS: int64Pointer(10000)})
	e.sessions.reap(short.created.Add(time.Second))
	got := waitForRead(t, reading)
	if got.err != nil || got.result["running"] != false {
		t.Fatalf("idle reap did not wake the read: %v, %v", got.result, got.err)
	}
	if _, err := e.sessions.get(short.id); err == nil {
		t.Fatal("short idle timeout was not applied")
	}
	if _, err := e.sessions.get(defaultSession.id); err != nil {
		t.Fatalf("default idle timeout was overridden for other sessions: %v", err)
	}
	e.sessions.reap(disabled.created.Add(time.Hour))
	if _, err := e.sessions.get(defaultSession.id); err == nil {
		t.Fatal("session with default idle timeout was not reaped")
	}
	if _, err := e.sessions.get(disabled.id); err != nil {
		t.Fatalf("session with idle reaping disabled was removed: %v", err)
	}
}

func TestSessionRetentionRemoval(t *testing.T) {
	e := testSessionEngine(t)
	s := createTestSession(t, e, sessionCreateParams{
		Command: "/bin/sh", Args: []string{"-c", "printf done; exit 7"}, RetentionSeconds: intPointer(1),
	})
	awaitSessionEnd(t, s)
	if listed := e.sessions.list(); len(listed) != 1 {
		t.Fatalf("ended session was not retained: %v", listed)
	}
	s.mu.Lock()
	ended := s.ended
	s.mu.Unlock()
	e.sessions.reap(ended.Add(time.Second - time.Millisecond))
	if _, err := e.sessions.get(s.id); err != nil {
		t.Fatalf("read failed within the retention period: %v", err)
	}
	result := readResult(t, s, sessionReadParams{})
	if result["output"] != "done" || result["exit_code"] != 7 {
		t.Fatalf("unexpected retained output: %v", result)
	}
	e.sessions.reap(ended.Add(time.Second))
	if _, err := e.sessions.get(s.id); err == nil {
		t.Fatal("session was not removed after the retention period ended")
	}
}

func TestSessionZeroRetentionRemovesAfterDrain(t *testing.T) {
	e := testSessionEngine(t)
	s := createReadySession(t, e, `IFS= read -r line; printf tail; exit 7`, sessionCreateParams{RetentionSeconds: intPointer(0)})
	reading := startCursorRead(t, s, sessionReadParams{TimeoutMS: int64Pointer(10000), SettleMS: 5000})
	if _, err := s.write("exit\n"); err != nil {
		t.Fatal(err)
	}
	awaitSessionEnd(t, s)
	if _, err := e.sessions.get(s.id); err == nil {
		t.Fatal("session was retained after exit with retention disabled")
	}
	got := waitForRead(t, reading)
	if got.err != nil || got.result["output"] != "tail" || got.result["running"] != false || got.result["exit_code"] != 7 {
		t.Fatalf("blocked read did not see the final output and exit status: %v, %v", got.result, got.err)
	}
}

type sessionCloseTerminal struct {
	terminal
	closed bool
}

func (t *sessionCloseTerminal) Close() error {
	t.closed = true
	return nil
}

func TestSessionCloseTimeoutRemovesSession(t *testing.T) {
	e := testSessionEngine(t)
	term := &sessionCloseTerminal{}
	s := &Session{
		id: "timeout", instance: e.id, term: term, created: time.Now(), lastActive: time.Now(),
		exitCode: -1, out: output{limit: defaultSessionOutput}, changed: make(chan struct{}), done: make(chan struct{}),
	}
	e.sessions.mu.Lock()
	e.sessions.sessions[s.id] = s
	e.sessions.mu.Unlock()
	reading := make(chan readOutcome, 1)
	go func() {
		result, err := s.read(sessionReadParams{SessionID: s.id, Offset: int64Pointer(0), TimeoutMS: int64Pointer(10000)})
		reading <- readOutcome{result: result, err: err}
	}()
	start := time.Now()
	closed := sessionTestResult(t, e, "session.close", map[string]string{"session_id": s.id})
	if elapsed := time.Since(start); elapsed < closeSessionTimeout || closed["closed"] != true || closed["cleanup_incomplete"] != true {
		t.Fatalf("close timeout %s, result: %v", elapsed, closed)
	}
	if !term.closed {
		t.Fatal("close timeout did not close the terminal")
	}
	select {
	case got := <-reading:
		if got.err != nil || got.result["running"] != false || got.result["output"] != "" {
			t.Fatalf("close did not end the blocked read: %v, %v", got.result, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("close did not wake the blocked read before its own timeout")
	}
	if _, err := e.sessions.get(s.id); err == nil {
		t.Fatal("session was not removed after the close timeout")
	}
}

func TestSessionList(t *testing.T) {
	e := testSessionEngine(t)
	cwd := t.TempDir()
	args := []string{"-c", "printf done; exit 7"}
	ended := createTestSession(t, e, sessionCreateParams{Command: "/bin/sh", Args: args, Cwd: cwd, Cols: intPointer(81), Rows: intPointer(25)})
	awaitSessionEnd(t, ended)
	running := startTestSession(t, e, "/bin/cat")
	listed := sessionTestResult(t, e, "session.list", struct{}{})
	sessions := listed["sessions"].([]map[string]any)
	if listed["count"] != 2 || len(sessions) != 2 {
		t.Fatalf("unexpected session list: %v", listed)
	}
	first := sessions[0]
	if first["session_id"] != ended.id || first["running"] != false || first["exit_code"] != 7 || first["buffered_bytes"] != 4 {
		t.Fatalf("exited session should appear first with its buffered output: %v", first)
	}
	if first["command"] != "/bin/sh" || !slices.Equal(first["args"].([]string), args) || first["cwd"] != cwd || first["cols"] != 81 || first["rows"] != 25 {
		t.Fatalf("unexpected session metadata: %v", first)
	}
	second := sessions[1]
	if second["session_id"] != running.id || second["running"] != true || second["exit_code"] != -1 || second["buffered_bytes"] != 0 {
		t.Fatalf("unexpected running session: %v", second)
	}
	for _, session := range sessions {
		for _, key := range []string{"created_at", "last_active"} {
			if _, err := time.Parse(time.RFC3339, session[key].(string)); err != nil {
				t.Fatalf("invalid timestamp for %s: %v", key, err)
			}
		}
	}
}

type sessionTestErrorTerminal struct {
	terminal
}

func (sessionTestErrorTerminal) Write([]byte) (int, error) { return 2, os.ErrDeadlineExceeded }

func (sessionTestErrorTerminal) Close() error { return errors.New("close failed") }

func TestSessionWriteErrorData(t *testing.T) {
	e := testSessionEngine(t)
	now := time.Now()
	e.sessions.mu.Lock()
	e.sessions.sessions["test"] = &Session{
		id: "test", instance: e.id, term: sessionTestErrorTerminal{}, created: now, lastActive: now,
		exitCode: -1, changed: make(chan struct{}), done: make(chan struct{}),
	}
	e.sessions.mu.Unlock()
	for _, test := range []struct {
		params, code string
		written      int
	}{
		{`{"session_id":"test","input":"abc"}`, "SESSION_WRITE_TIMEOUT", 2},
		{`{"session_id":"missing","input":"abc"}`, "SESSION_NOT_FOUND", 0},
		{`{"session_id":"test","input":123}`, "REQUEST_FAILED", 0},
	} {
		got := sessionTestRequest(e, "session.write", []byte(test.params)).Error
		if got == nil || got.Code != test.code || got.Data["bytes_written"] != test.written {
			t.Fatalf("protocol error did not preserve the byte count: %#v", got)
		}
	}
	got := sessionTestRequest(e, "session.close", []byte(`{"session_id":"test"}`)).Error
	if got == nil || got.Code != "SESSION_CLEANUP_INCOMPLETE" || got.Data["cleanup_incomplete"] != true {
		t.Fatalf("terminal close error did not preserve cleanup state: %#v", got)
	}
}

func TestMergeEnvironment(t *testing.T) {
	t.Setenv("TERM", "")
	if err := os.Unsetenv("TERM"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("REMOTE_MCP_TEST_INHERITED", "inherited")
	merged := mergedEnvironment(map[string]string{"REMOTE_MCP_TEST_OVERRIDE": "child"})
	if !slices.IsSorted(merged) {
		t.Fatal("merged environment is not sorted")
	}
	for _, want := range []string{"TERM=xterm-256color", "REMOTE_MCP_TEST_OVERRIDE=child", "REMOTE_MCP_TEST_INHERITED=inherited"} {
		if !slices.Contains(merged, want) {
			t.Fatalf("merged environment is missing %q: %v", want, merged)
		}
	}
	if got := mergeEnvironment([]string{"A=1", "B=2"}, map[string]string{"A": "3"}, false); !slices.Equal(got, []string{"A=3", "B=2", "TERM=xterm-256color"}) {
		t.Fatalf("environment override = %v", got)
	}
	folded := mergeEnvironment([]string{"Path=C:\\one", "TERM=vt100"}, map[string]string{"PATH": "C:\\two"}, true)
	if !slices.Contains(folded, "PATH=C:\\two") || !slices.Contains(folded, "TERM=vt100") {
		t.Fatalf("case-insensitive override failed: %v", folded)
	}
	for _, entry := range folded {
		if strings.EqualFold(strings.SplitN(entry, "=", 2)[0], "PATH") && !strings.HasPrefix(entry, "PATH=") {
			t.Fatalf("duplicate PATH key: %v", folded)
		}
	}
}

func TestEnvironmentBlock(t *testing.T) {
	block := environmentBlock([]string{"A=B", "C=D"})
	want := []uint16{'A', '=', 'B', 0, 'C', '=', 'D', 0, 0}
	if !slices.Equal(block, want) {
		t.Fatalf("environment block = %v, want %v", block, want)
	}
	if empty := environmentBlock(nil); !slices.Equal(empty, []uint16{0, 0}) {
		t.Fatalf("empty environment block = %v", empty)
	}
	encoded := environmentBlock([]string{"\u03bb=1"})
	if !slices.Equal(encoded, []uint16{0x03bb, '=', '1', 0, 0}) {
		t.Fatalf("unicode environment block = %v", encoded)
	}
}

func TestResolveWindowsCommand(t *testing.T) {
	first, cwd := t.TempDir(), t.TempDir()
	script := filepath.Join(cwd, "tool.CMD")
	if err := os.WriteFile(script, []byte("x"), 0o700); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"Path": first + ";.", "PATHEXT": ".CMD"}
	if got := resolveWindowsCommand("tool", cwd, env); got != script {
		t.Fatalf("resolveWindowsCommand = %q, want %q", got, script)
	}
	program := filepath.Join(cwd, "program.EXE")
	if err := os.WriteFile(program, []byte("x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if got := resolveWindowsCommand("program", cwd, map[string]string{"PATH": "."}); got != program {
		t.Fatalf("default PATHEXT did not resolve %q: %q", program, got)
	}
	if got := resolveWindowsCommand("program.EXE", cwd, map[string]string{"PATH": "."}); got != program {
		t.Fatalf("command with an extension was not resolved: %q", got)
	}
	if got := resolveWindowsCommand("tool", cwd, nil); got != "tool" {
		t.Fatalf("command without a PATH override should be unchanged: %q", got)
	}
	if got := resolveWindowsCommand(filepath.Join(cwd, "tool.CMD"), cwd, env); got != filepath.Join(cwd, "tool.CMD") {
		t.Fatalf("command with a separator should be unchanged: %q", got)
	}
}
