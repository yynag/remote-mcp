package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"
	"remote-mcp/internal/protocol"
)

func TestMCPSessionTools(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := newSessionToolTestServer(t, ctx, func(request wireMessage) protocol.Message {
		return protocol.Message{Result: request}
	})
	for _, tc := range []struct {
		name, tool, arguments, params string
	}{
		{"create defaults", "session_create", `{"instance_id":"remote","command":"demo"}`, `{"command":"demo"}`},
		{"create options", "session_create", `{"instance_id":"remote","command":"demo","args":["--flag","two words"],"cwd":"work","cols":100,"rows":30,"env":{"LANG":"C"},"retention_seconds":60,"output_limit_bytes":4096}`, `{"args":["--flag","two words"],"cols":100,"command":"demo","cwd":"work","env":{"LANG":"C"},"output_limit_bytes":4096,"retention_seconds":60,"rows":30}`},
		{"create zero timeouts", "session_create", `{"instance_id":"remote","command":"demo","idle_timeout_seconds":0,"retention_seconds":0}`, `{"command":"demo","idle_timeout_seconds":0,"retention_seconds":0}`},
		{"create terminal bounds", "session_create", `{"instance_id":"remote","command":"demo","cols":1,"rows":65535}`, `{"cols":1,"command":"demo","rows":65535}`},
		{"write", "session_write", `{"instance_id":"remote","session_id":"s","input":"hello\n"}`, `{"input":"hello\n","session_id":"s"}`},
		{"read defaults", "session_read", `{"instance_id":"remote","session_id":"s"}`, `{"max_bytes":65536,"session_id":"s","settle_ms":0,"since_last":false,"strip_ansi":false,"timeout_ms":0}`},
		{"read maximums", "session_read", `{"instance_id":"remote","session_id":"s","offset":4,"max_bytes":1048576,"timeout_ms":60000,"settle_ms":5000,"strip_ansi":true}`, `{"max_bytes":1048576,"offset":4,"session_id":"s","settle_ms":5000,"since_last":false,"strip_ansi":true,"timeout_ms":60000}`},
		{"read options", "session_read", `{"instance_id":"remote","session_id":"s","max_bytes":256,"timeout_ms":500,"settle_ms":100,"since_last":true}`, `{"max_bytes":256,"session_id":"s","settle_ms":100,"since_last":true,"strip_ansi":false,"timeout_ms":500}`},
		{"read explicit zero offset", "session_read", `{"instance_id":"remote","session_id":"s","offset":0,"since_last":true}`, `{"max_bytes":65536,"offset":0,"session_id":"s","settle_ms":0,"since_last":true,"strip_ansi":false,"timeout_ms":0}`},
		{"close", "session_close", `{"instance_id":"remote","session_id":"s"}`, `{"session_id":"s"}`},
		{"list", "session_list", `{"instance_id":"remote"}`, `{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, text := invokeSessionTestTool(t, ctx, server, tc.tool, tc.arguments)
			if result.IsError {
				t.Fatalf("%s: %s", tc.tool, text)
			}
			var sent wireMessage
			if err := json.Unmarshal([]byte(text), &sent); err != nil {
				t.Fatal(err)
			}
			wantMethod := strings.Replace(tc.tool, "_", ".", 1)
			if sent.Instance != "remote" || sent.Method != wantMethod {
				t.Fatalf("got %s on %s, want %s on remote", sent.Method, sent.Instance, wantMethod)
			}
			var params bytes.Buffer
			if err := json.Compact(&params, sent.Params); err != nil {
				t.Fatal(err)
			}
			if params.String() != tc.params {
				t.Fatalf("params = %s, want %s", &params, tc.params)
			}
		})
	}
	for _, tc := range []struct {
		name, tool, arguments string
	}{
		{"create args type", "session_create", `{"instance_id":"remote","command":"demo","args":[1]}`},
		{"create cols below range", "session_create", `{"instance_id":"remote","command":"demo","cols":0}`},
		{"create cols above range", "session_create", `{"instance_id":"remote","command":"demo","cols":65536}`},
		{"create rows below range", "session_create", `{"instance_id":"remote","command":"demo","rows":0}`},
		{"create rows above range", "session_create", `{"instance_id":"remote","command":"demo","rows":65536}`},
		{"create env value type", "session_create", `{"instance_id":"remote","command":"demo","env":{"LANG":1}}`},
		{"create idle timeout above range", "session_create", `{"instance_id":"remote","command":"demo","idle_timeout_seconds":604801}`},
		{"create retention below range", "session_create", `{"instance_id":"remote","command":"demo","retention_seconds":-1}`},
		{"create output limit below range", "session_create", `{"instance_id":"remote","command":"demo","output_limit_bytes":4095}`},
		{"create output limit above range", "session_create", `{"instance_id":"remote","command":"demo","output_limit_bytes":16777217}`},
		{"write missing input", "session_write", `{"instance_id":"remote","session_id":"s"}`},
		{"read strip ansi type", "session_read", `{"instance_id":"remote","session_id":"s","strip_ansi":1}`},
		{"read max bytes below range", "session_read", `{"instance_id":"remote","session_id":"s","max_bytes":0}`},
		{"read max bytes above range", "session_read", `{"instance_id":"remote","session_id":"s","max_bytes":1048577}`},
		{"read timeout above range", "session_read", `{"instance_id":"remote","session_id":"s","timeout_ms":60001}`},
		{"read settle above range", "session_read", `{"instance_id":"remote","session_id":"s","settle_ms":5001}`},
		{"read negative offset", "session_read", `{"instance_id":"remote","session_id":"s","offset":-1}`},
		{"close missing session", "session_close", `{"instance_id":"remote"}`},
		{"list extra field", "session_list", `{"instance_id":"remote","extra":true}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, text := invokeSessionTestTool(t, ctx, server, tc.tool, tc.arguments)
			if !result.IsError || !strings.Contains(text, "input schema validation failed") {
				t.Fatalf("expected schema rejection, got %s", text)
			}
		})
	}
}

func TestMCPSessionSchemaBounds(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := newSessionToolTestServer(t, ctx, func(request wireMessage) protocol.Message {
		return protocol.Message{Result: request}
	})
	for _, tc := range []struct {
		name, tool, arguments string
	}{
		{"read max bytes minimum", "session_read", `{"instance_id":"remote","session_id":"s","max_bytes":1}`},
		{"read max bytes maximum", "session_read", `{"instance_id":"remote","session_id":"s","max_bytes":1048576}`},
		{"read timeout maximum", "session_read", `{"instance_id":"remote","session_id":"s","timeout_ms":60000}`},
		{"read settle maximum", "session_read", `{"instance_id":"remote","session_id":"s","settle_ms":5000}`},
		{"create cols maximum", "session_create", `{"instance_id":"remote","command":"demo","cols":65535}`},
		{"create rows minimum", "session_create", `{"instance_id":"remote","command":"demo","rows":1}`},
		{"create idle timeout maximum", "session_create", `{"instance_id":"remote","command":"demo","idle_timeout_seconds":604800}`},
		{"create retention maximum", "session_create", `{"instance_id":"remote","command":"demo","retention_seconds":604800}`},
		{"create output limit minimum", "session_create", `{"instance_id":"remote","command":"demo","output_limit_bytes":4096}`},
		{"create output limit maximum", "session_create", `{"instance_id":"remote","command":"demo","output_limit_bytes":16777216}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, text := invokeSessionTestTool(t, ctx, server, tc.tool, tc.arguments)
			if result.IsError {
				t.Fatalf("%s rejected legal arguments: %s", tc.tool, text)
			}
		})
	}
}

func TestRequestForToolOptionalFields(t *testing.T) {
	cols, rows, idle, retention, limit := 100, 30, 0, 60, 4096
	zero := int64(0)
	for _, tc := range []struct {
		name, tool, params string
		args               toolArguments
	}{
		{"create minimal", "session_create", `{"command":"demo"}`, toolArguments{Command: "demo"}},
		{"create explicit options", "session_create", `{"cols":100,"command":"demo","env":{"LANG":"C"},"idle_timeout_seconds":0,"output_limit_bytes":4096,"retention_seconds":60,"rows":30}`, toolArguments{Command: "demo", Cols: &cols, Rows: &rows, Env: map[string]string{"LANG": "C"}, IdleTimeoutSeconds: &idle, RetentionSeconds: &retention, OutputLimitBytes: &limit}},
		{"read without offset", "session_read", `{"max_bytes":65536,"session_id":"s","settle_ms":0,"since_last":false,"strip_ansi":false,"timeout_ms":0}`, toolArguments{SessionID: "s", MaxBytes: 65536}},
		{"read explicit zero offset", "session_read", `{"max_bytes":65536,"offset":0,"session_id":"s","settle_ms":0,"since_last":false,"strip_ansi":false,"timeout_ms":0}`, toolArguments{SessionID: "s", Offset: &zero, MaxBytes: 65536}},
	} {
		method, params, err := requestForTool(tc.tool, tc.args)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		wantMethod := strings.Replace(tc.tool, "_", ".", 1)
		if method != wantMethod {
			t.Fatalf("%s: method = %s, want %s", tc.name, method, wantMethod)
		}
		encoded, err := json.Marshal(params)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if string(encoded) != tc.params {
			t.Fatalf("%s: params = %s, want %s", tc.name, encoded, tc.params)
		}
	}
}

func TestJobOutputOffsets(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := newSessionToolTestServer(t, ctx, func(request wireMessage) protocol.Message {
		return protocol.Message{Result: request}
	})
	for _, tc := range []struct {
		name, arguments, params string
	}{
		{"default offset", `{"instance_id":"remote","job_id":"j"}`, `{"job_id":"j","stderr_offset":0,"stdout_offset":0}`},
		{"explicit zero offset", `{"instance_id":"remote","job_id":"j","offset":0}`, `{"job_id":"j","stderr_offset":0,"stdout_offset":0}`},
		{"shared offset", `{"instance_id":"remote","job_id":"j","offset":5}`, `{"job_id":"j","stderr_offset":5,"stdout_offset":5}`},
		{"stream override", `{"instance_id":"remote","job_id":"j","offset":5,"stdout_offset":6}`, `{"job_id":"j","stderr_offset":5,"stdout_offset":6}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, text := invokeSessionTestTool(t, ctx, server, "job_output", tc.arguments)
			if result.IsError {
				t.Fatalf("job_output: %s", text)
			}
			var sent wireMessage
			if err := json.Unmarshal([]byte(text), &sent); err != nil {
				t.Fatal(err)
			}
			if sent.Method != "job.output" {
				t.Fatalf("method = %s, want job.output", sent.Method)
			}
			var params bytes.Buffer
			if err := json.Compact(&params, sent.Params); err != nil {
				t.Fatal(err)
			}
			if params.String() != tc.params {
				t.Fatalf("params = %s, want %s", &params, tc.params)
			}
		})
	}
}

func TestMCPSessionErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := newSessionToolTestServer(t, ctx, func(request wireMessage) protocol.Message {
		switch request.Method {
		case "session.close":
			return protocol.Message{Error: &protocol.Error{Code: "SESSION_NOT_FOUND", Message: "closed"}}
		case "session.write":
			return protocol.Message{Error: &protocol.Error{Code: "SESSION_WRITE_TIMEOUT", Message: "timeout", Data: map[string]any{"bytes_written": 2}}}
		default:
			return protocol.Message{Error: &protocol.Error{Code: "METHOD_NOT_FOUND", Message: "unsupported"}}
		}
	})
	for _, tc := range []struct {
		tool, arguments, want string
	}{
		{"session_list", `{"instance_id":"remote"}`, "this instance does not support interactive sessions; upgrade the server"},
		{"session_close", `{"instance_id":"remote","session_id":"s"}`, "SESSION_NOT_FOUND: closed"},
		{"exec_run", `{"instance_id":"remote","command":"demo"}`, "METHOD_NOT_FOUND: unsupported"},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			result, text := invokeSessionTestTool(t, ctx, server, tc.tool, tc.arguments)
			if !result.IsError || text != tc.want {
				t.Fatalf("got %q, IsError=%v; want error %q", text, result.IsError, tc.want)
			}
		})
	}
	t.Run("partial write", func(t *testing.T) {
		result, text := invokeSessionTestTool(t, ctx, server, "session_write", `{"instance_id":"remote","session_id":"s","input":"hello"}`)
		var failure protocol.Error
		if err := json.Unmarshal([]byte(text), &failure); err != nil {
			t.Fatalf("decode partial-write error %q: %v", text, err)
		}
		if !result.IsError || failure.Code != "SESSION_WRITE_TIMEOUT" || failure.Data["bytes_written"] != float64(2) {
			t.Fatalf("expected partial-write error with 2 bytes written, got %s", text)
		}
	})
}

func TestSessionRequestBudget(t *testing.T) {
	for _, tc := range []struct {
		method, params string
		want           time.Duration
	}{
		{"session.read", `{}`, 30 * time.Second},
		{"session.read", `{"timeout_ms":2000}`, 30 * time.Second},
		{"session.read", `{"timeout_ms":15000}`, 30 * time.Second},
		{"session.read", `{"timeout_ms":15001}`, 30*time.Second + time.Millisecond},
		{"session.read", `{"timeout_ms":60000}`, 75 * time.Second},
		{"session.list", `{}`, 30 * time.Second},
		{"exec.run", `{}`, 45 * time.Second},
		{"exec.run", `{"timeout_ms":1000}`, 16 * time.Second},
	} {
		if got := requestBudget(tc.method, json.RawMessage(tc.params)); got != tc.want {
			t.Errorf("requestBudget(%s, %s) = %s, want %s", tc.method, tc.params, got, tc.want)
		}
	}
}

func TestMCPServerInitialize(t *testing.T) {
	bridge := NewBridge(Options{})
	t.Cleanup(bridge.Close)
	server := NewMCPServer(bridge)
	initialize := []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`)
	response := server.HandleMessage(t.Context(), initialize)
	init, ok := response.(mcp.JSONRPCResponse)
	if !ok {
		t.Fatalf("initialize failed: %+v", response)
	}
	result, ok := init.Result.(mcp.InitializeResult)
	if !ok || result.Instructions != serverInstructions || result.ServerInfo.Version != "1.1.0" {
		t.Fatalf("unexpected initialize response: %+v", response)
	}
}

func TestSessionReadClamp(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	bridge := newTestBridge(t, ctx, func(request wireMessage) protocol.Message {
		return protocol.Message{Result: request}
	})
	for _, tc := range []struct {
		name, params string
		arguments    map[string]any
	}{
		{"defaults", `{"max_bytes":65536,"session_id":"s","settle_ms":0,"since_last":false,"strip_ansi":false,"timeout_ms":0}`, map[string]any{"instance_id": "remote", "session_id": "s"}},
		{"upper bounds", `{"max_bytes":1048576,"offset":4,"session_id":"s","settle_ms":5000,"since_last":false,"strip_ansi":false,"timeout_ms":60000}`, map[string]any{"instance_id": "remote", "session_id": "s", "offset": 4, "max_bytes": 1048577, "timeout_ms": 60001, "settle_ms": 5001}},
		{"lower bounds", `{"max_bytes":65536,"session_id":"s","settle_ms":0,"since_last":false,"strip_ansi":false,"timeout_ms":0}`, map[string]any{"instance_id": "remote", "session_id": "s", "max_bytes": -1, "timeout_ms": -5, "settle_ms": -3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := runTool(ctx, bridge, "session_read", tc.arguments)
			if err != nil {
				t.Fatal(err)
			}
			message, ok := result.(map[string]any)
			if !ok {
				t.Fatalf("unexpected result: %#v", result)
			}
			params, ok := message["params"].(map[string]any)
			if !ok {
				t.Fatalf("unexpected request params: %#v", message)
			}
			encoded, err := json.Marshal(params)
			if err != nil {
				t.Fatal(err)
			}
			if string(encoded) != tc.params {
				t.Fatalf("params = %s, want %s", encoded, tc.params)
			}
		})
	}
}

func newTestBridge(t *testing.T, ctx context.Context, respond func(wireMessage) protocol.Message) *Bridge {
	t.Helper()
	upgrader := websocket.Upgrader{}
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		socket, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer socket.Close()
		if err = socket.WriteJSON(wireMessage{Type: "hello", Instance: "remote"}); err != nil {
			return
		}
		for {
			var request wireMessage
			if err = socket.ReadJSON(&request); err != nil {
				return
			}
			reply := respond(request)
			reply.Type, reply.ClientID, reply.RequestID = "response", request.ClientID, request.RequestID
			if err = socket.WriteJSON(reply); err != nil {
				return
			}
		}
	}))
	t.Cleanup(remote.Close)
	return startTestBridge(t, ctx, "ws"+strings.TrimPrefix(remote.URL, "http"))
}

func newSessionToolTestServer(t *testing.T, ctx context.Context, respond func(wireMessage) protocol.Message) *mcpserver.MCPServer {
	t.Helper()
	return NewMCPServer(newTestBridge(t, ctx, respond))
}

func invokeSessionTestTool(t *testing.T, ctx context.Context, server *mcpserver.MCPServer, name, arguments string) (*mcp.CallToolResult, string) {
	t.Helper()
	message, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": mcp.CallToolParams{Name: name, Arguments: json.RawMessage(arguments)},
	})
	if err != nil {
		t.Fatal(err)
	}
	response := server.HandleMessage(ctx, message)
	value, ok := response.(mcp.JSONRPCResponse)
	if !ok {
		t.Fatalf("unexpected response: %#v", response)
	}
	result, ok := value.Result.(*mcp.CallToolResult)
	if !ok || len(result.Content) != 1 {
		t.Fatalf("unexpected result: %#v", value.Result)
	}
	text, ok := result.Content[0].(mcp.TextContent)
	if !ok {
		t.Fatalf("unexpected content: %#v", result.Content)
	}
	return result, text.Text
}
