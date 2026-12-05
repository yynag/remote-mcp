package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"
	"remote-mcp/internal/protocol"
)

const (
	sessionReadDefaultBytes = 64 * 1024
	sessionReadMaxBytes     = 1024 * 1024
	sessionReadMaxTimeoutMS = 60_000
	sessionReadMaxSettleMS  = 5_000
)

var version = "1.1.0"

const serverInstructions = "remote-mcp connects to remote instances. Use exec_run for one-off commands. " +
	"Interactive PTY sessions preserve process state; reuse running sessions, keep the number small, " +
	"and close sessions you no longer need. Session output is read incrementally by byte offset."

type toolArguments struct {
	InstanceID   string `json:"instance_id"`
	Command      string `json:"command"`
	Cwd          string `json:"cwd"`
	TimeoutMS    int64  `json:"timeout_ms"`
	JobID        string `json:"job_id"`
	Offset       *int64 `json:"offset"`
	StdoutOffset *int64 `json:"stdout_offset"`
	StderrOffset *int64 `json:"stderr_offset"`
	Path         string `json:"path"`
	SHA256       bool   `json:"sha256"`
	LocalPath    string `json:"local_path"`
	RemotePath   string `json:"remote_path"`
	TransferID   string `json:"transfer_id"`
	Overwrite    bool   `json:"overwrite"`
	ChunkSize    int64  `json:"chunk_size"`
	Concurrency  int    `json:"concurrency"`

	Args               []string          `json:"args"`
	Input              string            `json:"input"`
	SessionID          string            `json:"session_id"`
	Cols               *int              `json:"cols"`
	Rows               *int              `json:"rows"`
	Env                map[string]string `json:"env"`
	IdleTimeoutSeconds *int              `json:"idle_timeout_seconds"`
	RetentionSeconds   *int              `json:"retention_seconds"`
	OutputLimitBytes   *int              `json:"output_limit_bytes"`
	MaxBytes           int               `json:"max_bytes"`
	SettleMS           int64             `json:"settle_ms"`
	SinceLast          bool              `json:"since_last"`
	StripANSI          bool              `json:"strip_ansi"`
}

type toolDefinition struct {
	name        string
	description string
	schema      string
}

// toolDefinitions prompts must be in English and follow prompt economy.
var toolDefinitions = []toolDefinition{
	{"instance_list", "List instance IDs with online status. The usage guide body is not included.", `{"type":"object","properties":{},"additionalProperties":false}`},
	{"instance_get", "Read the usage guide of an instance on demand. Call it before running remote commands to confirm the target OS, shell and workspace.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1}},"required":["instance_id"],"additionalProperties":false}`},
	{"exec_run", "Run a command on the remote instance. The command is parsed as-is by the remote platform shell (/bin/sh on Unix, powershell.exe on Windows), not translated between shells. Call instance_get first to confirm the target shell. Use correct quoting for short commands. For complex multiline scripts, prefer writing a local script, confirming a trusted remote destination, uploading it with file_upload, then explicitly invoking an installed interpreter. Do not concatenate unvalidated arguments into a shell command string. Default timeout is 30 seconds.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"command":{"type":"string","minLength":1},"cwd":{"type":"string"},"timeout_ms":{"type":"integer","minimum":0,"maximum":31536000000}},"required":["instance_id","command"],"additionalProperties":false}`},
	{"job_start", "Start a background command and return its job ID. The command is parsed as-is by the remote platform shell (/bin/sh on Unix, powershell.exe on Windows), not translated between shells. Call instance_get first to confirm the target shell. Use correct quoting for short commands. For complex multiline scripts, prefer writing a local script, confirming a trusted remote destination, uploading it with file_upload, then explicitly invoking an installed interpreter. Do not concatenate unvalidated arguments into a shell command string. Default timeout is 30 seconds.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"command":{"type":"string","minLength":1},"cwd":{"type":"string"},"timeout_ms":{"type":"integer","minimum":0,"maximum":31536000000}},"required":["instance_id","command"],"additionalProperties":false}`},
	{"job_status", "Get the status of a job.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"job_id":{"type":"string","minLength":1}},"required":["instance_id","job_id"],"additionalProperties":false}`},
	{"job_output", "Read stdout and stderr from the specified byte offsets. If only offset is provided, it is used for both streams; stream-specific offsets override it.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"job_id":{"type":"string","minLength":1},"offset":{"type":"integer","minimum":0},"stdout_offset":{"type":"integer","minimum":0},"stderr_offset":{"type":"integer","minimum":0}},"required":["instance_id","job_id"],"additionalProperties":false}`},
	{"job_cancel", "Request graceful job termination. The server escalates to forced termination if the job does not exit.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"job_id":{"type":"string","minLength":1}},"required":["instance_id","job_id"],"additionalProperties":false}`},
	{"job_kill", "Forcefully terminate the job process.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"job_id":{"type":"string","minLength":1}},"required":["instance_id","job_id"],"additionalProperties":false}`},
	{"session_create", "Start a program with separate arguments in a remote PTY. Use exec_run for one-off commands; reuse running sessions and close sessions you no longer need.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"command":{"type":"string","minLength":1},"args":{"type":"array","items":{"type":"string"}},"cwd":{"type":"string"},"cols":{"type":"integer","minimum":1,"maximum":65535,"default":120},"rows":{"type":"integer","minimum":1,"maximum":65535,"default":40},"env":{"type":"object","additionalProperties":{"type":"string"}},"idle_timeout_seconds":{"type":"integer","minimum":0,"maximum":604800,"default":1800,"description":"Set to 0 to disable idle reaping."},"retention_seconds":{"type":"integer","minimum":0,"maximum":604800,"default":600,"description":"Set to 0 to remove the session as soon as its final output has been drained."},"output_limit_bytes":{"type":"integer","minimum":4096,"maximum":16777216,"default":1048576}},"required":["instance_id","command"],"additionalProperties":false}`},
	{"session_write", "Write input to a remote PTY. Append \\n on Unix or \\r on Windows to submit a command. Close sessions you no longer need.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"session_id":{"type":"string","minLength":1},"input":{"type":"string"}},"required":["instance_id","session_id","input"],"additionalProperties":false}`},
	{"session_read", "Read PTY output incrementally by byte offset; resume at next_offset. pending_bytes counts buffered bytes after next_offset. timeout_ms waits for new output; settle_ms returns after that much output silence. Enable strip_ansi only as needed.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"session_id":{"type":"string","minLength":1},"offset":{"type":"integer","minimum":0,"description":"Absolute byte offset; takes precedence over since_last and does not move the cursor."},"max_bytes":{"type":"integer","minimum":1,"maximum":1048576,"default":65536},"timeout_ms":{"type":"integer","minimum":0,"maximum":60000,"default":0,"description":"Set to 0 to read immediately."},"settle_ms":{"type":"integer","minimum":0,"maximum":5000,"default":0,"description":"When waiting, return after this much output silence within timeout_ms."},"since_last":{"type":"boolean","default":false,"description":"Continue from the session's shared cursor instead of byte 0."},"strip_ansi":{"type":"boolean","default":false}},"required":["instance_id","session_id"],"additionalProperties":false}`},
	{"session_close", "Close a remote PTY session and attempt to terminate its process tree.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"session_id":{"type":"string","minLength":1}},"required":["instance_id","session_id"],"additionalProperties":false}`},
	{"session_list", "List PTY sessions on the instance, including running sessions and recently exited sessions still within their retention period.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1}},"required":["instance_id"],"additionalProperties":false}`},
	{"file_stat", "Get remote file metadata, optionally including its SHA-256 hash.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"path":{"type":"string","minLength":1},"sha256":{"type":"boolean"}},"required":["instance_id","path"],"additionalProperties":false}`},
	{"file_list", "List the contents of a remote directory.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"path":{"type":"string","minLength":1}},"required":["instance_id","path"],"additionalProperties":false}`},
	{"file_upload", "Upload a file in 5 MiB chunks with up to four concurrent transfers. Confirm the remote destination is trusted before uploading.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"local_path":{"type":"string","minLength":1},"remote_path":{"type":"string","minLength":1},"transfer_id":{"type":"string"},"overwrite":{"type":"boolean"},"chunk_size":{"type":"integer","const":5242880,"default":5242880},"concurrency":{"type":"integer","const":4,"default":4}},"required":["instance_id","local_path","remote_path"],"additionalProperties":false}`},
	{"file_download", "Download a file in 5 MiB chunks with up to four concurrent transfers.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"local_path":{"type":"string","minLength":1},"remote_path":{"type":"string","minLength":1},"transfer_id":{"type":"string"},"overwrite":{"type":"boolean"},"chunk_size":{"type":"integer","const":5242880,"default":5242880},"concurrency":{"type":"integer","const":4,"default":4}},"required":["instance_id","local_path","remote_path"],"additionalProperties":false}`},
	{"transfer_status", "Get file transfer status and completed chunks.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"transfer_id":{"type":"string","minLength":1}},"required":["instance_id","transfer_id"],"additionalProperties":false}`},
	{"transfer_cancel", "Cancel a file transfer and clean up uncommitted temporary data.", `{"type":"object","properties":{"instance_id":{"type":"string","minLength":1},"transfer_id":{"type":"string","minLength":1}},"required":["instance_id","transfer_id"],"additionalProperties":false}`},
}

// NewMCPServer registers the full set of MCP tools provided by the project.
func NewMCPServer(bridge *Bridge) *mcpserver.MCPServer {
	server := mcpserver.NewMCPServer("remote-mcp", version,
		mcpserver.WithRecovery(),
		mcpserver.WithInputSchemaValidation(),
		mcpserver.WithInstructions(serverInstructions),
	)
	for _, definition := range toolDefinitions {
		tool := mcp.NewToolWithRawSchema(definition.name, definition.description, json.RawMessage(definition.schema))
		name := definition.name
		server.AddTool(tool, func(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			result, err := runTool(ctx, bridge, name, request.GetArguments())
			if err != nil {
				if remoteErr, ok := err.(*protocol.Error); name == "session_write" && ok && len(remoteErr.Data) != 0 {
					failure := mcp.NewToolResultStructuredOnly(remoteErr)
					failure.IsError = true
					return failure, nil
				}
				return mcp.NewToolResultError(err.Error()), nil
			}
			encoded, err := json.MarshalIndent(result, "", "  ")
			if err != nil {
				return mcp.NewToolResultError(fmt.Sprintf("failed to encode tool result: %v", err)), nil
			}
			return mcp.NewToolResultText(string(encoded)), nil
		})
	}
	return server
}

func runTool(ctx context.Context, bridge *Bridge, name string, input map[string]any) (any, error) {
	args := toolArguments{}
	encoded, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(encoded, &args); err != nil {
		return nil, fmt.Errorf("invalid argument format: %w", err)
	}
	if name == "instance_list" {
		return bridge.List(), nil
	}
	if name == "file_upload" || name == "file_download" {
		if args.ChunkSize != 0 && args.ChunkSize != defaultChunkSize || args.Concurrency != 0 && args.Concurrency != defaultConcurrency {
			return nil, fmt.Errorf("file transfer uses fixed 5 MiB chunks and 4-way concurrency")
		}
		transferArgs := transferArgs{
			InstanceID: args.InstanceID, LocalPath: args.LocalPath, RemotePath: args.RemotePath,
			TransferID: args.TransferID, Overwrite: args.Overwrite,
		}
		if name == "file_upload" {
			return bridge.transfer(ctx, transferArgs, "upload")
		}
		return bridge.transfer(ctx, transferArgs, "download")
	}
	if name == "job_output" {
		offset := int64(0)
		if args.Offset != nil {
			offset = *args.Offset
		}
		stdoutOffset, stderrOffset := offset, offset
		if args.StdoutOffset != nil {
			stdoutOffset = *args.StdoutOffset
		}
		if args.StderrOffset != nil {
			stderrOffset = *args.StderrOffset
		}
		if cached, ok := bridge.cache.read(args.InstanceID, args.JobID, stdoutOffset, stderrOffset); ok {
			return cached, nil
		}
		return bridge.Request(ctx, args.InstanceID, "job.output", map[string]any{"job_id": args.JobID, "stdout_offset": stdoutOffset, "stderr_offset": stderrOffset})
	}
	if name == "transfer_cancel" {
		bridge.cancelTransfer(args.TransferID)
		return bridge.Request(ctx, args.InstanceID, "transfer.cancel", map[string]any{"transfer_id": args.TransferID})
	}
	if name == "session_read" {
		if args.MaxBytes <= 0 {
			args.MaxBytes = sessionReadDefaultBytes
		} else if args.MaxBytes > sessionReadMaxBytes {
			args.MaxBytes = sessionReadMaxBytes
		}
		args.TimeoutMS = min(max(args.TimeoutMS, 0), sessionReadMaxTimeoutMS)
		args.SettleMS = min(max(args.SettleMS, 0), sessionReadMaxSettleMS)
	}
	method, params, err := requestForTool(name, args)
	if err != nil {
		return nil, err
	}
	return bridge.Request(ctx, args.InstanceID, method, params)
}

func requestForTool(name string, args toolArguments) (string, map[string]any, error) {
	switch name {
	case "instance_get":
		return "instance.get", map[string]any{}, nil
	case "exec_run":
		return "exec.run", commandParams(args), nil
	case "job_start":
		return "job.start", commandParams(args), nil
	case "job_status", "job_cancel", "job_kill":
		return "job." + map[string]string{"job_status": "status", "job_cancel": "cancel", "job_kill": "kill"}[name], map[string]any{"job_id": args.JobID}, nil
	case "session_create":
		params := map[string]any{"command": args.Command}
		if args.Args != nil {
			params["args"] = args.Args
		}
		if args.Cwd != "" {
			params["cwd"] = args.Cwd
		}
		if args.Cols != nil {
			params["cols"] = *args.Cols
		}
		if args.Rows != nil {
			params["rows"] = *args.Rows
		}
		if args.Env != nil {
			params["env"] = args.Env
		}
		if args.IdleTimeoutSeconds != nil {
			params["idle_timeout_seconds"] = *args.IdleTimeoutSeconds
		}
		if args.RetentionSeconds != nil {
			params["retention_seconds"] = *args.RetentionSeconds
		}
		if args.OutputLimitBytes != nil {
			params["output_limit_bytes"] = *args.OutputLimitBytes
		}
		return "session.create", params, nil
	case "session_write":
		return "session.write", map[string]any{"session_id": args.SessionID, "input": args.Input}, nil
	case "session_read":
		params := map[string]any{
			"session_id": args.SessionID, "max_bytes": args.MaxBytes,
			"timeout_ms": args.TimeoutMS, "settle_ms": args.SettleMS,
			"since_last": args.SinceLast, "strip_ansi": args.StripANSI,
		}
		if args.Offset != nil {
			params["offset"] = *args.Offset
		}
		return "session.read", params, nil
	case "session_close":
		return "session.close", map[string]any{"session_id": args.SessionID}, nil
	case "session_list":
		return "session.list", map[string]any{}, nil
	case "file_stat":
		return "file.stat", map[string]any{"path": args.Path, "sha256": args.SHA256}, nil
	case "file_list":
		return "file.list", map[string]any{"path": args.Path}, nil
	case "transfer_status":
		return "transfer.status", map[string]any{"transfer_id": args.TransferID}, nil
	default:
		return "", nil, fmt.Errorf("unknown tool: %s", name)
	}
}

func commandParams(args toolArguments) map[string]any {
	params := map[string]any{"command": args.Command}
	if args.Cwd != "" {
		params["cwd"] = args.Cwd
	}
	if args.TimeoutMS != 0 {
		params["timeout_ms"] = args.TimeoutMS
	}
	return params
}
