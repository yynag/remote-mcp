# Remote MCP

![Go](https://img.shields.io/badge/Go-1.25.5-blue)
![License](https://img.shields.io/badge/License-MIT-green)

English | [&#20013;&#25991;](README.zh-CN.md)

Remote MCP connects a Go server, a transport, and a Go MCP client over a single WebSocket protocol. The client exposes an MCP server over stdio and supports instance guides, command execution, asynchronous jobs, and file transfer.

## Layout

- `server`: remote command and file proxy application; entry point at `server/main.go`.
- `transport`: WebSocket relay application; entry point at `transport/main.go`; only a Linux amd64 build is required.
- `client`: stdio MCP server application; entry point at `client/main.go`.
- `internal/protocol`: shared protocol module for the client, server, and transport.

## Installation

Go 1.25.5 or newer is required.

Prebuilt binaries are available from [GitHub Releases](https://github.com/yynag/remote-mcp/releases). Release artifacts follow the naming pattern `remote-mcp-{server|transport|client}_{version}_{os}_{arch}`, where `{version}` is the release version and `{os}` and `{arch}` identify the target platform. You can also build from source.

Build the server, transport, and client:

```bash
mkdir -p build
# Windows amd64
# Darwin amd64/arm64
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags '-s -w' -o build/remote-mcp-server.exe ./server
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags '-s -w' -o build/remote-mcp-transport ./transport
CGO_ENABLED=0 GOOS=darwin GOARCH=amd64 go build -trimpath -ldflags '-s -w' -o build/remote-mcp-client ./client
```

Place the server configuration file in the same directory as the binary, and place `guide.md` in that directory as well. The configuration file uses YAML:

```yaml
instance_id: "gpu-01"
guide: "guide.md"
listen: ":9000"
gateway: ""
```

Start the components:

```bash
./build/remote-mcp-transport --listen :9098
./build/remote-mcp-server --config server.yaml
./build/remote-mcp-client --gateway 127.0.0.1:9098
```

All three binaries support `--log-level debug|info|warn|error` (default `info`); logs are written to stderr.

The client can also connect directly:

```bash
./build/remote-mcp-client --remotes 127.0.0.1:9000
```

### IPv6 and DNS Addresses

The client's `--gateway` and `--remotes` options, and the server's `gateway` setting, support IPv4, IPv6, and ASCII DNS hostnames. Every address must include a port, and IPv6 addresses must be enclosed in square brackets:

```bash
./build/remote-mcp-client --remotes '[2001:db8::10]:9000'
./build/remote-mcp-client --remotes remote.example.com:9000
./build/remote-mcp-client --gateway relay.example.com:9098
```

The IPv6 addresses above are documentation examples; replace them with actual addresses when deploying. Example server configuration:

```yaml
instance_id: "gpu-01"
guide: "guide.md"
listen: ":9000"
gateway: "relay.example.com:9098"
```

- DNS is resolved by the system at dial time, retaining Go's TCP dual-stack fast fallback behavior; automatic fallback to another address after a WebSocket handshake failure is not guaranteed. Use punycode for non-ASCII domain names; IPv6 addresses with a zone identifier (such as `%en0`) are not supported.
- The server's `listen` accepts an empty host (`:9000`); the actual dual-stack listening behavior of `[::]:9000` and an empty host depends on the system and is not guaranteed to be consistent across platforms. Listening on a hostname does not mean binding every resolved address.
- Control and file data connections both connect directly and explicitly, and do not use environment proxies such as `HTTP_PROXY` or `HTTPS_PROXY`. **Compatibility change: file data connections no longer implicitly use environment proxies.**
- Control and `/data` connections dial independently. Multiple A/AAAA addresses for a DNS name must point to the same stateful service process; distributing traffic across multiple independent server/transport replicas via DNS round-robin is not currently supported.
- Direct connections currently require manually specified addresses. There is no auto-discovery, NAT traversal, or route switching back to the relay after a direct connection fails. A routable IPv6 address does not mean that the firewall permits inbound traffic.
- This IPv6/DNS change was validated through unit tests, source review, and Windows cross-compilation. Real IPv6 connectivity, Windows dual-stack listening, system DNS behavior, and actual fallback latency have not yet been tested.

MCP Host stdio configuration:

```json
{
  "mcpServers": {
    "remote-mcp": {
      "command": "/absolute/path/build/remote-mcp-client",
      "args": ["--gateway", "127.0.0.1:9098"]
    }
  }
}
```

## Tools

All tools require `instance_id` except `instance_list`. Results are JSON.

| Group | Tool | Purpose |
| --- | --- | --- |
| Instance | `instance_list` | List instance IDs with online status. Guide content is not included. |
| Instance | `instance_get` | Read an instance's usage guide on demand; call it before remote commands to confirm the target OS, shell, and workspace. |
| Command | `exec_run` | Run one command in the foreground and return stdout, stderr, state, and exit code; default timeout 30 seconds. |
| Job | `job_start` | Start a background command and return a `job_id`. |
| Job | `job_status` | Get job state, exit code, start time, and duration. |
| Job | `job_output` | Read stdout and stderr from byte offsets; continue from `stdout_next_offset` and `stderr_next_offset`. |
| Job | `job_cancel` | Request graceful termination; the server escalates to forced termination if the job does not exit. |
| Job | `job_kill` | Forcefully terminate the job process. |
| Session | `session_create` | Start `command` in a remote PTY; optional `args`, `cwd`, `cols`/`rows`, `env`, `idle_timeout_seconds`, `retention_seconds`, `output_limit_bytes`; returns the effective settings. |
| Session | `session_write` | Write `input` to a session; append `\n` on Unix or `\r` on Windows inside `input` to submit a command. |
| Session | `session_read` | Read PTY output by byte offset or the shared cursor; optional `timeout_ms`, `settle_ms`, `since_last`, `strip_ansi`; returns `pending_bytes`. |
| Session | `session_close` | Close a session, terminate its process tree, and remove it from the list. |
| Session | `session_list` | List running and retained sessions with args, terminal size, status, and buffered bytes. |
| File | `file_stat` | Get remote file metadata, optionally including SHA-256. |
| File | `file_list` | List a remote directory. |
| File | `file_upload` | Upload a local file to a remote path. |
| File | `file_download` | Download a remote file to a local path. |
| Transfer | `transfer_status` | Get transfer state and completed chunks. |
| Transfer | `transfer_cancel` | Cancel a transfer and clean up uncommitted temporary data. |

`instance_list` returns only instance IDs and online status, not guide content. When the AI needs to use an instance, it calls `instance_get` to read the guide, preventing unrelated guides from consuming context. Jobs and sessions are further described in the sections below.

## Remote Command and Script Execution

Before using `exec_run` or `job_start`, call `instance_get` to read the instance guide and confirm the target platform, shell, available interpreters, and trusted remote paths. Commands are passed as-is to the target platform's shell: `/bin/sh` on Unix and `powershell.exe` on Windows. The system does not translate command syntax and does not guarantee cross-shell compatibility.

For short commands, use the quoting rules of the confirmed shell. For complex or multi-line scripts, write and check the script locally first, confirm a trusted destination path on the remote host, upload it with `file_upload`, and then explicitly invoke an interpreter installed on the remote host (for example, `python` or `pwsh` when applicable). Uploading a script does not automatically select or invoke an interpreter. Do not concatenate unvalidated arguments into shell command strings. These practices reduce unnecessary escaping and injection errors but do not eliminate shell escaping risk.

### guide.md Template

Save the following content as `guide.md` in the same directory as the server binary, then adapt it to the actual environment:

```markdown
# Remote Server Guide

Tell the AI how to use this remote server:

- Operating system and default shell, for example Linux, Windows, PowerShell, WSL, or macOS.
- Available tools, versions, and invocation methods, for example Python, Docker, Bun, Go, CUDA.
- Working, project, data, temporary, and result directories.
- Required containers, virtual environments, paths, or commands.
- Special considerations such as networking, proxies, mirrors, GPUs, disks, and mounted directories.
- Common command examples and what to check when a command fails.
- How to explain to the user before deleting or overwriting files, stopping services, or consuming significant resources.
- How to verify task completion, and where logs and artifacts are located.

The working directory is a usage recommendation, not an access restriction. The tools do not block access to other paths.
```

## Interactive Sessions

Prefer `exec_run` for a single command. Use an interactive session when process state such as the current directory or variables must persist across multiple commands, or when you need to keep writing to stdin. All session tools require `instance_id`:

| Tool | Usage |
| --- | --- |
| `session_create` | Start `command` in a remote PTY. Optional `args`, `cwd`, `cols`/`rows` (default `120`/`40`, range `1`–`65535`), `env`, `idle_timeout_seconds` (default `1800`, `0` disables idle reaping), `retention_seconds` (default `600`, `0` removes the session after its final output is drained), and `output_limit_bytes` (default `1048576`, range `4096`–`16777216`). Returns the effective settings. |
| `session_write` | Write `input` to `session_id`; returns `bytes_written`. Append `\n` on Unix or `\r` on Windows inside `input` to submit a command. |
| `session_read` | Read output from `session_id`. `offset` is optional; when provided it takes precedence over `since_last` and does not move the cursor. `since_last` continues from the session's shared cursor; only one cursor read per session is allowed at a time (`SESSION_CURSOR_BUSY`). `max_bytes` defaults to `65536` and is capped at `1048576`. `timeout_ms` defaults to `0` and is capped at `60000`; `settle_ms` defaults to `0` and is capped at `5000`. For continuation reads, pass the previous `next_offset` as the new `offset`. `pending_bytes` reports buffered bytes after `next_offset`. |
| `session_close` | Close the session, terminate its process tree, wait up to 3 seconds for the process to exit, and remove it from the list; `cleanup_incomplete=true` indicates incomplete cleanup. Natural exits are retained according to `retention_seconds`. |
| `session_list` | List running sessions and sessions still within their retention period, including `args`, `cwd`, `cols`, `rows`, `running`, `exit_code`, `created_at`, `last_active`, and `buffered_bytes`; the response includes `count`. |

`env` is merged into the inherited environment, with same-name overrides; `TERM` defaults to `xterm-256color` when absent. When `env` overrides `PATH`, the server resolves a bare `command` against it (relative entries are resolved against `cwd`); Unix additionally requires a regular file with an execute bit, and Windows uses `PATHEXT` (default `.COM;.EXE;.BAT;.CMD`). Commands containing a path separator are used as-is.

`session_read` waiting semantics: with `settle_ms=0`, the call returns as soon as any output is available, truncation occurs, the session ends, or `timeout_ms` expires. With `settle_ms>0`, it waits for that much output silence within the `timeout_ms` budget, returning early when `max_bytes` is reached or the session ends. Empty reads and waits do not refresh the idle timer; reads that return data do. Output paging never splits a complete UTF-8 character while the session may still produce more output; if `max_bytes` is smaller than a single character, or the session has ended, a partial character may be returned to guarantee progress. If the requested offset is earlier than the start of the buffer, the response indicates this with `truncated=true` and `base_offset`. `strip_ansi` defaults to `false`; when enabled, filtering is applied per response chunk, so ANSI escape sequences that span chunks may remain, and `next_offset` still advances by raw bytes.

Sessions are reclaimed by a sweeper after their per-session idle timeout (default 30 minutes; `0` disables); idle time is refreshed only when bytes are actually read or written. Finished sessions are retained for their per-session retention period (default 10 minutes; `0` removes them after the final output has been drained) for continuation reads. The sweeper runs every 10 seconds. Each instance supports at most 8 sessions; sessions that are starting, running, closing, and finished-but-retained all count toward the limit. When the limit is reached, the earliest finished session is evicted first; if the instance is still full, creation is rejected. Sessions belong to the instance and are not isolated per client: all clients connected to the same instance can list, read, write, and close its sessions.

The output buffer is bounded by the per-session `output_limit_bytes` (default 1 MiB, maximum 16 MiB); offsets always refer to the full byte stream, and `base_offset` marks the start of retained output.

Windows uses ConPTY and requires at least Windows 10 1809 / Windows Server 2019. Creation, read/write, natural exit codes, closing with output backlog, quotas, and background child-process reclamation have been verified on Windows 11 + PowerShell 7; closing a session terminates the process tree via a Job Object. Windows `COORD` is a signed 16-bit value, so the effective terminal size limit is `32767` even though the shared schema allows up to `65535`; larger values are rejected on Windows. Environment overrides are passed as a UTF-16 environment block, and `PATH` overrides use `PATHEXT`. By default, processes launched through the shell by PowerShell `Start-Process` may not be in the Job; use `-NoNewWindow` when needed or manage them yourself. Other Windows versions have not been tested. On Unix, closing a session makes a best-effort attempt to clean up processes in the same terminal session (SID), but processes that detach themselves by calling `setsid` are not guaranteed to be cleaned up.

## Build and Test

```bash
go test -race ./...
go vet ./...
```

Relative `guide` paths are read from the server binary directory. When `gateway` is non-empty, the server reverse-connects to the transport but still starts its local listener. The client's `--gateway` and `--remotes` are mutually exclusive; addresses use the `host:port` format (`[address]:port` for IPv6).

File transfer uses 5 MiB chunks, 4-way parallelism, resumable transfers, and SHA-256 verification. There is currently no authentication, authorization, or path sandbox, so deploy on a trusted network or inside a secure tunnel and do not expose the remote command and file ports directly to the public internet. Public deployments must separately implement TLS, authentication and authorization, and firewall restrictions; IPv6 support does not change these security requirements.
