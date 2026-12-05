package main

import "time"

// Fixed terminal size and session lifecycle constants.
const (
	terminalCols = 120
	terminalRows = 40
	// maxTerminalSize is the protocol/schema maximum terminal dimension.
	maxTerminalSize = 65535

	// Default per-session lifecycle settings.
	defaultSessionIdleTimeout = 30 * time.Minute
	defaultSessionRetention   = 10 * time.Minute
	defaultSessionOutput      = 1 << 20
	minSessionOutput          = 4 << 10
	maxSessionOutput          = 16 << 20
	maxSessionDuration        = 7 * 24 * time.Hour

	// maxSessions is the concurrent session limit per instance.
	maxSessions = 8
	// defaultReadLimit is the default number of bytes per read.
	defaultReadLimit = 64 << 10
	// maxReadLimit is the maximum number of bytes per read.
	maxReadLimit = 1 << 20
	// maxReadTimeout is the maximum wait budget for session.read.
	maxReadTimeout = time.Minute
	// maxReadSettle is the maximum output settle window for session.read.
	maxReadSettle = 5 * time.Second
	// closeSessionTimeout is how long session.close waits for the process to exit.
	closeSessionTimeout = 3 * time.Second
)

// terminalOptions carries the effective terminal settings for a new session.
type terminalOptions struct {
	Cols int
	Rows int
	Env  map[string]string
}

// terminal abstracts a readable and writable pseudo-terminal.
// Unix uses creack/pty; Windows uses ConPTY.
type terminal interface {
	Read([]byte) (int, error)
	Write([]byte) (int, error)
	Close() error
	// Wait blocks until the process exits and returns its exit code; it may be called only once.
	Wait() (int, error)
	Pid() int
}
