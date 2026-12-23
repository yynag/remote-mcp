// Package client provides the MCP stdio service and the remote WebSocket bridge.
package main

import (
	"fmt"
	"log/slog"
	"net/url"
	"strings"

	"remote-mcp/internal/endpoint"
	"remote-mcp/internal/logging"
)

// Options holds the parsed client startup arguments.
type Options struct {
	Gateway  bool
	URLs     []string
	LogLevel slog.Level
}

// ParseArgs parses either --gateway or --remotes, plus an optional --log-level.
// Exactly one connection flag must be present.
func ParseArgs(args []string) (Options, error) {
	var (
		gateway, remotes       string
		hasGateway, hasRemotes bool
		level                  = slog.LevelInfo
		hasLevel               bool
	)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--log-level" || strings.HasPrefix(arg, "--log-level=") {
			value := strings.TrimPrefix(arg, "--log-level=")
			if arg == "--log-level" {
				if i+1 >= len(args) {
					return Options{}, fmt.Errorf("--log-level requires a value")
				}
				i++
				value = args[i]
			}
			if hasLevel {
				return Options{}, fmt.Errorf("--log-level specified more than once")
			}
			parsed, err := logging.ParseLevel(value)
			if err != nil {
				return Options{}, err
			}
			level, hasLevel = parsed, true
			continue
		}
		switch arg {
		case "--gateway", "--remotes":
			if i+1 >= len(args) {
				return Options{}, fmt.Errorf("%s requires a value\n%s", arg, usageText)
			}
			i++
			if arg == "--gateway" {
				if hasGateway {
					return Options{}, fmt.Errorf("--gateway specified more than once")
				}
				hasGateway, gateway = true, args[i]
			} else {
				if hasRemotes {
					return Options{}, fmt.Errorf("--remotes specified more than once")
				}
				hasRemotes, remotes = true, args[i]
			}
		default:
			return Options{}, fmt.Errorf("unknown argument %q", arg)
		}
	}
	if hasGateway && hasRemotes {
		return Options{}, fmt.Errorf("--gateway and --remotes are mutually exclusive\n%s", usageText)
	}
	if !hasGateway && !hasRemotes {
		return Options{}, fmt.Errorf("%s", usageText)
	}
	values := []string{gateway}
	path := "/client"
	if hasRemotes {
		values = strings.Split(remotes, ",")
		path = "/ws"
	}
	seen := make(map[string]struct{}, len(values))
	urls := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			return Options{}, fmt.Errorf("address must not be empty")
		}
		address, err := endpoint.ParseDial(value)
		if err != nil {
			return Options{}, fmt.Errorf("invalid HOST:PORT address %q: %w", value, err)
		}
		remoteURL := (&url.URL{Scheme: "ws", Host: address, Path: path}).String()
		// DNS names are case-insensitive; normalize only the deduplication key,
		// while dialing keeps the original spelling and trailing dot.
		key := strings.ToLower(remoteURL)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		urls = append(urls, remoteURL)
	}
	if len(urls) == 0 {
		return Options{}, fmt.Errorf("no valid connection address")
	}
	return Options{Gateway: hasGateway, URLs: urls, LogLevel: level}, nil
}

const usageText = "usage: remote-mcp [--log-level LEVEL] --gateway HOST:PORT | --remotes HOST:PORT,HOST:PORT (IPv6 addresses use brackets)"
