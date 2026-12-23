package main

import (
	"log/slog"
	"net/url"
	"reflect"
	"strings"
	"testing"
)

// TestParseArgs covers parsing and deduplication of a relay and multiple direct addresses.
func TestParseArgs(t *testing.T) {
	options, err := ParseArgs([]string{"--gateway", "127.0.0.1:9098"})
	if err != nil || !options.Gateway || len(options.URLs) != 1 || options.URLs[0] != "ws://127.0.0.1:9098/client" || options.LogLevel != slog.LevelInfo {
		t.Fatalf("gateway argument parsing failed: %+v, error: %v", options, err)
	}
	options, err = ParseArgs([]string{"--remotes", "127.0.0.1:9000,127.0.0.1:9000"})
	if err != nil || options.Gateway || len(options.URLs) != 1 || options.LogLevel != slog.LevelInfo {
		t.Fatalf("remotes argument deduplication failed: %+v, error: %v", options, err)
	}
}

func TestParseArgsLogLevel(t *testing.T) {
	for _, tt := range []struct {
		name    string
		args    []string
		gateway bool
		url     string
		level   slog.Level
	}{
		{"default", []string{"--gateway", "127.0.0.1:9098"}, true, "ws://127.0.0.1:9098/client", slog.LevelInfo},
		{"after gateway", []string{"--gateway", "127.0.0.1:9098", "--log-level", "debug"}, true, "ws://127.0.0.1:9098/client", slog.LevelDebug},
		{"before remotes", []string{"--log-level", "debug", "--remotes", "127.0.0.1:9000"}, false, "ws://127.0.0.1:9000/ws", slog.LevelDebug},
		{"equals error before gateway", []string{"--log-level=ERROR", "--gateway", "127.0.0.1:9098"}, true, "ws://127.0.0.1:9098/client", slog.LevelError},
		{"equals warn after remotes", []string{"--remotes", "127.0.0.1:9000", "--log-level=warn"}, false, "ws://127.0.0.1:9000/ws", slog.LevelWarn},
		{"case insensitive", []string{"--gateway", "127.0.0.1:9098", "--log-level", "Debug"}, true, "ws://127.0.0.1:9098/client", slog.LevelDebug},
	} {
		t.Run(tt.name, func(t *testing.T) {
			options, err := ParseArgs(tt.args)
			if err != nil || options.Gateway != tt.gateway || options.LogLevel != tt.level || len(options.URLs) != 1 || options.URLs[0] != tt.url {
				t.Fatalf("ParseArgs(%v) = %+v, %v; want gateway=%v url=%s level=%v", tt.args, options, err, tt.gateway, tt.url, tt.level)
			}
		})
	}
}

func TestParseArgsRejectsInvalidLogLevel(t *testing.T) {
	for _, args := range [][]string{
		{"--gateway", "127.0.0.1:9098", "--log-level", "trace"},
		{"--log-level=verbose", "--remotes", "127.0.0.1:9000"},
		{"--gateway", "127.0.0.1:9098", "--log-level="},
		{"--gateway", "127.0.0.1:9098", "--log-level"},
		{"--log-level", "--gateway", "127.0.0.1:9098"},
		{"--log-level", "debug", "--log-level", "warn", "--gateway", "127.0.0.1:9098"},
		{"--gateway", "127.0.0.1:9098", "--log-level=debug", "--log-level", "warn"},
		{"--log-level=debug", "--log-level=warn", "--remotes", "127.0.0.1:9000"},
		{"--gateway", "127.0.0.1:9098", "--remotes", "127.0.0.1:9000"},
		{"--log-level", "debug", "--gateway", "127.0.0.1:9098", "--remotes", "127.0.0.1:9000"},
		{"--log-level", "debug"},
		{"--gateway", "127.0.0.1:9098", "--log-level", "debug", "extra"},
		{"--gateway", "127.0.0.1:9098", "--log-level", "debug", "--unknown"},
	} {
		if _, err := ParseArgs(args); err == nil {
			t.Fatalf("invalid arguments were accepted: %v", args)
		}
	}
	_, err := ParseArgs([]string{"--gateway", "127.0.0.1:9098", "--log-level", "trace"})
	if err == nil || !strings.Contains(err.Error(), "trace") {
		t.Fatalf("invalid log level error must include the original value, got %v", err)
	}
}

// TestParseArgsRejectsInvalidEndpoint verifies that invalid arguments and address formats are rejected.
func TestParseArgsRejectsInvalidEndpoint(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"--gateway", ":9000"},
		{"--gateway", "127.0.0.1:0"},
		{"--remotes", "127.0.0.1:9000,"},
		{"--gateway", "ws://localhost:9000"},
		{"--gateway", "[fe80::1%en0]:9000"},
		{"--gateway", "localhost:9000/path"},
		{"--gateway", "user@localhost:9000"},
		{"--gateway", "127.0.0.999:9000"},
		{"--gateway", "[localhost]:9000"},
		{"--gateway", "localhost:+9000"},
		{"--gateway", "localhost:9000junk"},
		{"--gateway", "localhost:9000,other:9000"},
		{"--remotes", "localhost:9000", "extra"},
		{"--other", "localhost:9000"},
	} {
		if _, err := ParseArgs(args); err == nil {
			t.Fatalf("invalid arguments were accepted: %v", args)
		}
	}
}

func TestParseArgsEndpointURLs(t *testing.T) {
	for _, tt := range []struct {
		name  string
		flag  string
		input string
		want  []string
	}{
		{"DNS gateway", "--gateway", "localhost:09098", []string{"ws://localhost:9098/client"}},
		{"DNS spelling", "--gateway", "No-Such-Host.invalid.:9098", []string{"ws://No-Such-Host.invalid.:9098/client"}},
		{"IPv6 gateway", "--gateway", "[2001:0DB8::1]:9098", []string{"ws://[2001:db8::1]:9098/client"}},
		{"IPv6 deduplication", "--remotes", "[::1]:080,[0:0:0:0:0:0:0:1]:80", []string{"ws://[::1]:80/ws"}},
		{"IPv4 deduplication", "--remotes", "127.0.0.1:080,127.0.0.1:80", []string{"ws://127.0.0.1:80/ws"}},
		{"DNS case deduplication", "--remotes", "Example.COM:080,example.com:80,EXAMPLE.com:80", []string{"ws://Example.COM:80/ws"}},
		{"DNS case deduplication with trailing dot", "--remotes", "Example.COM.:80,example.com.:80", []string{"ws://Example.COM.:80/ws"}},
		{"DNS trailing dot treated as distinct", "--remotes", "host.invalid:80,host.invalid.:80", []string{"ws://host.invalid:80/ws", "ws://host.invalid.:80/ws"}},
		{"mixed input", "--remotes", " localhost:80, [::1]:81 ,127.0.0.1:82", []string{"ws://localhost:80/ws", "ws://[::1]:81/ws", "ws://127.0.0.1:82/ws"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseArgs([]string{tt.flag, tt.input})
			if err != nil || got.Gateway != (tt.flag == "--gateway") || !reflect.DeepEqual(got.URLs, tt.want) {
				t.Fatalf("ParseArgs = %+v, %v; want %v", got, err, tt.want)
			}
			for _, raw := range got.URLs {
				u, err := url.Parse(raw)
				if err != nil || u.Scheme != "ws" || u.Hostname() == "" || u.Port() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
					t.Fatalf("invalid endpoint URL %q: %v", raw, err)
				}
			}
		})
	}
}
