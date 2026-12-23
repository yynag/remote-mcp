package logging

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"testing"
)

func TestParseLevel(t *testing.T) {
	for _, tt := range []struct {
		value string
		want  slog.Level
	}{
		{"debug", slog.LevelDebug},
		{"info", slog.LevelInfo},
		{"warn", slog.LevelWarn},
		{"error", slog.LevelError},
		{"DEBUG", slog.LevelDebug},
		{"Info", slog.LevelInfo},
		{"WaRn", slog.LevelWarn},
		{"ERROR", slog.LevelError},
	} {
		got, err := ParseLevel(tt.value)
		if err != nil || got != tt.want {
			t.Fatalf("ParseLevel(%q) = %v, %v; want %v", tt.value, got, err, tt.want)
		}
	}
}

func TestParseLevelRejectsInvalid(t *testing.T) {
	for _, value := range []string{"", "trace", "warning", " info", "info ", "1", "err"} {
		_, err := ParseLevel(value)
		if err == nil {
			t.Fatalf("ParseLevel(%q) accepted an invalid level", value)
		}
		message := err.Error()
		if !strings.Contains(message, strconv.Quote(value)) {
			t.Fatalf("ParseLevel(%q) error %q does not include the original value", value, message)
		}
		for _, valid := range []string{"debug", "info", "warn", "error"} {
			if !strings.Contains(message, valid) {
				t.Fatalf("ParseLevel(%q) error %q does not list %q as a valid value", value, message, valid)
			}
		}
	}
}

func TestSetDefaultFiltersByLevel(t *testing.T) {
	previous := slog.Default()
	defer slog.SetDefault(previous)
	SetDefault(slog.LevelWarn)
	handler := slog.Default().Handler()
	if handler.Enabled(context.Background(), slog.LevelInfo) {
		t.Fatal("info logs must be disabled at warn level")
	}
	if !handler.Enabled(context.Background(), slog.LevelWarn) || !handler.Enabled(context.Background(), slog.LevelError) {
		t.Fatal("warn and error logs must be enabled at warn level")
	}
}
