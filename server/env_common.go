package main

import (
	"os"
	"runtime"
	"sort"
	"strings"
	"unicode/utf16"
)

// mergedEnvironment merges inherited environment entries with overrides, adds a
// default TERM when missing, and returns deterministic entries for the child.
func mergedEnvironment(overrides map[string]string) []string {
	// Windows treats environment variable names case-insensitively.
	return mergeEnvironment(os.Environ(), overrides, runtime.GOOS == "windows")
}

func mergeEnvironment(environ []string, overrides map[string]string, foldCase bool) []string {
	key := func(name string) string {
		if foldCase {
			return strings.ToUpper(name)
		}
		return name
	}
	entries := make(map[string]string)
	for _, entry := range environ {
		// Windows hidden drive variables look like "=C:=C:\dir" and have no name.
		if strings.HasPrefix(entry, "=") {
			entries["\x00"+entry] = entry
			continue
		}
		name, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		entries[key(name)] = entry
	}
	for name, value := range overrides {
		entries[key(name)] = name + "=" + value
	}
	if _, ok := entries[key("TERM")]; !ok {
		entries[key("TERM")] = "TERM=xterm-256color"
	}
	merged := make([]string, 0, len(entries))
	for _, entry := range entries {
		merged = append(merged, entry)
	}
	sort.Slice(merged, func(i, j int) bool {
		if foldCase {
			return strings.ToUpper(merged[i]) < strings.ToUpper(merged[j])
		}
		return merged[i] < merged[j]
	})
	return merged
}

// environmentBlock encodes environment entries as a UTF-16 double-NUL
// terminated block for CreateProcess with CREATE_UNICODE_ENVIRONMENT.
func environmentBlock(environ []string) []uint16 {
	if len(environ) == 0 {
		return []uint16{0, 0}
	}
	block := make([]uint16, 0, len(environ)*8)
	for _, entry := range environ {
		block = append(block, utf16.Encode([]rune(entry))...)
		block = append(block, 0)
	}
	return append(block, 0)
}
