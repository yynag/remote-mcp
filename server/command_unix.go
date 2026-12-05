//go:build !windows

package main

import (
	"os"
	"path/filepath"
	"strings"
)

// resolveCommand resolves command through an overridden PATH. Without a PATH
// override, or when command contains a path separator, it is returned as-is.
func resolveCommand(command, cwd string, env map[string]string) string {
	path, ok := env["PATH"]
	if !ok || strings.ContainsRune(command, filepath.Separator) {
		return command
	}
	if path == "" {
		path = "."
	}
	for _, dir := range filepath.SplitList(path) {
		if !filepath.IsAbs(dir) {
			dir = filepath.Join(cwd, dir)
		}
		candidate, err := filepath.Abs(filepath.Join(dir, command))
		if err != nil {
			continue
		}
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() && info.Mode()&0o111 != 0 {
			return candidate
		}
	}
	return command
}
