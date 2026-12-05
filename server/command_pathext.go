package main

import (
	"os"
	"path/filepath"
	"strings"
)

// defaultPathExt is the PATHEXT value used when the environment does not override it.
const defaultPathExt = ".COM;.EXE;.BAT;.CMD"

// resolveWindowsCommand resolves command through an overridden PATH and
// PATHEXT. It is pure and can be tested on any platform.
func resolveWindowsCommand(command, cwd string, env map[string]string) string {
	path, ok := lookupWindowsEnv(env, "PATH")
	if !ok || strings.ContainsAny(command, `/\`) {
		return command
	}
	if path == "" {
		path = "."
	}
	pathExt, ok := lookupWindowsEnv(env, "PATHEXT")
	if !ok {
		pathExt = defaultPathExt
	}
	names := []string{command}
	if filepath.Ext(command) == "" {
		names = names[:0]
		for _, extension := range strings.Split(pathExt, ";") {
			if extension == "" {
				continue
			}
			names = append(names, command+extension)
		}
	}
	for _, dir := range strings.Split(path, ";") {
		if dir == "" {
			dir = "."
		}
		if !filepath.IsAbs(dir) {
			dir = filepath.Join(cwd, dir)
		}
		for _, name := range names {
			candidate, err := filepath.Abs(filepath.Join(dir, name))
			if err != nil {
				continue
			}
			if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() {
				return candidate
			}
		}
	}
	return command
}

func lookupWindowsEnv(env map[string]string, name string) (string, bool) {
	for key, value := range env {
		if strings.EqualFold(key, name) {
			return value, true
		}
	}
	return "", false
}
