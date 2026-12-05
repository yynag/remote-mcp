//go:build windows

package main

// resolveCommand resolves a command using Windows PATH and PATHEXT rules.
func resolveCommand(command, cwd string, env map[string]string) string {
	return resolveWindowsCommand(command, cwd, env)
}
