package telemetry

// ForegroundApp returns ONLY the lowercased executable basename of the current
// foreground window (e.g., "notepad.exe"). It never reads window titles,
// keystrokes, clipboard contents, or screen contents.
func ForegroundApp() (string, bool) {
	return foregroundApp()
}
