package policy

import (
	"errors"
	"strconv"
	"strings"
	"time"
)

// QuietWindow represents a daily local wall-clock window in minutes since midnight.
// When StartMinute > EndMinute, the window wraps overnight (e.g., 22:00 to 07:00).
type QuietWindow struct {
	StartMinute int
	EndMinute   int
}

func parseClockMinute(hhmm string) (int, error) {
	if len(hhmm) != 5 || hhmm[2] != ':' {
		return 0, errors.New("invalid clock time (expected HH:MM)")
	}
	h, err := strconv.Atoi(hhmm[:2])
	if err != nil || h < 0 || h > 23 {
		return 0, errors.New("invalid clock hour (expected 00-23)")
	}
	m, err := strconv.Atoi(hhmm[3:])
	if err != nil || m < 0 || m > 59 {
		return 0, errors.New("invalid clock minute (expected 00-59)")
	}
	return h*60 + m, nil
}

// ParseQuietWindow parses a daily HH:MM start/end pair. Errors never echo the
// input times, so local quiet-hours schedules stay out of status.json.
func ParseQuietWindow(start, end string) (QuietWindow, error) {
	s, err := parseClockMinute(start)
	if err != nil {
		return QuietWindow{}, err
	}
	e, err := parseClockMinute(end)
	if err != nil {
		return QuietWindow{}, err
	}
	if s == e {
		return QuietWindow{}, errors.New("quiet window start and end must differ")
	}
	return QuietWindow{StartMinute: s, EndMinute: e}, nil
}

// Contains reports whether now (evaluated in now's location) falls inside the window.
func (w QuietWindow) Contains(now time.Time) bool {
	cur := now.Hour()*60 + now.Minute()
	if w.StartMinute < w.EndMinute {
		return cur >= w.StartMinute && cur < w.EndMinute
	}
	return cur >= w.StartMinute || cur < w.EndMinute
}

// InQuietHours reports whether now matches any configured quiet-hours window.
func InQuietHours(now time.Time, windows []QuietWindow) bool {
	for _, w := range windows {
		if w.Contains(now) {
			return true
		}
	}
	return false
}

// MatchBlockedExecutable performs an exact case-insensitive basename match against
// configured .exe exclusions. Paths and empty values never match.
func MatchBlockedExecutable(exe string, blocked []string) bool {
	if len(blocked) == 0 {
		return false
	}
	clean := strings.ToLower(strings.TrimSpace(exe))
	if clean == "" || strings.ContainsAny(clean, `/\`) {
		return false
	}
	for _, entry := range blocked {
		if clean == strings.ToLower(strings.TrimSpace(entry)) {
			return true
		}
	}
	return false
}
