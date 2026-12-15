// Package progress renders observations without changing migration checkpoints.
package progress

import "time"

type Level string

const (
	Info  Level = "INFO"
	Wait  Level = "WAIT"
	Warn  Level = "WARN"
	Error Level = "ERROR"
	Debug Level = "DEBUG"
)

// Event is process-local telemetry. It is never part of a saved State.
type Event struct {
	Time     time.Time
	Level    Level
	Kind     string
	Stage    string
	Resource string
	Message  string
	Fields   map[string]string
	Err      error
}

type Sink interface {
	Emit(Event)
}
