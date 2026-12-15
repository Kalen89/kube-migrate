package progress

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/term"
)

// Options selects independent human-readable and detailed output destinations.
type Options struct {
	Console io.Writer
	Detail  io.Writer
	Mode    string
	Verbose bool
}

const (
	refreshInterval = time.Second
	waitInterval    = 30 * time.Second
	minimumColumns  = 72
	minimumRows     = 8
)

type terminalSize struct {
	columns, rows int
	terminal      bool
}

type request struct {
	event  *Event
	stream *lineWriter
	data   []byte
	ack    chan error
}

// Reporter serializes all output on one goroutine. Acceptance is protected by
// mu; external writers are called only after that mutex has been released.
type Reporter struct {
	mu     sync.Mutex
	queue  []request
	closed bool
	err    error
	wake   chan struct{}
	done   chan struct{}
	view   *view
}

func New(options Options) (*Reporter, error) {
	return newReporter(options, probeTerminal)
}

func newReporter(options Options, probe func(io.Writer) terminalSize) (*Reporter, error) {
	if options.Mode == "" {
		options.Mode = "auto"
	}
	if options.Mode != "auto" && options.Mode != "plain" && options.Mode != "tty" {
		return nil, fmt.Errorf("progress mode must be auto, plain or tty: %s", options.Mode)
	}
	if options.Console == nil {
		options.Console = io.Discard
	}
	if options.Detail == nil {
		options.Detail = io.Discard
	}
	size := probe(options.Console)
	dynamic := options.Mode != "plain" && os.Getenv("TERM") != "dumb" && usableTerminal(size)
	_, noColor := os.LookupEnv("NO_COLOR")
	r := &Reporter{wake: make(chan struct{}, 1), done: make(chan struct{})}
	r.view = &view{options: options, dynamic: dynamic, color: dynamic && !noColor,
		columns: size.columns, probe: probe, streams: make(map[*lineWriter]*lineBuffer), waits: make(map[string]waitRecord)}
	go r.run()
	return r, nil
}

func probeTerminal(writer io.Writer) terminalSize {
	f, ok := writer.(*os.File)
	if !ok || !term.IsTerminal(int(f.Fd())) {
		return terminalSize{}
	}
	columns, rows, err := term.GetSize(int(f.Fd()))
	return terminalSize{columns: columns, rows: rows, terminal: err == nil}
}

func usableTerminal(size terminalSize) bool {
	return size.terminal && size.columns >= minimumColumns && size.rows >= minimumRows
}

func (r *Reporter) enqueue(item request) bool {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return false
	}
	r.queue = append(r.queue, item)
	r.mu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
	return true
}

// Emit takes a snapshot so callers can reuse their Fields map after returning.
// Close is the flush barrier for asynchronous events.
func (r *Reporter) Emit(event Event) {
	if event.Time.IsZero() {
		event.Time = time.Now()
	}
	if event.Level == "" {
		event.Level = Info
	}
	fields := make(map[string]string, len(event.Fields))
	for key, value := range event.Fields {
		fields[key] = value
	}
	event.Fields = fields
	r.enqueue(request{event: &event})
}

func (r *Reporter) DetailWriter(source string) io.Writer {
	return &lineWriter{reporter: r, source: source}
}

// Sync waits for all previously accepted observations and returns output errors.
// It is an output barrier, not a checkpoint or an execution-state transition.
func (r *Reporter) Sync() error {
	ack := make(chan error, 1)
	if !r.enqueue(request{ack: ack}) {
		return r.Close()
	}
	return <-ack
}

// Close drains accepted events and unfinished lines, removes the live display,
// and joins its timer goroutine. It never closes the supplied writers.
func (r *Reporter) Close() error {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
	<-r.done
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *Reporter) run() {
	var ticker *time.Ticker
	var ticks <-chan time.Time
	if r.view.dynamic {
		ticker = time.NewTicker(refreshInterval)
		ticks = ticker.C
	}
	defer func() {
		if ticker != nil {
			ticker.Stop()
		}
		close(r.done)
	}()
	for {
		r.mu.Lock()
		items := r.queue
		r.queue = nil
		closing := r.closed
		r.mu.Unlock()
		for _, item := range items {
			if item.event != nil {
				r.view.emit(*item.event)
			} else if item.stream != nil {
				err := r.view.writeFragment(item.stream, item.data)
				item.ack <- err
			} else {
				for _, stream := range r.view.streamOrder {
					_ = r.view.flushLine(stream)
				}
				item.ack <- errors.Join(r.view.consoleError, r.view.detailError)
			}
		}
		if closing {
			for _, stream := range r.view.streamOrder {
				r.view.flushLine(stream)
			}
			r.view.clearDynamic()
			r.mu.Lock()
			r.err = errors.Join(r.view.consoleError, r.view.detailError)
			r.mu.Unlock()
			return
		}
		select {
		case <-r.wake:
		case now := <-ticks:
			r.view.refresh(now)
		}
	}
}

func writeText(writer io.Writer, text string) error {
	n, err := io.WriteString(writer, text)
	if err == nil && n != len(text) {
		err = io.ErrShortWrite
	}
	return err
}

func inline(text string) string {
	return strings.Join(strings.Fields(stripControls(text)), " ")
}
