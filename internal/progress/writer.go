package progress

import (
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"
)

const maximumLineBytes = 32 * 1024

type lineWriter struct {
	reporter *Reporter
	source   string
}

func (w *lineWriter) Write(data []byte) (int, error) {
	ack := make(chan error, 1)
	if !w.reporter.enqueue(request{stream: w, data: append([]byte(nil), data...), ack: ack}) {
		return 0, io.ErrClosedPipe
	}
	if err := <-ack; err != nil {
		return 0, err
	}
	return len(data), nil
}

// escape tracks CSI and OSC sequences across arbitrary Write boundaries.
type lineBuffer struct {
	line   []byte
	escape byte
	cr     bool
}

func (b *lineBuffer) consume(value byte) (literal, newline bool) {
	switch b.escape {
	case 1:
		switch value {
		case '[':
			b.escape = 2
		case ']':
			b.escape = 3
		default:
			b.escape = 0
		}
		return false, false
	case 2:
		if value >= 0x40 && value <= 0x7e {
			b.escape = 0
		}
		return false, false
	case 3:
		if value == 7 {
			b.escape = 0
		} else if value == 27 {
			b.escape = 4
		}
		return false, false
	case 4:
		if value == '\\' {
			b.escape = 0
		} else {
			b.escape = 3
		}
		return false, false
	}
	if value == 27 {
		b.escape = 1
		return false, false
	}
	if value == '\r' {
		b.cr = true
		return false, true
	}
	if value == '\n' {
		if b.cr {
			b.cr = false
			return false, false
		}
		return false, true
	}
	b.cr = false
	return value >= 32 && value != 127 || value == '\t', false
}

func stripControls(text string) string {
	var output strings.Builder
	var buffer lineBuffer
	for i := 0; i < len(text); i++ {
		literal, newline := buffer.consume(text[i])
		if literal {
			output.WriteByte(text[i])
		} else if newline {
			output.WriteByte('\n')
		}
	}
	return output.String()
}

func (v *view) writeFragment(stream *lineWriter, data []byte) error {
	buffer := v.streams[stream]
	if buffer == nil {
		buffer = &lineBuffer{}
		v.streams[stream] = buffer
		v.streamOrder = append(v.streamOrder, stream)
	}
	var first error
	for _, value := range data {
		literal, newline := buffer.consume(value)
		if literal {
			buffer.line = append(buffer.line, value)
		}
		if len(buffer.line) >= maximumLineBytes && !newline {
			// Do not split a UTF-8 rune when bounding a long, unterminated line.
			cut := len(buffer.line)
			start := cut - 1
			for start > 0 && !utf8.RuneStart(buffer.line[start]) {
				start--
			}
			if !utf8.FullRune(buffer.line[start:]) {
				cut = start
			}
			tail := append([]byte(nil), buffer.line[cut:]...)
			buffer.line = buffer.line[:cut]
			if err := v.flushLine(stream); first == nil {
				first = err
			}
			buffer.line = append(buffer.line, tail...)
		}
		if newline {
			if len(buffer.line) == 0 {
				if err := v.detail(fmt.Sprintf("[%s] [%s] \n", time.Now().UTC().Format(time.RFC3339Nano), inline(stream.source))); first == nil {
					first = err
				}
				continue
			}
			if err := v.flushLine(stream); first == nil {
				first = err
			}
		}
	}
	return first
}

func (v *view) flushLine(stream *lineWriter) error {
	buffer := v.streams[stream]
	if buffer == nil || len(buffer.line) == 0 {
		return nil
	}
	line := string(buffer.line)
	buffer.line = buffer.line[:0]
	source := inline(stream.source)
	if source == "" {
		source = "detail"
	}
	now := time.Now()
	err := v.detail(fmt.Sprintf("[%s] [%s] %s\n", now.UTC().Format(time.RFC3339Nano), source, line))
	if v.options.Verbose {
		v.history(now, Debug, source+": "+line)
		v.drawDynamic(now)
	}
	return err
}
