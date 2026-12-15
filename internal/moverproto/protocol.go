// Package moverproto defines the structured JSON progress protocol exchanged
// between the in-cluster kube-migrate-mover helper and nativeCopier.
package moverproto

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

const (
	TransportLabel = "io.kube-migrate.transport"
	TransportMTLS  = "mtls"
	DefaultPort    = 8730
	CACertKey      = "ca.crt"
	ServerCertKey  = "server.crt"
	ServerKeyKey   = "server.key"
	ClientCertKey  = "client.crt"
	ClientKeyKey   = "client.key"

	// KindProgress reports periodic rsync transfer progress.
	KindProgress = "progress"
	// KindSummary reports final transfer totals and wall-clock sync duration.
	KindSummary = "summary"
	// ManifestExcludeKey is the private NUL-separated filter file in the copy Secret.
	ManifestExcludeKey = "verified-excludes"
	// Protocol covers mTLS, filtered rsync, inventory, mount checks and verification.
	ProtocolLabel   = "io.kube-migrate.protocol"
	ProtocolVersion = "4"
	MetaScanPrefix  = "KM_META_MANIFEST_B64:"
	// MetaScanLineLimit leaves room below kubelet's default 10 MiB log rotation threshold.
	MetaScanLineLimit = 8 << 20
)

// Event is a single JSON line emitted by kube-migrate-mover to stdout.
type Event struct {
	Kind      string `json:"kind"`
	Bytes     int64  `json:"bytes,omitempty"`
	Percent   int    `json:"percent,omitempty"`
	RateBps   int64  `json:"rateBps,omitempty"`
	ElapsedMs int64  `json:"elapsedMs,omitempty"`
	SyncMs    int64  `json:"syncMs,omitempty"`
}

// Encode serializes an event as a single JSON line without a trailing newline.
func (e Event) Encode() ([]byte, error) {
	return json.Marshal(e)
}

// ParseLine parses a JSON event line emitted by kube-migrate-mover.
func ParseLine(line string) (Event, bool) {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return Event{}, false
	}
	var ev Event
	if err := json.Unmarshal([]byte(trimmed), &ev); err != nil {
		return Event{}, false
	}
	if ev.Kind != KindProgress && ev.Kind != KindSummary {
		return Event{}, false
	}
	return ev, true
}

// ParseRsyncProgress2 parses a line produced by `rsync --info=progress2`
// (for example: "1,234,567  42%  120.50MB/s    0:00:08 (xfr#12, to-chk=5/20)").
func ParseRsyncProgress2(line string) (Event, bool) {
	fields := strings.Fields(strings.TrimSpace(line))
	if len(fields) < 3 {
		return Event{}, false
	}
	if !strings.HasSuffix(fields[1], "%") {
		return Event{}, false
	}
	pct, err := strconv.Atoi(strings.TrimSuffix(fields[1], "%"))
	if err != nil || pct < 0 || pct > 100 {
		return Event{}, false
	}
	transferred, ok := parseByteCount(fields[0])
	if !ok {
		return Event{}, false
	}
	rateBps, ok := parseRateBps(fields[2])
	if !ok {
		return Event{}, false
	}
	return Event{
		Kind:    KindProgress,
		Bytes:   transferred,
		Percent: pct,
		RateBps: rateBps,
	}, true
}

func parseByteCount(raw string) (int64, bool) {
	clean := strings.ReplaceAll(raw, ",", "")
	if n, err := strconv.ParseInt(clean, 10, 64); err == nil && n >= 0 {
		return n, true
	}
	return parseScaledBytes(clean)
}

func parseRateBps(raw string) (int64, bool) {
	if !strings.HasSuffix(raw, "/s") {
		return 0, false
	}
	return parseScaledBytes(strings.TrimSuffix(raw, "/s"))
}

func parseScaledBytes(raw string) (int64, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	suffixes := []struct {
		unit string
		mult float64
	}{
		{"TB", 1e12},
		{"GB", 1e9},
		{"MB", 1e6},
		{"kB", 1e3},
		{"KB", 1e3},
		{"TiB", 1 << 40},
		{"GiB", 1 << 30},
		{"MiB", 1 << 20},
		{"KiB", 1 << 10},
		{"T", 1e12},
		{"G", 1e9},
		{"M", 1e6},
		{"K", 1e3},
		{"B", 1},
	}
	for _, item := range suffixes {
		if strings.HasSuffix(s, item.unit) {
			numStr := strings.TrimSpace(strings.TrimSuffix(s, item.unit))
			v, err := strconv.ParseFloat(numStr, 64)
			if err != nil || v < 0 {
				return 0, false
			}
			return int64(v * item.mult), true
		}
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v < 0 {
		return 0, false
	}
	return int64(v), true
}

// ValidateImage requires the current protocol at packaging and before node cutover.
func ValidateImage(labels map[string]string) error {
	if labels[TransportLabel] != TransportMTLS {
		return fmt.Errorf("要求 mTLS 传输标签 %s=%s", TransportLabel, TransportMTLS)
	}
	if labels[ProtocolLabel] != ProtocolVersion {
		return fmt.Errorf("要求当前协议标签 %s=%s", ProtocolLabel, ProtocolVersion)
	}
	return nil
}
