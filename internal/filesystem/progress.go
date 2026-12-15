package filesystem

import (
	"sync/atomic"
	"time"
)

const (
	ScanProgressKind    = "scan-progress"
	ScanProgressVersion = 1
)

// ScanProgress counts logical bytes read from regular files, including cache hits.
type ScanProgress struct {
	Kind      string `json:"kind"`
	Version   int    `json:"version"`
	ReadBytes uint64 `json:"readBytes"`
	Entries   uint64 `json:"entries"`
	RateBPS   uint64 `json:"rateBps"`
}

type scanCounters struct {
	bytes   atomic.Uint64
	entries atomic.Uint64
}

func (c *scanCounters) watch(report func(ScanProgress)) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		previous := time.Now()
		var lastBytes, lastEntries uint64
		sample := func(now time.Time) {
			read, entries := c.bytes.Load(), c.entries.Load()
			if read != lastBytes || entries != lastEntries {
				elapsed := max(now.Sub(previous), time.Millisecond)
				report(ScanProgress{
					Kind: ScanProgressKind, Version: ScanProgressVersion,
					ReadBytes: read, Entries: entries, RateBPS: uint64(float64(read-lastBytes) / elapsed.Seconds()),
				})
			}
			previous, lastBytes, lastEntries = now, read, entries
		}
		for {
			select {
			case <-ticker.C:
				sample(time.Now())
			case <-stop:
				sample(time.Now())
				return
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}
