package nodemigrate

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"
)

// NewCheckpointWriter coalesces observation-only updates for one locked task.
// Transaction changes remain synchronous and durable before a report is published.
// The caller serializes state mutations and calls; no background writes occur.
func NewCheckpointWriter(path string, warn func(error)) func(*State) error {
	var previous [sha256.Size]byte
	var persisted, reportFailed bool
	return func(state *State) error {
		if state == nil {
			return errors.New("迁移状态未初始化")
		}
		transaction := *state
		transaction.ActiveStage = nil
		transaction.Events = nil
		transaction.UpdatedAt = time.Time{}
		data, err := json.Marshal(&transaction)
		if err != nil {
			return err
		}
		fingerprint := sha256.Sum256(data)
		if !persisted || fingerprint != previous {
			if err := SaveState(path, state); err != nil {
				persisted = false
				return err
			}
			previous, persisted = fingerprint, true
		} else {
			state.UpdatedAt = time.Now().UTC()
		}
		err = SaveReport(path, state)
		if err != nil && !reportFailed && warn != nil {
			warn(err)
		}
		reportFailed = err != nil
		return nil
	}
}
