package buffer

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// CursorManager persists named read cursors to cursors.json using atomic temp-file renames.
type CursorManager struct {
	path    string
	mu      sync.Mutex
	cursors map[string]uint64
}

func newCursorManager(storageDir string) (*CursorManager, error) {
	cm := &CursorManager{
		path:    filepath.Join(storageDir, "cursors.json"),
		cursors: make(map[string]uint64),
	}

	if data, err := os.ReadFile(cm.path); err == nil {
		_ = json.Unmarshal(data, &cm.cursors)
	}

	return cm, nil
}

// GetCursor returns the current sequence ID for cursorGroup.
func (cm *CursorManager) GetCursor(cursorGroup string) uint64 {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.cursors[cursorGroup]
}

// SetCursor monotonically advances and persists the cursor for cursorGroup.
func (cm *CursorManager) SetCursor(cursorGroup string, seqID uint64) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if seqID <= cm.cursors[cursorGroup] {
		return nil
	}
	cm.cursors[cursorGroup] = seqID
	return cm.saveLocked()
}

// clampAbove lowers any cursor greater than max down to max and persists the change.
func (cm *CursorManager) clampAbove(max uint64) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	changed := false
	for group, seq := range cm.cursors {
		if seq > max {
			cm.cursors[group] = max
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return cm.saveLocked()
}

func (cm *CursorManager) saveLocked() error {
	data, err := json.MarshalIndent(cm.cursors, "", "  ")
	if err != nil {
		return err
	}

	tmpPath := cm.path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, cm.path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}
