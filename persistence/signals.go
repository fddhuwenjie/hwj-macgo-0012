package persistence

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
)

// Open initializes the memory store.
func (m *MemoryStore) Open(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.data == nil {
		m.data = make(map[string]map[string]interface{})
	}
	return nil
}

// Durability reports the persistence durability level.
func (m *MemoryStore) Durability() string {
	return "volatile"
}

// IntegrityCheck performs a basic consistency check over the store.
func (m *MemoryStore) IntegrityCheck(ctx context.Context) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.data == nil {
		return errors.New("memory store data map is nil")
	}
	for coll, items := range m.data {
		if items == nil {
			return errors.New("collection " + coll + " has nil map")
		}
	}
	return nil
}

// WriteDurableSnapshot stores a checksummed snapshot through a temporary file
// and atomic rename. It is used by recovery checkpoints and keeps the local
// persistence contract explicit even when the in-memory store is selected.
func WriteDurableSnapshot(path string, payload []byte) error {
	if path == "" {
		return errors.New("snapshot path is empty")
	}
	checksum := sha256.Sum256(payload)
	record := make([]byte, 0, len(checksum)+len(payload))
	record = append(record, checksum[:]...)
	record = append(record, payload...)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".snapshot-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(record); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

// OpenSnapshot exposes the durable checkpoint through the same file contract
// used by recovery callers.
func OpenSnapshot(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY, 0)
}
