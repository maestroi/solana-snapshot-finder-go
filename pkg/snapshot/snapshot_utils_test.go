package snapshot

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLocalFullSlotPicksNewestAcrossDirs(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "remote"), 0755); err != nil {
		t.Fatal(err)
	}
	for path, content := range map[string]string{
		filepath.Join(dir, "snapshot-100-AbC.tar.zst"):                 "x",
		filepath.Join(dir, "remote", "snapshot-250-DeF.tar.zst"):       "x",
		filepath.Join(dir, "incremental-snapshot-250-300-GhI.tar.zst"): "x",
	} {
		if err := os.WriteFile(path, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}

	slot, err := LocalFullSlot(dir)
	if err != nil || slot != 250 {
		t.Fatalf("LocalFullSlot() = %d, %v; want 250, nil", slot, err)
	}
}

func TestLocalFullSlotErrorsWhenNoFullSnapshot(t *testing.T) {
	if _, err := LocalFullSlot(t.TempDir()); err == nil {
		t.Fatal("expected error when no full snapshot exists")
	}
}
