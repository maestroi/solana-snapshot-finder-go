package snapshot

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/maestroi/solana-snapshot-finder-go/pkg/config"
)

func TestDownloadSnapshotReturnsHTTPStatusErrorWithRetryAfter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "3")
		http.Error(w, "rate limited", http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)

	err := DownloadSnapshot(server.URL, config.Config{SnapshotPath: t.TempDir()}, "snapshot-", 0)

	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("DownloadSnapshot() error = %v, want *HTTPStatusError", err)
	}
	if statusErr.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("StatusCode = %d, want %d", statusErr.StatusCode, http.StatusTooManyRequests)
	}
	if statusErr.RetryAfter != 3*time.Second {
		t.Fatalf("RetryAfter = %v, want %v", statusErr.RetryAfter, 3*time.Second)
	}
}

// downloadIncrementalAgainstLocalFull spins up a server that serves a single
// incremental snapshot with the given base/end slots and seeds dir with a local
// full snapshot at localFullSlot. expectedBaseSlot=0 exercises the normal
// download path (which derives the expected base from disk); a positive value
// exercises the safety path with an explicitly expected remote full base.
func downloadIncrementalAgainstLocalFull(t *testing.T, localFullSlot, incBaseSlot, incEndSlot, expectedBaseSlot int) (dir, incPath string, err error) {
	t.Helper()
	dir = t.TempDir()
	fullName := fmt.Sprintf("snapshot-%d-AbCdEfGhIjKlMnOpQrStUvWx.tar.zst", localFullSlot)
	if writeErr := os.WriteFile(filepath.Join(dir, fullName), []byte("full"), 0644); writeErr != nil {
		t.Fatal(writeErr)
	}

	incName := fmt.Sprintf("incremental-snapshot-%d-%d-AbCdEfGhIjKlMnOpQrStUvWx.tar.zst", incBaseSlot, incEndSlot)
	body := bytes.Repeat([]byte("z"), 2*1024*1024)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Disposition", `attachment; filename="`+incName+`"`)
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)

	cfg := config.Config{
		SnapshotPath:         dir,
		IncrementalThreshold: 100000,
	}
	if expectedBaseSlot > 0 {
		err = DownloadIncrementalSnapshot(server.URL, cfg, incEndSlot, expectedBaseSlot)
	} else {
		err = DownloadSnapshot(server.URL, cfg, "incremental", incEndSlot)
	}

	incPath = filepath.Join(dir, "remote", incName)
	return dir, incPath, err
}

func TestDownloadSnapshotRemovesIncrementalOlderThanLocalFull(t *testing.T) {
	_, incPath, err := downloadIncrementalAgainstLocalFull(t, 1000, 500, 999, 0)

	var validationErr *ValidationError
	if !errors.As(err, &validationErr) {
		t.Fatalf("DownloadSnapshot() error = %v, want *ValidationError", err)
	}
	if _, statErr := os.Stat(incPath); !os.IsNotExist(statErr) {
		t.Fatalf("stale incremental stat error = %v, want file not found", statErr)
	}
}

func TestDownloadSnapshotRemovesIncrementalAheadOfLocalFull(t *testing.T) {
	_, incPath, err := downloadIncrementalAgainstLocalFull(t, 100, 999, 1000, 0)

	var validationErr *ValidationError
	if !errors.As(err, &validationErr) {
		t.Fatalf("DownloadSnapshot() error = %v, want *ValidationError", err)
	}
	if _, statErr := os.Stat(incPath); !os.IsNotExist(statErr) {
		t.Fatalf("ahead incremental stat error = %v, want file not found", statErr)
	}
}

func TestDownloadIncrementalSnapshotKeepsSafetyIncrementalMatchingExpectedRemoteFull(t *testing.T) {
	// Safety mode runs before the newer full lands. The local full is stale, but
	// the incremental is valid because its base exactly matches the remote full
	// slot that FindMatchingIncremental selected.
	_, incPath, err := downloadIncrementalAgainstLocalFull(t, 100, 999, 1000, 999)

	if err != nil {
		t.Fatalf("DownloadIncrementalSnapshot() error = %v, want nil", err)
	}
	if _, statErr := os.Stat(incPath); statErr != nil {
		t.Fatalf("safety incremental stat error = %v, want file present", statErr)
	}
}

func TestDownloadIncrementalSnapshotRejectsWrongExpectedRemoteFull(t *testing.T) {
	_, incPath, err := downloadIncrementalAgainstLocalFull(t, 100, 999, 1000, 998)

	var validationErr *ValidationError
	if !errors.As(err, &validationErr) {
		t.Fatalf("DownloadIncrementalSnapshot() error = %v, want *ValidationError", err)
	}
	if _, statErr := os.Stat(incPath); !os.IsNotExist(statErr) {
		t.Fatalf("mismatched safety incremental stat error = %v, want file not found", statErr)
	}
}

func TestDownloadSnapshotKeepsIncrementalMatchingLocalFull(t *testing.T) {
	_, incPath, err := downloadIncrementalAgainstLocalFull(t, 100, 100, 1000, 0)

	if err != nil {
		t.Fatalf("DownloadSnapshot() error = %v, want nil", err)
	}
	if _, statErr := os.Stat(incPath); statErr != nil {
		t.Fatalf("matching incremental stat error = %v, want file present", statErr)
	}
}

// Real Solana genesis archives are tens of KB (testnet ~20-46KB), not multi-MB.
// The 1MB floor that protects snapshot downloads must not reject genesis.
func TestDownloadGenesisAcceptsSmallArchive(t *testing.T) {
	body := bytes.Repeat([]byte("g"), 20009)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/genesis.tar.bz2" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)

	dir := t.TempDir()
	if err := DownloadGenesis(server.URL, dir); err != nil {
		t.Fatalf("DownloadGenesis() error = %v, want nil for %d-byte genesis", err, len(body))
	}
	got, err := os.ReadFile(filepath.Join(dir, "genesis.tar.bz2"))
	if err != nil {
		t.Fatalf("read genesis: %v", err)
	}
	if len(got) != len(body) {
		t.Fatalf("genesis size = %d, want %d", len(got), len(body))
	}
}
