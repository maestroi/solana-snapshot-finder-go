package snapshot

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/maestroi/solana-snapshot-finder-go/pkg/config"
	"github.com/maestroi/solana-snapshot-finder-go/pkg/rpc"
)

type HTTPStatusError struct {
	StatusCode int
	RetryAfter time.Duration
	URL        string
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("snapshot request returned status %d for %s", e.StatusCode, e.URL)
}

// ValidationError indicates the downloaded file itself failed a content check
// (e.g. slot mismatch) rather than a transport/HTTP failure. Callers should
// not treat the source host as permanently bad for this - it may just have
// served a snapshot that's stale relative to what we already have locally.
type ValidationError struct {
	msg string
}

func (e *ValidationError) Error() string {
	return e.msg
}

// NewValidationError constructs a ValidationError for callers/tests outside
// this package that need to simulate a content-validation failure.
func NewValidationError(msg string) *ValidationError {
	return &ValidationError{msg: msg}
}

type ProgressWriter struct {
	TotalBytes   int64
	Downloaded   int64
	LastLoggedAt time.Time
	StartTime    time.Time
}

func (pw *ProgressWriter) Write(p []byte) (int, error) {
	n := len(p)
	atomic.AddInt64(&pw.Downloaded, int64(n))

	now := time.Now()
	elapsed := now.Sub(pw.StartTime).Seconds()

	// Log progress every 3 seconds
	if now.Sub(pw.LastLoggedAt) >= 3*time.Second {
		pw.LastLoggedAt = now
		speed := float64(pw.Downloaded) / 1024 / 1024 / elapsed // MB/s
		percentage := (float64(pw.Downloaded) / float64(pw.TotalBytes)) * 100

		// Calculate estimated time remaining
		remainingBytes := pw.TotalBytes - pw.Downloaded
		remainingSeconds := float64(remainingBytes) / (float64(pw.Downloaded) / elapsed)
		var timeLeftStr string
		if remainingSeconds < 60 {
			timeLeftStr = fmt.Sprintf("%.0f seconds", remainingSeconds)
		} else {
			minutes := int(remainingSeconds / 60)
			seconds := int(remainingSeconds) % 60
			timeLeftStr = fmt.Sprintf("%d minutes, %d seconds", minutes, seconds)
		}

		log.Printf("Download progress: %.2f%% (%.2f MB/s) - Downloaded: %d bytes of %d bytes - Time remaining: %s",
			percentage, speed, pw.Downloaded, pw.TotalBytes, timeLeftStr)
	}
	return n, nil
}

func DownloadGenesis(rpcAddress, snapshotPath string) error {
	tmpDir := filepath.Join(snapshotPath, "tmp")
	if err := os.MkdirAll(tmpDir, os.ModePerm); err != nil {
		return fmt.Errorf("failed to create TMP directory: %v", err)
	}

	genesisURL := fmt.Sprintf("%s/genesis.tar.bz2", rpcAddress)
	_, _, err := writeSnapshotToFile(genesisURL, tmpDir, snapshotPath, true)
	if err != nil {
		return fmt.Errorf("failed to download genesis snapshot: %w", err)
	}

	return nil
}

// copyFile is the fallback path for the rare case tmp and dst live on different
// filesystems (os.Rename returns EXDEV), so it can't just be a rename.
func copyFile(src, dst string) error {
	srcFile, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("failed to open temp file for copying: %v", err)
	}
	defer srcFile.Close()

	dstFile, err := os.OpenFile(dst, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("failed to create destination file: %v", err)
	}
	defer dstFile.Close()

	if _, err := io.Copy(dstFile, srcFile); err != nil {
		return fmt.Errorf("failed to copy file to final location: %v", err)
	}
	return dstFile.Sync()
}

func writeSnapshotToFile(snapshotURL, tmpDir, baseDir string, genesis bool) (string, int64, error) {
	// Ensure the temporary directory exists
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return "", 0, fmt.Errorf("failed to create temporary directory %s: %v", tmpDir, err)
	}
	log.Printf("Created/verified tmp directory: %s", tmpDir)

	// Initiate the download
	resp, err := http.Get(snapshotURL)
	if err != nil {
		return "", 0, fmt.Errorf("failed to fetch snapshot: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		retryAfter, _ := rpc.ParseRetryAfter(resp.Header, time.Now())
		return "", 0, &HTTPStatusError{
			StatusCode: resp.StatusCode,
			RetryAfter: retryAfter,
			URL:        snapshotURL,
		}
	}

	// Abort early if Content-Length says we don't have enough free space
	if resp.ContentLength > 0 {
		ok, err := CheckDiskSpaceForDownload(baseDir, uint64(resp.ContentLength))
		if err != nil {
			log.Printf("Warning: Could not verify disk space: %v", err)
		} else if !ok {
			return "", 0, fmt.Errorf("insufficient disk space for download of %s", FormatBytes(uint64(resp.ContentLength)))
		}
	}

	// Get the final URL after redirects
	finalURL := resp.Request.URL.String()
	fileName := filepath.Base(finalURL)
	log.Printf("Original final URL: %s", finalURL)
	log.Printf("Original filename from final URL: %s", fileName)

	if fileName == "" {
		return "", 0, fmt.Errorf("invalid file name parsed from URL: %s", finalURL)
	}

	// Extract the slot and hash from the response headers or URL
	if contentDisposition := resp.Header.Get("Content-Disposition"); contentDisposition != "" {
		if strings.Contains(contentDisposition, "filename=") {
			fileName = strings.Split(contentDisposition, "filename=")[1]
			fileName = strings.Trim(fileName, `"'`)
			log.Printf("Filename from Content-Disposition: %s", fileName)
		}
	}

	// Define paths for temporary and final files
	tmpFilePath := filepath.Join(tmpDir, "tmp-"+fileName)
	log.Printf("Temporary file path: %s", tmpFilePath)

	var finalFilePath string
	if genesis {
		finalFilePath = filepath.Join(baseDir, fileName)
	} else {
		remoteFilePath := filepath.Join(baseDir, "remote")
		if err := os.MkdirAll(remoteFilePath, 0755); err != nil {
			return "", 0, fmt.Errorf("failed to create remote directory %s: %v", remoteFilePath, err)
		}
		log.Printf("Created/verified remote directory: %s", remoteFilePath)
		finalFilePath = filepath.Join(remoteFilePath, fileName)
	}
	log.Printf("Final file path: %s", finalFilePath)

	// Create a temporary file for download
	tmpFile, err := os.Create(tmpFilePath)
	if err != nil {
		return "", 0, fmt.Errorf("failed to create temporary file %s: %v", tmpFilePath, err)
	}
	log.Printf("Created temporary file: %s", tmpFilePath)

	// Track download progress
	pw := &ProgressWriter{
		TotalBytes:   resp.ContentLength,
		StartTime:    time.Now(),
		LastLoggedAt: time.Now(),
	}

	// Download to temporary file
	totalBytes, err := io.Copy(io.MultiWriter(tmpFile, pw), resp.Body)
	if err != nil {
		log.Printf("Error during download: %v", err)
		return "", 0, fmt.Errorf("error during snapshot download: %v", err)
	}
	tmpFile.Close()
	log.Printf("Download completed to temporary file. Size: %d bytes", totalBytes)

	// Full/incremental snapshots are hundreds of MB; genesis.tar.bz2 is tens of KB
	// (testnet ~20-46KB). Applying the 1MB floor to genesis rejects real archives.
	minBytes := int64(1 << 20) // 1 MiB
	if genesis {
		minBytes = 1024 // reject empty/HTML error bodies, not real genesis
	}
	if totalBytes < minBytes {
		os.Remove(tmpFilePath)
		return "", 0, fmt.Errorf("downloaded file is too small (%d bytes), likely an error response", totalBytes)
	}

	// Move into place. Rename is instant (same filesystem, both under snapshotPath) -
	// avoids reading and writing the whole multi-GB file a second time.
	if err := os.Rename(tmpFilePath, finalFilePath); err != nil {
		log.Printf("Rename failed (%v), falling back to copy", err)
		if err := copyFile(tmpFilePath, finalFilePath); err != nil {
			return "", 0, err
		}
		os.Remove(tmpFilePath)
	}
	log.Printf("Moved to final location: %s", finalFilePath)

	// Verify the final file exists
	if _, err := os.Stat(finalFilePath); err != nil {
		return "", 0, fmt.Errorf("final file does not exist after copy: %v", err)
	}
	log.Printf("Verified final file exists: %s", finalFilePath)

	// Print final progress
	speed := float64(totalBytes) / 1024 / 1024 / time.Since(pw.StartTime).Seconds()
	log.Printf("Download completed: %s | Speed: %.2f MB/s", finalFilePath, speed)
	return finalFilePath, totalBytes, nil
}

func validateDownloadedIncremental(cfg config.Config, finalPath string, referenceSlot, expectedBaseSlot int) error {
	slotStart, slotEnd, err := ExtractIncrementalSnapshotSlots(finalPath)
	if err != nil {
		_ = os.Remove(finalPath)
		return &ValidationError{msg: fmt.Sprintf("failed to extract slots from incremental snapshot: %v", err)}
	}

	if referenceSlot-slotEnd > cfg.IncrementalThreshold {
		log.Printf("Warning: Incremental snapshot might be old, but keeping it anyway")
	}

	if expectedBaseSlot <= 0 {
		_, expectedBaseSlot, err = findRecentFullSnapshot(cfg.SnapshotPath, referenceSlot, 0)
		if err != nil {
			_ = os.Remove(finalPath)
			return &ValidationError{msg: fmt.Sprintf("could not determine expected full snapshot base: %v", err)}
		}
	}

	if slotStart != expectedBaseSlot {
		log.Printf("Incremental base slot %d does not match expected full snapshot slot %d — removing and failing attempt", slotStart, expectedBaseSlot)
		_ = os.Remove(finalPath)
		return &ValidationError{msg: fmt.Sprintf("incremental base slot %d != expected full slot %d", slotStart, expectedBaseSlot)}
	}

	return nil
}

// DownloadSnapshot downloads a full snapshot or a normal incremental snapshot.
// Normal incrementals are validated against the newest full snapshot already on disk.
func DownloadSnapshot(rpcAddress string, cfg config.Config, snapshotType string, referenceSlot int) error {
	return downloadSnapshot(rpcAddress, cfg, snapshotType, referenceSlot, 0)
}

// DownloadIncrementalSnapshot downloads an incremental snapshot that must match
// the explicitly supplied full snapshot base. This is used by safety mode when
// the matching full snapshot has not landed on disk yet.
func DownloadIncrementalSnapshot(rpcAddress string, cfg config.Config, referenceSlot, expectedBaseSlot int) error {
	if expectedBaseSlot <= 0 {
		return fmt.Errorf("expected incremental base slot must be greater than zero")
	}
	return downloadSnapshot(rpcAddress, cfg, "incremental-", referenceSlot, expectedBaseSlot)
}

func downloadSnapshot(rpcAddress string, cfg config.Config, snapshotType string, referenceSlot, expectedBaseSlot int) error {
	log.Printf("Downloading %s snapshot from %s", snapshotType, rpcAddress)

	start := time.Now()

	// Define the TMP directory
	tmpDir := filepath.Join(cfg.SnapshotPath, "tmp")
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return fmt.Errorf("failed to create TMP directory: %v", err)
	}

	// Ensure remote directory exists with proper permissions
	remoteDir := filepath.Join(cfg.SnapshotPath, "remote")
	if err := os.MkdirAll(remoteDir, 0755); err != nil {
		return fmt.Errorf("failed to create remote directory: %v", err)
	}
	log.Printf("Ensured remote directory exists: %s", remoteDir)

	// Get existing snapshot slot if it exists
	var existingSlot int
	var existingSnapshotPath string
	if strings.HasPrefix(snapshotType, "snapshot-") {
		var err error
		existingSnapshotPath, existingSlot, err = findRecentFullSnapshot(cfg.SnapshotPath, referenceSlot, 0)
		if err == nil {
			log.Printf("Found existing full snapshot: %s (Slot: %d)", existingSnapshotPath, existingSlot)
		}
	}

	// Try both .tar.bz2 and .tar.zst extensions
	var finalPath string
	var sizeBytes int64
	downloadErr := fmt.Errorf("no extension returned HTTP 200 from %s", rpcAddress)

	rpcBase := strings.TrimRight(rpcAddress, "/")
	if !strings.HasPrefix(rpcBase, "http://") && !strings.HasPrefix(rpcBase, "https://") {
		rpcBase = "http://" + rpcBase
	}

	// NOTE: no HEAD pre-check here. The node was already probed (health, snapshot
	// availability, speed) during evaluation, so an extra HEAD right before the
	// real download just doubles our request rate against the same IP and risks
	// tripping the node's own rate limiter (429) right when we need it most.
	extensions := []string{".tar.bz2", ".tar.zst"}
	for _, ext := range extensions {
		var snapshotURL string
		if strings.HasPrefix(snapshotType, "incremental") {
			snapshotURL = fmt.Sprintf("%s/incremental-snapshot%s", rpcBase, ext)
		} else {
			snapshotURL = fmt.Sprintf("%s/snapshot%s", rpcBase, ext)
		}
		log.Printf("Trying URL: %s", snapshotURL)

		finalPath, sizeBytes, downloadErr = writeSnapshotToFile(snapshotURL, tmpDir, cfg.SnapshotPath, false)
		if downloadErr != nil {
			log.Printf("Failed to download with %s extension: %v", ext, downloadErr)
			var statusErr *HTTPStatusError
			if errors.As(downloadErr, &statusErr) && statusErr.StatusCode == http.StatusTooManyRequests {
				return fmt.Errorf("failed to download snapshot: %w", downloadErr)
			}
			continue
		}

		// For full snapshots, only now do we know the real slot (from the downloaded
		// file's name) - if it's not newer than what we already have, discard it.
		if strings.HasPrefix(snapshotType, "snapshot-") {
			remoteSlot, err := ExtractFullSnapshotSlot(filepath.Base(finalPath))
			if err != nil {
				log.Printf("Warning: downloaded file doesn't match full snapshot naming: %v", err)
				os.Remove(finalPath)
				downloadErr = err
				continue
			}
			if cfg.MaxSlot > 0 {
				if int64(remoteSlot) > cfg.MaxSlot {
					log.Printf("Remote snapshot (slot %d) exceeds max_slot %d. Discarding.", remoteSlot, cfg.MaxSlot)
					os.Remove(finalPath)
					downloadErr = fmt.Errorf("remote snapshot slot %d exceeds max_slot %d", remoteSlot, cfg.MaxSlot)
					continue
				}
			} else if existingSlot > 0 && remoteSlot <= existingSlot {
				log.Printf("Remote snapshot (slot %d) is not newer than existing snapshot (slot %d). Discarding.",
					remoteSlot, existingSlot)
				os.Remove(finalPath)
				return nil
			}
		}

		log.Printf("Successfully downloaded snapshot to: %s", finalPath)
		break
	}

	if downloadErr != nil {
		return fmt.Errorf("failed to download snapshot with any extension: %w", downloadErr)
	}

	// Verify the file exists in the remote directory
	if _, err := os.Stat(finalPath); err != nil {
		return fmt.Errorf("snapshot file not found after download: %v", err)
	}
	log.Printf("Verified snapshot exists at: %s", finalPath)

	// Verify the downloaded snapshot without removing files
	if strings.HasPrefix(snapshotType, "snapshot-") {
		downloadedSlot, err := ExtractFullSnapshotSlot(finalPath)
		if err != nil {
			log.Printf("Warning: Failed to extract slot from downloaded snapshot: %v", err)
			return nil
		}

		// Double-check that downloaded slot matches what we expected
		if cfg.MaxSlot > 0 {
			if int64(downloadedSlot) > cfg.MaxSlot {
				log.Printf("Warning: Downloaded snapshot (slot %d) exceeds max_slot %d. Removing.",
					downloadedSlot, cfg.MaxSlot)
				if err := os.Remove(finalPath); err != nil {
					log.Printf("Warning: Failed to remove out-of-range downloaded snapshot: %v", err)
				}
				return fmt.Errorf("downloaded snapshot slot %d exceeds max_slot %d", downloadedSlot, cfg.MaxSlot)
			}
		} else if existingSlot > 0 && downloadedSlot <= existingSlot {
			log.Printf("Warning: Downloaded snapshot (slot %d) is not newer than existing snapshot (slot %d). Removing redundant download.",
				downloadedSlot, existingSlot)
			// Remove the downloaded file since it's not newer
			if err := os.Remove(finalPath); err != nil {
				log.Printf("Warning: Failed to remove redundant downloaded snapshot: %v", err)
			}
			return nil
		}

		if cfg.MaxSlot <= 0 && downloadedSlot < referenceSlot-cfg.FullThreshold {
			log.Printf("Warning: Downloaded snapshot might be old, but keeping it anyway")
		}
	} else {
		if err := validateDownloadedIncremental(cfg, finalPath, referenceSlot, expectedBaseSlot); err != nil {
			return err
		}
	}

	duration := time.Since(start)
	seconds := int(duration.Seconds())
	if seconds < 60 {
		log.Printf("%s snapshot saved to: %s | Time: %d seconds | Size: %.2f MB",
			snapshotType, finalPath, seconds, float64(sizeBytes)/(1024*1024))
	} else {
		log.Printf("%s snapshot saved to: %s | Time: %d minutes, %d seconds | Size: %.2f MB",
			snapshotType, finalPath, seconds/60, seconds%60, float64(sizeBytes)/(1024*1024))
	}

	return nil
}
