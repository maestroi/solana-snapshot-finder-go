package main

import (
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/maestroi/solana-snapshot-finder-go/pkg/rpc"
	"github.com/maestroi/solana-snapshot-finder-go/pkg/snapshot"
)

func TestRecordDownloadFailureExcludesHostAndKeepsRetryAfter(t *testing.T) {
	cooldown := &rpc.HostCooldown{}
	statusErr := &snapshot.HTTPStatusError{
		StatusCode: http.StatusTooManyRequests,
		RetryAfter: 4 * time.Second,
		URL:        "http://limited/snapshot.tar.zst",
	}

	recordDownloadFailure(cooldown, "http://limited", fmt.Errorf("download failed: %w", statusErr))

	if !cooldown.IsExcluded("http://limited") {
		t.Fatal("recordDownloadFailure() did not exclude failed host")
	}
	if cooldown.RetryAfter != 4*time.Second {
		t.Fatalf("RetryAfter = %v, want %v", cooldown.RetryAfter, 4*time.Second)
	}
}

func TestRecordDownloadFailureDoesNotExcludeOnValidationError(t *testing.T) {
	cooldown := &rpc.HostCooldown{}
	valErr := snapshot.NewValidationError("incremental base slot 1 < full slot 2")

	recordDownloadFailure(cooldown, "http://safety-node", fmt.Errorf("validate: %w", valErr))

	if cooldown.IsExcluded("http://safety-node") {
		t.Fatal("recordDownloadFailure() excluded host on validation error, want no exclusion")
	}
}

func TestRecordDownloadFailureExcludesHardFailure(t *testing.T) {
	cooldown := &rpc.HostCooldown{}

	recordDownloadFailure(cooldown, "http://broken", errors.New("connection reset"))

	if !cooldown.IsExcluded("http://broken") {
		t.Fatal("recordDownloadFailure() did not exclude failed host")
	}
}

func TestWaitForRetrySleepsOnceAndClearsDelay(t *testing.T) {
	cooldown := &rpc.HostCooldown{RetryAfter: 3 * time.Second}
	var slept time.Duration

	waitForRetry(cooldown, func(delay time.Duration) {
		slept = delay
	})

	if slept != 3*time.Second {
		t.Fatalf("slept for %v, want %v", slept, 3*time.Second)
	}
	if cooldown.RetryAfter != 0 {
		t.Fatalf("RetryAfter = %v, want 0", cooldown.RetryAfter)
	}
}

func TestHandleSafetyDownloadFailureExcludesWaitsAndRotates(t *testing.T) {
	results := []rpc.NodeEvaluationResult{
		{RPC: "http://limited", Speed: 100, Status: "good"},
		{RPC: "http://other", Speed: 80, Status: "good"},
	}
	cooldown := &rpc.HostCooldown{}
	statusErr := &snapshot.HTTPStatusError{
		StatusCode: http.StatusTooManyRequests,
		RetryAfter: 4 * time.Second,
		URL:        "http://limited/incremental-snapshot.tar.zst",
	}
	var slept time.Duration

	next := handleSafetyDownloadFailure(
		results,
		cooldown,
		"http://limited",
		"http://limited",
		statusErr,
		func(delay time.Duration) { slept = delay },
	)

	if next != "http://other" {
		t.Fatalf("next RPC = %q, want %q", next, "http://other")
	}
	if !cooldown.IsExcluded("http://limited") {
		t.Fatal("failed safety host was not excluded")
	}
	if slept != 4*time.Second {
		t.Fatalf("slept for %v, want %v", slept, 4*time.Second)
	}
}

func TestChooseIncrementalSourceUsesNodeMatchingLocalFull(t *testing.T) {
	var gotFull, gotMinEnd int
	src := chooseIncrementalSource(500, 10000, 1000, func(fullSlot, minEndSlot int) (*rpc.IncrementalInfo, error) {
		gotFull, gotMinEnd = fullSlot, minEndSlot
		return &rpc.IncrementalInfo{NodeRPC: "http://match", BaseSlot: 500, EndSlot: 9990}, nil
	})

	if src != "http://match" {
		t.Fatalf("source = %q, want http://match", src)
	}
	if gotFull != 500 || gotMinEnd != 9000 {
		t.Fatalf("finder called with full=%d minEnd=%d, want 500/9000", gotFull, gotMinEnd)
	}
}

func TestChooseIncrementalSourceReturnsEmptyWhenNoMatch(t *testing.T) {
	src := chooseIncrementalSource(500, 10000, 1000, func(int, int) (*rpc.IncrementalInfo, error) {
		return nil, errors.New("no incremental with base slot 500 found")
	})

	if src != "" {
		t.Fatalf("source = %q, want empty so the caller downloads a new full snapshot", src)
	}
}
