package main

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/maestroi/solana-snapshot-finder-go/pkg/config"
	"github.com/maestroi/solana-snapshot-finder-go/pkg/rpc"
	"github.com/maestroi/solana-snapshot-finder-go/pkg/snapshot"
)

// cleanupFailedDownloads removes failed downloads and temporary files to enable clean retries
func cleanupFailedDownloads(snapshotPath string) {
	log.Println("Cleaning up failed downloads...")

	// Clean up tmp directory
	tmpDir := filepath.Join(snapshotPath, "tmp")
	if err := os.RemoveAll(tmpDir); err != nil {
		log.Printf("Warning: Failed to clean tmp directory: %v", err)
	}

	// Clean up partial downloads in remote directory
	remoteDir := filepath.Join(snapshotPath, "remote")
	if err := filepath.Walk(remoteDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil // Skip files we can't access
		}

		// Remove partial downloads (files that might be corrupted)
		if !info.IsDir() {
			fileName := info.Name()
			if strings.HasPrefix(fileName, "tmp-") || strings.HasPrefix(fileName, "backup-") {
				if err := os.Remove(path); err != nil {
					log.Printf("Warning: Failed to remove partial file %s: %v", fileName, err)
				} else {
					log.Printf("Removed partial file: %s", fileName)
				}
			}
		}
		return nil
	}); err != nil {
		log.Printf("Warning: Failed to walk remote directory: %v", err)
	}

	// Recreate tmp directory
	if err := os.MkdirAll(tmpDir, os.ModePerm); err != nil {
		log.Printf("Warning: Failed to recreate tmp directory: %v", err)
	}

	log.Println("Cleanup completed, ready for retry")
}

func recordDownloadFailure(cooldown *rpc.HostCooldown, rpcAddress string, err error) {
	var statusErr *snapshot.HTTPStatusError
	if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusTooManyRequests {
		log.Printf("Cooldown: excluding %s (HTTP 429, Retry-After: %s)", rpcAddress, statusErr.RetryAfter)
		cooldown.MarkRetryAfter(rpcAddress, statusErr.RetryAfter)
		return
	}
	// Content validation failures (e.g. incremental base-slot mismatch) are not
	// evidence the host is bad - don't permanently exclude it, just let the
	// caller rotate to the next RPC (or retry the same one) for this attempt.
	var validationErr *snapshot.ValidationError
	if errors.As(err, &validationErr) {
		log.Printf("Validation failed for %s (%s) - rotating without excluding host", rpcAddress, err.Error())
		return
	}
	log.Printf("Cooldown: excluding %s (%s)", rpcAddress, err.Error())
	cooldown.Mark(rpcAddress, err.Error())
}

func waitForRetry(cooldown *rpc.HostCooldown, sleep func(time.Duration)) {
	if cooldown.RetryAfter <= 0 {
		return
	}
	delay := cooldown.RetryAfter
	cooldown.RetryAfter = 0
	log.Printf("Rate limited; waiting %s before next download attempt", delay)
	sleep(delay)
}

func handleSafetyDownloadFailure(
	results []rpc.NodeEvaluationResult,
	cooldown *rpc.HostCooldown,
	currentRPC string,
	failedRPC string,
	err error,
	sleep func(time.Duration),
) string {
	recordDownloadFailure(cooldown, failedRPC, err)
	nextRPC := currentRPC
	if next := rpc.SelectNextRPC(results, cooldown); next != "" {
		nextRPC = next
	}
	if nextRPC != currentRPC {
		log.Printf("Switching from %s to %s", currentRPC, nextRPC)
	}
	waitForRetry(cooldown, sleep)
	return nextRPC
}

func fullSlotForRPC(results []rpc.NodeEvaluationResult, rpcAddr string) int {
	for _, r := range results {
		if r.RPC == rpcAddr && r.FullSlot > 0 {
			return r.FullSlot
		}
	}
	return 0
}

const (
	incrementalProbeWorkers = 5
	incrementalProbeTimeout = 3 * time.Second
)

type incrementalFinder func(fullSlot, minEndSlot int) (*rpc.IncrementalInfo, error)

// chooseIncrementalSource picks the node to fetch an incremental from when we
// already hold a fresh full snapshot and only need a newer incremental. Remote
// incrementals are built on the remote's own full snapshot, so only one whose base
// slot equals our local full is usable. Returns "" when no node has one, in which
// case the caller must download a new full snapshot instead.
func chooseIncrementalSource(localFullSlot, referenceSlot, incrementalThreshold int, find incrementalFinder) string {
	info, err := find(localFullSlot, referenceSlot-incrementalThreshold)
	if err != nil {
		log.Printf("No node has a fresh incremental matching local full snapshot %d: %v", localFullSlot, err)
		return ""
	}
	log.Printf("Selected incremental from %s (base=%d, end=%d) matching local full snapshot %d",
		info.NodeRPC, info.BaseSlot, info.EndSlot, localFullSlot)
	return info.NodeRPC
}

// processSnapshots manages the snapshot download process
func processSnapshots(cfg config.Config) {
	// Create snapshot directory if it doesn't exist
	if err := os.MkdirAll(cfg.SnapshotPath, os.ModePerm); err != nil {
		log.Fatalf("Failed to create snapshot directory: %v", err)
	}

	// Create tmp directory if it doesn't exist
	tmpDir := filepath.Join(cfg.SnapshotPath, "tmp")
	if err := os.MkdirAll(tmpDir, os.ModePerm); err != nil {
		log.Fatalf("Failed to create TMP directory: %v", err)
	}

	// Create remote directory if it doesn't exist
	remoteDir := filepath.Join(cfg.SnapshotPath, "remote")
	if err := os.MkdirAll(remoteDir, os.ModePerm); err != nil {
		log.Fatalf("Failed to create remote directory: %v", err)
	}

	snapshot.LogDiskSpace(cfg.SnapshotPath)

	// Get highest snapshot slots from RPC, trying each configured endpoint in order
	endpoints := cfg.RPCEndpoints()
	var referenceSlot int
	if slots, err := rpc.GetHighestSnapshotSlotsFromAny(endpoints); err == nil {
		// Use the incremental slot as reference since it's typically higher
		referenceSlot = slots.Incremental
		log.Printf("Snapshot slots - Full: %d, Incremental: %d (using incremental: %d as reference)",
			slots.Full, slots.Incremental, referenceSlot)
	} else {
		log.Printf("Failed to get highest snapshot slots, falling back to getSlot: %v", err)
		// Fallback to the original getSlot method if getHighestSnapshotSlots fails
		referenceSlot, err = rpc.GetReferenceSlotFromAny(endpoints)
		if err != nil {
			log.Fatalf("Failed to get reference slot: %v", err)
		}
		log.Printf("Reference slot (fallback): %d", referenceSlot)
	}

	// Check if we need new snapshots
	needFull, needIncremental := snapshot.ManageSnapshots(cfg, referenceSlot)

	// Historical mode: always fetch a full snapshot at or before max_slot.
	if cfg.MaxSlot > 0 {
		log.Printf("Filtering for snapshots with slot <= %d", cfg.MaxSlot)
		needFull = true
		needIncremental = false
	}

	// If no snapshots are needed and genesis is present, exit successfully
	if !needFull && !needIncremental && snapshot.IsGenesisPresent(cfg.SnapshotPath) {
		log.Println("All snapshots are up to date. Exiting...")
		return
	}

	// Fetch RPC nodes if needed
	nodes := rpc.FetchRPCNodes(cfg)
	if len(nodes) == 0 {
		log.Fatal("No RPC nodes available.")
	}

	if warm := rpc.LoadWarmStartRPCs(cfg.SnapshotPath, cfg.WarmStartMinNodes); len(warm) > 0 {
		log.Printf("Warm-start: prioritizing %d cached good/slow nodes", len(warm))
		nodes = rpc.PrioritizeNodes(nodes, warm)
	} else {
		log.Printf("Warm-start: skipped (need >= %d good/slow in nodes_attempt_*.json)", cfg.WarmStartMinNodes)
	}

	// Evaluate nodes with retry logic and relaxed requirements
	var results []rpc.NodeEvaluationResult
	var bestRPC string
	var outputFile string

	// Probe and speed-test once, then only re-score the stored measurements as
	// speed and latency requirements are relaxed.
	log.Println("Phase: evaluate — probe, shortlist, and speed-test (single pass)")
	results = rpc.EvaluateNodesWithVersions(nodes, cfg, referenceSlot)
	log.Println("Phase: select — choosing download RPC from evaluation results")
	for attempt := 1; attempt <= cfg.MaxRelaxationAttempts; attempt++ {
		log.Printf("Evaluating nodes - Attempt %d/%d", attempt, cfg.MaxRelaxationAttempts)

		if attempt > 1 {
			attemptCfg := rpc.RelaxedConfigForAttempt(cfg, attempt)
			results = rpc.ReclassifyResults(results, attemptCfg, referenceSlot)
		}

		rpc.SummarizeResultsWithVersions(results)

		// Historical mode: keep only nodes with the newest FullSlot <= max_slot
		if cfg.MaxSlot > 0 {
			results = rpc.FilterResultsByMaxSlot(results, cfg.MaxSlot)
		}

		// Save good and slow nodes to file
		outputFile = filepath.Join(cfg.SnapshotPath, fmt.Sprintf("nodes_attempt_%d.json", attempt))
		rpc.DumpGoodAndSlowNodesToFile(results, outputFile)

		// Try to select best RPC
		bestRPC = rpc.SelectBestRPC(results)
		if bestRPC != "" {
			log.Printf("Found suitable RPC on attempt %d: %s", attempt, bestRPC)
			break
		}

		if attempt < cfg.MaxRelaxationAttempts {
			log.Printf("No suitable RPC found on attempt %d. Relaxing requirements and retrying...", attempt)
			time.Sleep(time.Duration(cfg.SleepBeforeRetry) * time.Second)
		}
	}

	if bestRPC == "" {
		// After exhausting all relaxation attempts, fall back to the best available node
		log.Printf("No good nodes found after %d attempts. Falling back to best available node...", cfg.MaxRelaxationAttempts)

		// Use the results from the last attempt to find the best available node
		var bestAvailableNode struct {
			rpc   string
			speed float64
		}

		for _, result := range results {
			// Consider both good and slow nodes, prioritize by speed
			if (result.Status == "good" || result.Status == "slow") && result.Speed > bestAvailableNode.speed {
				bestAvailableNode = struct {
					rpc   string
					speed float64
				}{rpc: result.RPC, speed: result.Speed}
			}
		}

		if bestAvailableNode.rpc != "" {
			bestRPC = bestAvailableNode.rpc
			log.Printf("Selected best available node: %s with speed %.2f MB/s", bestRPC, bestAvailableNode.speed)
		} else {
			log.Fatal("No suitable RPC found even with relaxed requirements after all attempts.")
		}
	}

	log.Printf("Selected RPC: %s", bestRPC)

	// Download snapshots with retry logic
	log.Println("Phase: download — starting snapshot downloads")
	maxDownloadRetries := cfg.MaxDownloadRetries
	cooldown := &rpc.HostCooldown{}
	incrementalOnly := needIncremental && !needFull
	for downloadAttempt := 1; downloadAttempt <= maxDownloadRetries; downloadAttempt++ {
		if downloadAttempt > 1 {
			waitForRetry(cooldown, time.Sleep)
		}
		log.Printf("Download attempt %d/%d", downloadAttempt, maxDownloadRetries)

		// Download genesis snapshot if not present
		if !snapshot.IsGenesisPresent(cfg.SnapshotPath) {
			log.Println("Genesis snapshot not found. Downloading from fastest node...")
			if err := snapshot.DownloadGenesis(bestRPC, cfg.SnapshotPath); err != nil {
				log.Printf("Failed to download genesis snapshot on attempt %d: %v", downloadAttempt, err)
				recordDownloadFailure(cooldown, bestRPC, err)
				if downloadAttempt < maxDownloadRetries {
					if next := rpc.SelectNextRPC(results, cooldown); next != "" {
						log.Printf("Switching from %s to %s", bestRPC, next)
						bestRPC = next
					}
					log.Println("Cleaning up failed download and retrying...")
					cleanupFailedDownloads(cfg.SnapshotPath)
					continue
				} else {
					log.Fatalf("Failed to download genesis snapshot after %d attempts: %v", maxDownloadRetries, err)
				}
			}
			log.Println("Genesis snapshot downloaded successfully")

			// Untar the genesis file
			if err := snapshot.UntarGenesis(cfg.SnapshotPath); err != nil {
				log.Printf("Failed to untar genesis snapshot on attempt %d: %v", downloadAttempt, err)
				if downloadAttempt < maxDownloadRetries {
					log.Println("Cleaning up failed download and retrying...")
					cleanupFailedDownloads(cfg.SnapshotPath)
					continue
				} else {
					log.Fatalf("Failed to untar genesis snapshot after %d attempts: %v", maxDownloadRetries, err)
				}
			}
			log.Println("Genesis snapshot untarred successfully")
		}

		var safetyIncrementalRPC string
		var matchedIncrementalRPC string

		// Incremental-only run: the node chosen for its speed usually has an incremental
		// built on a different full snapshot than ours, which agave would ignore. Find a
		// node whose incremental base equals our local full, or fall back to a new full.
		if incrementalOnly && !needFull {
			localFullSlot, err := snapshot.LocalFullSlot(cfg.SnapshotPath)
			if err == nil {
				matchedIncrementalRPC = chooseIncrementalSource(localFullSlot, referenceSlot, cfg.IncrementalThreshold,
					func(fullSlot, minEndSlot int) (*rpc.IncrementalInfo, error) {
						return rpc.FindMatchingIncrementalParallel(results, fullSlot, minEndSlot,
							incrementalProbeWorkers, incrementalProbeTimeout, cooldown.IsExcluded)
					})
			} else {
				log.Printf("Could not determine local full snapshot slot: %v", err)
			}
			if matchedIncrementalRPC == "" {
				log.Println("Downloading a new full snapshot with a matching incremental instead")
				needFull = true
			}
		}

		// Download full snapshot if needed
		if needFull {
			remoteFullSlot := fullSlotForRPC(results, bestRPC)

			// Safety mode: grab a matching incremental before the long full download
			// so a usable incremental exists if the full download outlives the expiry window.
			if cfg.DownloadIncrementalFirst && remoteFullSlot > 0 && cfg.MaxSlot <= 0 {
				log.Println("Safety mode: downloading incremental before full snapshot...")
				log.Println("This ensures a valid incremental exists if full download exceeds expiry window")
				matchInfo, err := rpc.FindMatchingIncremental(results, remoteFullSlot)
				if err != nil {
					log.Printf("Warning: No matching safety incremental found: %v", err)
					log.Println("Continuing with full snapshot download...")
				} else {
					log.Printf("Found safety incremental at %s (base=%d, end=%d)",
						matchInfo.NodeRPC, matchInfo.BaseSlot, matchInfo.EndSlot)
					if err := snapshot.DownloadIncrementalSnapshot(matchInfo.NodeRPC, cfg, referenceSlot, remoteFullSlot); err != nil {
						log.Printf("Warning: Failed to download safety incremental: %v", err)
						bestRPC = handleSafetyDownloadFailure(
							results,
							cooldown,
							bestRPC,
							matchInfo.NodeRPC,
							err,
							time.Sleep,
						)
					} else {
						safetyIncrementalRPC = matchInfo.NodeRPC
						log.Println("Safety incremental downloaded successfully")
					}
				}
			}

			log.Println("Downloading full snapshot...")
			if err := snapshot.DownloadSnapshot(bestRPC, cfg, "snapshot-", referenceSlot); err != nil {
				log.Printf("Failed to download full snapshot on attempt %d: %v", downloadAttempt, err)
				recordDownloadFailure(cooldown, bestRPC, err)
				if downloadAttempt < maxDownloadRetries {
					if next := rpc.SelectNextRPC(results, cooldown); next != "" {
						log.Printf("Switching from %s to %s", bestRPC, next)
						bestRPC = next
					}
					log.Println("Cleaning up failed download and retrying...")
					cleanupFailedDownloads(cfg.SnapshotPath)
					continue
				} else {
					log.Fatalf("Failed to download full snapshot after %d attempts: %v", maxDownloadRetries, err)
				}
			}
			log.Println("Full snapshot downloaded successfully")
		}

		// Download incremental snapshot if needed (skip if safety incremental already covered it
		// from the same node and we don't otherwise need a fresher one — still refresh when needIncremental).
		if needIncremental {
			log.Println("Downloading incremental snapshot...")
			incSource := bestRPC
			if safetyIncrementalRPC != "" && safetyIncrementalRPC != bestRPC {
				// Prefer a node we already know has a matching incremental
				incSource = safetyIncrementalRPC
			}
			if matchedIncrementalRPC != "" {
				incSource = matchedIncrementalRPC
			}
			if err := snapshot.DownloadSnapshot(incSource, cfg, "incremental-", referenceSlot); err != nil {
				log.Printf("Failed to download incremental snapshot on attempt %d: %v", downloadAttempt, err)
				recordDownloadFailure(cooldown, incSource, err)
				if downloadAttempt < maxDownloadRetries {
					if next := rpc.SelectNextRPC(results, cooldown); next != "" {
						log.Printf("Switching from %s to %s", bestRPC, next)
						bestRPC = next
					}
					log.Println("Cleaning up failed download and retrying...")
					cleanupFailedDownloads(cfg.SnapshotPath)
					continue
				} else {
					log.Fatalf("Failed to download incremental snapshot after %d attempts: %v", maxDownloadRetries, err)
				}
			}
			log.Println("Incremental snapshot downloaded successfully")
		}

		// If we get here, all downloads succeeded
		log.Printf("All downloads completed successfully on attempt %d", downloadAttempt)
		break
	}

	// Clean up old snapshots (skip in historical mode so we don't delete the pinned snapshot)
	if cfg.MaxSlot <= 0 {
		if err := snapshot.CleanupOldSnapshots(cfg.SnapshotPath, referenceSlot, cfg.FullThreshold, cfg.IncrementalThreshold); err != nil {
			log.Printf("Failed to clean up old snapshots: %v", err)
		}
		snapshot.EnforceRetentionLimit(cfg.SnapshotPath, cfg.MaxFullSnapshots)
	}

	snapshot.LogDiskSpace(cfg.SnapshotPath)
	log.Println("All snapshots are up to date. Exiting...")
}
