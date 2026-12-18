package rpc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maestroi/solana-snapshot-finder-go/pkg/config"
)

var (
	fullSnapshotFilenameRe = regexp.MustCompile(`^snapshot-(\d+)-[a-zA-Z0-9]+\.tar\.(zst|bz2)$`)
	incrementalFilenameRe  = regexp.MustCompile(`incremental-snapshot-(\d+)-(\d+)-[a-zA-Z0-9]+\.tar\.(zst|bz2)`)
)

func parseFullSnapshotSlotFromName(name string) (int, bool) {
	match := fullSnapshotFilenameRe.FindStringSubmatch(name)
	if match == nil {
		return 0, false
	}
	slot, err := strconv.Atoi(match[1])
	return slot, err == nil && slot > 0
}

// IncrementalInfo describes a probed incremental snapshot on a node.
type IncrementalInfo struct {
	NodeRPC  string
	BaseSlot int
	EndSlot  int
	Filename string
}

// ProbeIncrementalInfo follows redirects on a node's incremental snapshot endpoint
// to learn the base/end slots from the filename. Used for matching before downloads.
func ProbeIncrementalInfo(rpcAddress string) (*IncrementalInfo, error) {
	return probeIncrementalInfo(rpcAddress, 8*time.Second)
}

func probeIncrementalInfo(rpcAddress string, timeout time.Duration) (*IncrementalInfo, error) {
	base := normalizeRPCBase(rpcAddress)
	client := &http.Client{Timeout: timeout}
	extensions := []string{".tar.zst", ".tar.bz2"}

	var lastErr error
	for _, ext := range extensions {
		snapshotURL := base + "/incremental-snapshot" + ext
		resp, err := client.Head(snapshotURL)
		if err != nil {
			lastErr = err
			continue
		}

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("HTTP %d for %s", resp.StatusCode, snapshotURL)
			resp.Body.Close()
			continue
		}

		fileName := filepath.Base(resp.Request.URL.String())
		if cd := resp.Header.Get("Content-Disposition"); strings.Contains(cd, "filename=") {
			fileName = strings.Trim(strings.Split(cd, "filename=")[1], `"' `)
		}
		resp.Body.Close()

		match := incrementalFilenameRe.FindStringSubmatch(fileName)
		if match == nil {
			lastErr = fmt.Errorf("invalid incremental filename: %s", fileName)
			continue
		}
		baseSlot, err1 := strconv.Atoi(match[1])
		endSlot, err2 := strconv.Atoi(match[2])
		if err1 != nil || err2 != nil {
			lastErr = fmt.Errorf("failed to parse slots from %s", fileName)
			continue
		}
		return &IncrementalInfo{
			NodeRPC:  base,
			BaseSlot: baseSlot,
			EndSlot:  endSlot,
			Filename: fileName,
		}, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("no incremental snapshot at %s", rpcAddress)
}

// FindMatchingIncremental searches evaluated nodes (fastest first) for an incremental
// whose base slot matches fullSnapshotSlot.
func FindMatchingIncremental(results []NodeEvaluationResult, fullSnapshotSlot int) (*IncrementalInfo, error) {
	if fullSnapshotSlot <= 0 {
		return nil, fmt.Errorf("invalid full snapshot slot: %d", fullSnapshotSlot)
	}

	// Prefer good, then slow, already roughly sorted by speed from evaluation.
	var candidates []NodeEvaluationResult
	for _, r := range results {
		if r.Status == "good" || r.Status == "slow" {
			candidates = append(candidates, r)
		}
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].Speed > candidates[j].Speed })

	log.Printf("Searching for incremental with base slot %d across %d nodes...", fullSnapshotSlot, len(candidates))
	for i, node := range candidates {
		info, err := ProbeIncrementalInfo(node.RPC)
		if err != nil {
			continue
		}
		if info.BaseSlot == fullSnapshotSlot {
			log.Printf("  Node %d/%d (%s): match found (base=%d, end=%d)",
				i+1, len(candidates), node.RPC, info.BaseSlot, info.EndSlot)
			return info, nil
		}
	}
	return nil, fmt.Errorf("no incremental with base slot %d found", fullSnapshotSlot)
}

// FindMatchingIncrementalParallel probes good/slow nodes concurrently and returns the
// first incremental whose base slot equals fullSnapshotSlot and whose end slot is at
// least minEndSlot (minEndSlot <= 0 disables the freshness check). Nodes for which
// exclude returns true are skipped; exclude may be nil.
func FindMatchingIncrementalParallel(
	results []NodeEvaluationResult,
	fullSnapshotSlot, minEndSlot, workers int,
	probeTimeout time.Duration,
	exclude func(rpc string) bool,
) (*IncrementalInfo, error) {
	return findMatchingIncrementalParallel(results, fullSnapshotSlot, minEndSlot, workers, exclude,
		func(rpcAddress string) (*IncrementalInfo, error) {
			return probeIncrementalInfo(rpcAddress, probeTimeout)
		})
}

func findMatchingIncrementalParallel(
	results []NodeEvaluationResult,
	fullSnapshotSlot, minEndSlot, workers int,
	exclude func(rpc string) bool,
	probe func(rpcAddress string) (*IncrementalInfo, error),
) (*IncrementalInfo, error) {
	if fullSnapshotSlot <= 0 {
		return nil, fmt.Errorf("invalid full snapshot slot: %d", fullSnapshotSlot)
	}
	if workers < 1 {
		workers = 1
	}

	var candidates []NodeEvaluationResult
	for _, r := range results {
		if (r.Status == "good" || r.Status == "slow") && (exclude == nil || !exclude(r.RPC)) {
			candidates = append(candidates, r)
		}
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].Speed > candidates[j].Speed })

	log.Printf("Searching for incremental with base slot %d (end slot >= %d) across %d nodes with %d workers...",
		fullSnapshotSlot, minEndSlot, len(candidates), workers)

	var (
		wg    sync.WaitGroup
		once  sync.Once
		best  *IncrementalInfo
		stale atomic.Int64
	)
	done := make(chan struct{})
	jobs := make(chan string)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for addr := range jobs {
				info, err := probe(addr)
				if err != nil || info.BaseSlot != fullSnapshotSlot {
					continue
				}
				if info.EndSlot < minEndSlot {
					stale.Add(1)
					continue
				}
				once.Do(func() {
					best = info
					close(done)
				})
			}
		}()
	}

feed:
	for _, c := range candidates {
		select {
		case jobs <- c.RPC:
		case <-done:
			break feed
		}
	}
	close(jobs)
	wg.Wait()

	if best != nil {
		log.Printf("Found matching incremental on %s (base=%d, end=%d)", best.NodeRPC, best.BaseSlot, best.EndSlot)
		return best, nil
	}
	if n := stale.Load(); n > 0 {
		return nil, fmt.Errorf("found %d incrementals with base slot %d but none with end slot >= %d",
			n, fullSnapshotSlot, minEndSlot)
	}
	return nil, fmt.Errorf("no incremental with base slot %d found", fullSnapshotSlot)
}

// NodeEvaluationResult represents the result of evaluating an RPC node
type NodeEvaluationResult struct {
	RPC             string  `json:"rpc"`
	Speed           float64 `json:"speed"`
	Latency         float64 `json:"latency"`
	Slot            int     `json:"slot"`
	FullSlot        int     `json:"full_slot"`
	IncrementalSlot int     `json:"incremental_slot"`
	Diff            int     `json:"diff"`
	Version         string  `json:"version"`
	Status          string  `json:"status"`
}

func MeasureSpeed(url string, measureTime int, maxBytes int64) (speedMBs float64, latencyMs float64, err error) {
	measureDuration := time.Duration(measureTime) * time.Second
	timeout := 10 * time.Second
	if measureTime > 0 {
		timeout += measureDuration
	}
	client := &http.Client{Timeout: timeout}

	doRequest := func(useRange bool) (*http.Response, context.Context, context.CancelFunc, time.Time, error) {
		ctx, cancel := context.WithCancel(context.Background())

		requestStart := time.Now()
		req, requestErr := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if requestErr != nil {
			cancel()
			return nil, nil, nil, requestStart, requestErr
		}
		if useRange {
			req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", maxBytes-1))
		}

		resp, requestErr := client.Do(req)
		if requestErr != nil {
			cancel()
			return nil, nil, nil, requestStart, requestErr
		}
		return resp, ctx, cancel, requestStart, nil
	}

	resp, ctx, cancel, requestStart, err := doRequest(maxBytes > 0)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to fetch URL: %v", err)
	}

	// Only fall back to a plain GET when the Range request was ignored/rejected
	// in a way a second request can fix (server doesn't support Range and sent
	// the full body anyway, or claims the range itself is invalid). For real
	// errors (429/403/404/5xx) a second request just doubles load on a host
	// that's already struggling or rate-limiting us - let the status check
	// below report the failure instead.
	if maxBytes > 0 && resp.StatusCode != http.StatusPartialContent &&
		(resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusRequestedRangeNotSatisfiable) {
		log.Printf("Speed test %s: Range request returned %s, falling back to plain GET", url, resp.Status)
		resp.Body.Close()
		cancel()
		resp, ctx, cancel, requestStart, err = doRequest(false)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to fetch URL without Range: %v", err)
		}
	}
	defer cancel()
	defer resp.Body.Close()

	latencyMs = float64(time.Since(requestStart).Milliseconds())
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return 0, latencyMs, fmt.Errorf("unexpected HTTP status: %s", resp.Status)
	}

	measureStart := time.Now()
	if measureDuration > 0 {
		timer := time.AfterFunc(measureDuration, cancel)
		defer timer.Stop()
	}

	buffer := make([]byte, 81920)
	var totalLoaded int64

	for time.Since(measureStart) < measureDuration && (maxBytes <= 0 || totalLoaded < maxBytes) {
		readBuffer := buffer
		if maxBytes > 0 && int64(len(readBuffer)) > maxBytes-totalLoaded {
			readBuffer = readBuffer[:maxBytes-totalLoaded]
		}

		n, readErr := resp.Body.Read(readBuffer)
		totalLoaded += int64(n)
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			if ctx.Err() == context.Canceled && time.Since(measureStart) >= measureDuration {
				break
			}
			return 0, latencyMs, fmt.Errorf("error reading response body: %v", readErr)
		}
	}

	elapsed := time.Since(measureStart).Seconds()
	if totalLoaded == 0 || elapsed == 0 {
		return 0, latencyMs, fmt.Errorf("no data collected during the measurement period")
	}

	speedMBs = float64(totalLoaded) / elapsed / (1024 * 1024)
	return speedMBs, latencyMs, nil
}

func normalizeRPCBase(rpc string) string {
	if !strings.HasPrefix(rpc, "http://") && !strings.HasPrefix(rpc, "https://") {
		rpc = "http://" + rpc
	}
	return strings.TrimRight(rpc, "/")
}

func checkHealth(rpc string) bool {
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(normalizeRPCBase(rpc) + "/health")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// checkSnapshotAvailability returns the extension that responded so the speed
// test hits the same URL that was just confirmed available, plus the full slot
// when the response filename exposes it.
func checkSnapshotAvailability(rpc string) (bool, string, int) {
	client := &http.Client{Timeout: 3 * time.Second}
	base := normalizeRPCBase(rpc)
	extensions := []string{".tar.bz2", ".tar.zst"}
	for _, ext := range extensions {
		snapshotURL := base + "/snapshot" + ext
		resp, err := client.Head(snapshotURL)
		if err == nil && resp.StatusCode == http.StatusOK {
			fullSlot, _ := parseFullSnapshotSlotFromName(filepath.Base(resp.Request.URL.Path))
			if _, params, parseErr := mime.ParseMediaType(resp.Header.Get("Content-Disposition")); parseErr == nil && params["filename"] != "" {
				if dispositionSlot, ok := parseFullSnapshotSlotFromName(filepath.Base(params["filename"])); ok {
					fullSlot = dispositionSlot
				}
			}
			resp.Body.Close()
			return true, ext, fullSlot
		}
		if resp != nil {
			resp.Body.Close()
		}
	}
	return false, "", 0
}

// probeCandidate is a node that passed the cheap health+availability check.
type probeCandidate struct {
	node     RPCNode
	rpc      string
	ext      string
	fullSlot int
	latency  float64
}

func speedTestWorkerCount(cfg config.Config) int {
	if cfg.SpeedTestWorkers <= 0 {
		return 5
	}
	return cfg.SpeedTestWorkers
}

// EvaluateNodesWithVersions evaluates cluster nodes in two phases: a cheap
// health+availability+latency probe against every node, then a real
// bandwidth speed test against only the closest cfg.SpeedTestCandidates of
// those - instead of pulling real snapshot bytes from every node in the
// cluster (which can be thousands), keeping load on the network low.
func EvaluateNodesWithVersions(nodes []RPCNode, cfg config.Config, defaultSlot int) []NodeEvaluationResult {
	sem := make(chan struct{}, cfg.WorkerCount)

	var healthFailedNodes, snapshotUnavailableNodes int32
	var badResults []NodeEvaluationResult
	var badMu sync.Mutex
	addBad := func(node RPCNode, rpc string) {
		badMu.Lock()
		badResults = append(badResults, NodeEvaluationResult{RPC: rpc, Version: node.Version, Status: "bad"})
		badMu.Unlock()
	}

	// Phase A: cheap probe (health + snapshot availability + latency) on every node.
	log.Printf("Phase A: probing %d nodes with %d workers", len(nodes), cfg.WorkerCount)
	var candMu sync.Mutex
	var candidates []probeCandidate
	var wg sync.WaitGroup
	for _, node := range nodes {
		wg.Add(1)
		go func(node RPCNode) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			rpc := normalizeRPCBase(node.Address)

			start := time.Now()
			// Static whitelist URLs are HTTP snapshot hosts, not Solana RPCs — skip /health.
			if !node.IsStatic {
				if !checkHealth(rpc) {
					atomic.AddInt32(&healthFailedNodes, 1)
					addBad(node, rpc)
					return
				}
			}
			latency := float64(time.Since(start).Milliseconds())

			available, ext, fullSlot := checkSnapshotAvailability(rpc)
			if !available {
				atomic.AddInt32(&snapshotUnavailableNodes, 1)
				addBad(node, rpc)
				return
			}

			candMu.Lock()
			candidates = append(candidates, probeCandidate{node: node, rpc: rpc, ext: ext, fullSlot: fullSlot, latency: latency})
			candMu.Unlock()
		}(node)
	}
	wg.Wait()

	log.Printf("Probe complete: %d/%d nodes healthy with a snapshot available (Health failed: %d, No snapshot: %d)",
		len(candidates), len(nodes), healthFailedNodes, snapshotUnavailableNodes)

	sort.Slice(candidates, func(i, j int) bool { return candidates[i].latency < candidates[j].latency })

	speedTestLimit := cfg.SpeedTestCandidates
	if speedTestLimit <= 0 {
		speedTestLimit = 30
	}
	totalCandidates := len(candidates)
	if totalCandidates > speedTestLimit {
		log.Printf("Phase: shortlist — keeping %d/%d closest candidates by latency", speedTestLimit, totalCandidates)
		candidates = candidates[:speedTestLimit]
	} else if totalCandidates > 0 {
		log.Printf("Phase: shortlist — all %d candidates proceed to speed test", totalCandidates)
	}

	// Phase B: real bandwidth speed test, only against the shortlisted candidates.
	log.Printf("Phase B: speed-testing %d candidates with %d workers", len(candidates), speedTestWorkerCount(cfg))
	speedSem := make(chan struct{}, speedTestWorkerCount(cfg))
	results := make(chan NodeEvaluationResult, len(candidates))
	var goodNodes, slowNodes, badNodes int32

	slotThreshold := cfg.FullThreshold
	if slotThreshold == 0 {
		slotThreshold = 100000 // Default fallback if not configured (Agave 3.x)
	}

	for _, c := range candidates {
		wg.Add(1)
		go func(c probeCandidate) {
			defer wg.Done()
			speedSem <- struct{}{}
			defer func() { <-speedSem }()

			snapshotURL := normalizeRPCBase(c.rpc) + "/snapshot" + c.ext
			if _, err := url.Parse(snapshotURL); err != nil {
				results <- NodeEvaluationResult{RPC: c.rpc, Version: c.node.Version, Status: "bad"}
				atomic.AddInt32(&badNodes, 1)
				return
			}

			speed, latency, err := MeasureSpeed(snapshotURL, cfg.SpeedTestSeconds, cfg.SpeedTestMaxBytes)
			if err != nil {
				results <- NodeEvaluationResult{RPC: c.rpc, Version: c.node.Version, Status: "slow"}
				atomic.AddInt32(&slowNodes, 1)
				return
			}

			// Try to get highest snapshot slots first, fallback to regular slot.
			// Static whitelist hosts are not Solana RPCs — treat them as trusted (diff=0).
			var slot, fullSlot, incrementalSlot int
			if c.node.IsStatic {
				slot = defaultSlot
				fullSlot = defaultSlot
				incrementalSlot = defaultSlot
			} else if c.fullSlot > 0 {
				fullSlot = c.fullSlot
				slot = fullSlot
				log.Printf("Node %s: full slot %d from HEAD filename (selection-time; no RPC reconcile)", c.rpc, fullSlot)
				if slots, err := GetHighestSnapshotSlots(c.rpc); err == nil {
					incrementalSlot = slots.Incremental
				}
			} else if slots, err := GetHighestSnapshotSlots(c.rpc); err == nil {
				fullSlot = slots.Full
				incrementalSlot = slots.Incremental
				slot = fullSlot // Use full slot as the reference
				log.Printf("Node %s: full slot %d from RPC getHighestSnapshotSlots", c.rpc, fullSlot)
			} else {
				log.Printf("Node %s: getHighestSnapshotSlots failed, trying getSlot: %v", c.rpc, err)
				slot, err = GetReferenceSlot(c.rpc)
				if err != nil {
					results <- NodeEvaluationResult{RPC: c.rpc, Speed: speed, Latency: latency, Version: c.node.Version, Status: "slow"}
					atomic.AddInt32(&slowNodes, 1)
					return
				}
				fullSlot = slot
				incrementalSlot = slot
			}

			diff := defaultSlot - slot
			status := "slow" // Default to slow for partially functional nodes

			// For node evaluation, we always prioritize finding nodes that can provide
			// full snapshots within the full_threshold. The incremental threshold is only
			// used later when we check local files and determine what's actually needed.

			if cfg.MaxSlot > 0 && !c.node.IsStatic {
				// Historical mode: accept snapshots at or before max_slot; reject newer ones.
				if fullSlot <= 0 || int64(fullSlot) > cfg.MaxSlot {
					log.Printf("Node %s rejected: full slot %d is missing or above max_slot %d", c.rpc, fullSlot, cfg.MaxSlot)
					results <- NodeEvaluationResult{RPC: c.rpc, Speed: speed, Latency: latency, Slot: slot, FullSlot: fullSlot, IncrementalSlot: incrementalSlot, Diff: diff, Version: c.node.Version, Status: "bad"}
					atomic.AddInt32(&badNodes, 1)
					return
				}
			} else if !c.node.IsStatic && diff > slotThreshold {
				// Strict slot validation: reject nodes outside the full threshold.
				// We want full snapshots as close as possible to current slot height.
				log.Printf("Node %s rejected: slot too old (diff: %d, max allowed: %d)", c.rpc, diff, slotThreshold)
				results <- NodeEvaluationResult{RPC: c.rpc, Speed: speed, Latency: latency, Slot: slot, FullSlot: fullSlot, IncrementalSlot: incrementalSlot, Diff: diff, Version: c.node.Version, Status: "bad"}
				atomic.AddInt32(&badNodes, 1)
				return
			}

			slotOK := c.node.IsStatic || cfg.MaxSlot > 0 || diff <= slotThreshold
			if speed >= float64(cfg.MinDownloadSpeed) && latency <= float64(cfg.MaxLatency) && slotOK {
				status = "good"
				atomic.AddInt32(&goodNodes, 1)
			} else if speed == 0 || latency == 0 {
				// Only mark as "bad" if completely failed (no speed or no latency response)
				status = "bad"
				atomic.AddInt32(&badNodes, 1)
			} else {
				atomic.AddInt32(&slowNodes, 1)
			}

			results <- NodeEvaluationResult{RPC: c.rpc, Speed: speed, Latency: latency, Slot: slot, FullSlot: fullSlot, IncrementalSlot: incrementalSlot, Diff: diff, Version: c.node.Version, Status: status}
		}(c)
	}

	wg.Wait()
	close(results)

	evaluatedResults := append([]NodeEvaluationResult{}, badResults...)
	for result := range results {
		evaluatedResults = append(evaluatedResults, result)
	}

	sort.Slice(evaluatedResults, func(i, j int) bool {
		// Primary sort: by speed (fastest first)
		if evaluatedResults[i].Speed != evaluatedResults[j].Speed {
			return evaluatedResults[i].Speed > evaluatedResults[j].Speed
		}
		// Secondary sort: by slot difference (closest to reference slot first)
		return evaluatedResults[i].Diff < evaluatedResults[j].Diff
	})

	log.Printf("Node evaluation complete: %d/%d nodes processed | Good: %d, Slow: %d, Bad: %d",
		len(evaluatedResults), len(nodes), goodNodes, slowNodes, int32(len(badResults))+badNodes)
	log.Printf("Filtering breakdown: Health failed: %d, No snapshot endpoint: %d",
		healthFailedNodes, snapshotUnavailableNodes)

	// Log slot threshold information
	log.Printf("Node evaluation: using full threshold %d slots for full snapshots (reference slot: %d)",
		cfg.FullThreshold, defaultSlot)
	log.Printf("Note: Incremental threshold %d slots is used later when checking local files", cfg.IncrementalThreshold)

	return evaluatedResults
}

// RelaxedConfigForAttempt returns cfg with speed and latency requirements
// relaxed cumulatively for the requested attempt. Slot requirements stay strict.
func RelaxedConfigForAttempt(cfg config.Config, attempt int) config.Config {
	relaxedSpeed := float64(cfg.MinDownloadSpeed)
	relaxedLatency := float64(cfg.MaxLatency)

	for i := 1; i < attempt; i++ {
		relaxedSpeed *= cfg.SpeedRelaxationFactor
		relaxedLatency /= cfg.LatencyRelaxationFactor
	}

	relaxedConfig := cfg
	relaxedConfig.MinDownloadSpeed = int(relaxedSpeed)
	relaxedConfig.MaxLatency = int(relaxedLatency)
	if attempt > 1 {
		log.Printf("Attempt %d: Relaxed requirements - Speed: %.2f MB/s (from %d), Latency: %.2f ms (from %d), Slot threshold: %d (strict, no relaxation)",
			attempt, relaxedSpeed, cfg.MinDownloadSpeed, relaxedLatency, cfg.MaxLatency, cfg.FullThreshold)
	}
	return relaxedConfig
}

// ReclassifyResults applies speed and latency requirements to measurements
// already collected by EvaluateNodesWithVersions. It performs no network I/O.
func ReclassifyResults(results []NodeEvaluationResult, cfg config.Config, _ int) []NodeEvaluationResult {
	reclassified := make([]NodeEvaluationResult, len(results))
	copy(reclassified, results)

	slotThreshold := cfg.FullThreshold
	if slotThreshold == 0 {
		slotThreshold = 100000
	}

	for i := range reclassified {
		result := &reclassified[i]
		if result.Status == "bad" {
			continue
		}

		// Historical slot validation already happened during the initial
		// evaluation; non-bad results (including static nodes) passed it.
		slotOK := cfg.MaxSlot > 0 || result.Diff <= slotThreshold

		switch {
		case result.Speed >= float64(cfg.MinDownloadSpeed) &&
			result.Latency <= float64(cfg.MaxLatency) &&
			slotOK:
			result.Status = "good"
		case result.Speed == 0 || result.Latency == 0:
			result.Status = "bad"
		default:
			result.Status = "slow"
		}
	}

	return reclassified
}

func SummarizeResultsWithVersions(results []NodeEvaluationResult) {
	totalNodes := len(results)
	goodNodes := 0
	slowNodes := 0
	badNodes := 0

	for _, result := range results {
		switch result.Status {
		case "good":
			goodNodes++
		case "slow":
			slowNodes++
		case "bad":
			badNodes++
		}
	}

	log.Printf("Node evaluation complete. Total nodes: %d | Good: %d | Slow: %d | Bad: %d",
		totalNodes, goodNodes, slowNodes, badNodes)

	log.Println("List of good nodes:")
	for _, result := range results {
		if result.Status == "good" {
			log.Printf("Node: %s | Speed: %.2f MB/s | Latency: %.2f ms | Slot: %d | Full: %d | Incremental: %d | Diff: %d | Version: %s",
				result.RPC, result.Speed, result.Latency, result.Slot, result.FullSlot, result.IncrementalSlot, result.Diff, result.Version)
		}
	}
}

func DumpGoodAndSlowNodesToFile(results []NodeEvaluationResult, outputFile string) {
	var filteredNodes []struct {
		RPC             string  `json:"rpc"`
		Speed           float64 `json:"speed"`
		Latency         float64 `json:"latency"`
		Slot            int     `json:"slot"`
		FullSlot        int     `json:"full_slot"`
		IncrementalSlot int     `json:"incremental_slot"`
		Diff            int     `json:"diff"`
		Version         string  `json:"version"`
		Status          string  `json:"status"`
	}

	// Save all nodes regardless of status to help with debugging
	for _, result := range results {
		filteredNodes = append(filteredNodes, struct {
			RPC             string  `json:"rpc"`
			Speed           float64 `json:"speed"`
			Latency         float64 `json:"latency"`
			Slot            int     `json:"slot"`
			FullSlot        int     `json:"full_slot"`
			IncrementalSlot int     `json:"incremental_slot"`
			Diff            int     `json:"diff"`
			Version         string  `json:"version"`
			Status          string  `json:"status"`
		}{
			RPC:             result.RPC,
			Speed:           result.Speed,
			Latency:         result.Latency,
			Slot:            result.Slot,
			FullSlot:        result.FullSlot,
			IncrementalSlot: result.IncrementalSlot,
			Diff:            result.Diff,
			Version:         result.Version,
			Status:          result.Status,
		})
	}

	file, err := os.Create(outputFile)
	if err != nil {
		log.Printf("Error creating output file: %v", err)
		return
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(filteredNodes); err != nil {
		log.Printf("Error writing to JSON file: %v", err)
		return
	}

	log.Printf("All nodes saved to %s (Total: %d)", outputFile, len(filteredNodes))
}

func SelectBestRPC(results []NodeEvaluationResult) string {
	var bestGoodNode struct {
		rpc   string
		speed float64
	}

	// Only consider good nodes - let the retry loop continue with relaxed requirements
	for _, result := range results {
		if result.Status == "good" && result.Speed > bestGoodNode.speed {
			bestGoodNode = struct {
				rpc   string
				speed float64
			}{rpc: result.RPC, speed: result.Speed}
		}
	}

	// Only return good nodes - no fallback to slow nodes
	if bestGoodNode.rpc != "" {
		return bestGoodNode.rpc
	}

	// Return empty string to continue retry loop with relaxed requirements
	return ""
}

// FilterResultsByMaxSlot keeps nodes with FullSlot <= maxSlot, retaining only those
// that share the newest such FullSlot. Useful for historical snapshot selection.
// If maxSlot <= 0, results are returned unchanged.
func FilterResultsByMaxSlot(results []NodeEvaluationResult, maxSlot int64) []NodeEvaluationResult {
	if maxSlot <= 0 {
		return results
	}

	var filtered []NodeEvaluationResult
	matching := 0

	for _, candidate := range results {
		if candidate.FullSlot <= 0 || int64(candidate.FullSlot) > maxSlot {
			continue
		}

		matching++

		if len(filtered) == 0 {
			filtered = []NodeEvaluationResult{candidate}
			continue
		}

		currentSlot := filtered[0].FullSlot
		if candidate.FullSlot == currentSlot {
			filtered = append(filtered, candidate)
		} else if candidate.FullSlot > currentSlot {
			filtered = []NodeEvaluationResult{candidate}
		}
	}

	if len(filtered) == 0 {
		log.Printf("WARNING: No nodes found with snapshots at or before slot %d", maxSlot)
		return nil
	}

	log.Printf("Found %d nodes with snapshots at or before slot %d", matching, maxSlot)
	log.Printf("Selecting newest available slot: %d (%d nodes have this snapshot)", filtered[0].FullSlot, len(filtered))
	return filtered
}
