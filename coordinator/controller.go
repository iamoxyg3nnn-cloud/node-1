package coordinator

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/teacat/chaturbate-dvr/database"
	"github.com/teacat/chaturbate-dvr/internal"
	"github.com/teacat/chaturbate-dvr/server"
)

// ============================================================================
// CONTROLLER — leader-elected channel assignment balancer
// ============================================================================
//
// A single node (the leader, elected via a DB lease) is responsible for
// assigning live channels across the fleet. Its behaviour is deliberately NOT
// a continuous reshuffler:
//
//   - Every cycle it recomputes liveness for every pooled channel (Chaturbate
//     via the bulk affiliate API; Stripchat via per-model checks, throttled)
//     and writes is_live, so the whole fleet shares one authoritative,
//     continuously-updated view of live channels on BOTH cb.xxx and stripchat.
//
//   - Assignment (moving channels between nodes) happens ONLY:
//       1. ONCE at startup, after every node is live — an equal split of live
//          channels per site across all active nodes.
//       2. On a membership change — a node goes offline (its channels are
//          reclaimed and redistributed once to the remaining live nodes) or a
//          new node comes online (it receives an equal share).
//
//     A stable, healthy fleet is therefore never reshuffled; each node keeps
//     the channels it was given. This avoids the old "continuous shuffle"
//     problem where channels jumped between nodes every tick.
//
//   - When reassignment does occur, recording channels are NEVER moved
//     (balanceSite only relocates claimed/unassigned rows), so in-progress
//     recordings are never lost.
//
//   - Dead-node housekeeping (reclaim) runs every cycle. Offline channels on
//     a LIVE node are deliberately NOT released back to unassigned (operator
//     directive — no channel is ever left unassigned; balanceSite keeps the
//     whole pool assigned and an offline channel simply records when it goes
//     live). Liveness is recomputed every cycle with throttled probes (see
//     computeLiveness) so rebalanceLiveLoad can relieve live-load imbalance.
//
// Cold-start guard: the one-time assignment waits until ALL nodes are live
// (offlineCount==0). A broken node can never block the fleet forever — after
// cold_start_wait_sec the leader proceeds with whoever is up.
//
// The per-node assignment-sync loop (shuffle.go) still obeys these decisions:
// it starts channels assigned to its node and stops those no longer assigned.

const controllerUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"

type assignerConfig struct {
	CycleIntervalSec           int  `json:"cycle_interval_sec"`
	HeartbeatTimeoutSec        int  `json:"heartbeat_timeout_sec"`
	ColdStartOfflineThr        int  `json:"cold_start_offline_threshold"`
	ColdStartWaitSec           int  `json:"cold_start_wait_sec"`
	SCConcurrency              int  `json:"sc_concurrency"`
	SCCheckTimeoutSec          int  `json:"sc_check_timeout_sec"`
	SCStaleMin                 int  `json:"sc_stale_min"`
	CBEnabled                  bool `json:"cb_enabled"`
	LeaseTTLSec                int  `json:"lease_ttl_sec"`
	DeadlineMigrationWindowMin int  `json:"deadline_migration_window_min"`
}

func defaultAssignerConfig() assignerConfig {
	return assignerConfig{
		CycleIntervalSec:           60,
		HeartbeatTimeoutSec:        180,
		ColdStartOfflineThr:        5,
		ColdStartWaitSec:           300,
		SCConcurrency:              4,
		SCCheckTimeoutSec:          10,
		SCStaleMin:                 10,
		CBEnabled:                  true,
		LeaseTTLSec:                120,
		DeadlineMigrationWindowMin: 15,
	}
}

// StartControllerAssignmentLoop runs the leader-elected assignment balancer.
// Every node runs this loop, but only the lease holder actually mutates
// assignments; the others return early after the (cheap) lease check.
func (c *Coordinator) StartControllerAssignmentLoop(ctx context.Context) {
	if !c.IsPooled() || c.Client == nil {
		return
	}
	const name = "controller-assignment"
	interval := time.Duration(c.assignerConfig().CycleIntervalSec) * time.Second

	c.runLoopWithRestart(ctx, name, interval, func(stopCh <-chan struct{}, tickerC <-chan time.Time) {
		// Start promptly after a fleet restart.  The cold-start gate in the
		// controller still prevents a partial fleet from taking an early split.
		c.cycleGuardController.tryRun(name, c.runControllerCycle)
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			case <-tickerC:
				c.cycleGuardController.tryRun(name, c.runControllerCycle)
			}
		}
	})
}

// nodeReclaimGrace is how long a node must be unreachable before the controller
// frees all of its channels and redistributes them evenly across the remaining
// active nodes. A brief outage (restart, network blip) stays well under this, so
// a node's channels are HELD during the window — no mass reassignment and no
// recordings lost. Only a sustained outage (>= grace) triggers reclamation.
const nodeReclaimGrace = 20 * time.Minute

// nodePruneAge is how long a node must have had no heartbeat before its row is
// pruned from the nodes table once all of its assignments have been reclaimed,
// so retired/decommissioned nodes do not linger in the dashboard or cold-start checks.
const nodePruneAge = 24 * time.Hour

func (c *Coordinator) runControllerCycle() {
	if !c.isActive() {
		return
	}

	held, err := c.Client.TryAcquireControllerLease(c.NodeID, c.assignerConfig().LeaseTTLSec)
	if err != nil {
		log.Printf("[controller] lease acquire error: %v", err)
		return
	}
	if !held {
		return // not the leader; another node owns assignment
	}

	cfg := c.assignerConfig()

	nodes, err := c.Client.GetNodes()
	if err != nil {
		log.Printf("[controller] get nodes error: %v", err)
		return
	}

	now := time.Now()
	activeSet := map[string]bool{}
	protectedOwnerSet := map[string]bool{}
	reclaimSet := map[string]bool{}         // nodes whose channels are freed + redistributed
	heldSet := map[string]bool{}            // briefly-offline nodes: channels HELD during grace
	deadlineMigrateSet := map[string]bool{} // nodes whose session deadline is near/past
	var active, heldNodes, reclaim, deadlineMigrate []database.Node
	offlineCount := 0
	for _, n := range nodes {
		// A recording remains pinned while its owner is online or draining and
		// has checked in within the offline grace window. This is intentionally
		// broader than "active": a node being drained must finish its current
		// file before anything can take the channel away.
		if n.Status != "offline" {
			if hb, err := time.Parse(time.RFC3339Nano, n.LastHeartbeat); err == nil && now.Sub(hb) < nodeReclaimGrace {
				protectedOwnerSet[n.NodeID] = true
			}
		}
		switch n.Status {
		case "draining":
			// Intentionally removed: free its channels immediately (no grace) so
			// they're rebalanced onto the remaining active nodes.
			reclaim = append(reclaim, n)
			reclaimSet[n.NodeID] = true
			continue
		}
		// How long has this node been unreachable? Use its last heartbeat as the
		// proxy for when it went down (a node stops heartbeating when it leaves).
		// PostgREST returns timestamptz with fractional seconds
		// (e.g. "2026-08-28T05:28:53.484415+00:00"); time.RFC3339 rejects the
		// fractional part, which would make EVERY node look stale and disable
		// assignment entirely. RFC3339Nano parses both forms.
		hb, perr := time.Parse(time.RFC3339Nano, n.LastHeartbeat)
		off := nodeReclaimGrace + 1
		if perr == nil {
			off = now.Sub(hb)
		}
		// Fresh receiver only if explicitly online with a recent heartbeat.
		fresh := n.Status == "online" && perr == nil && off <= time.Duration(cfg.HeartbeatTimeoutSec)*time.Second

		// Deadline migration: a node whose session deadline is within the
		// migration window (or has already passed) but is STILL up and
		// heartbeating must not keep or receive channels that a healthier node
		// can record — the runner will be hard-killed (GitHub's ~6h cap) and
		// anything left on it is cut off abruptly. Excluding it from `active`
		// makes balanceSite redistribute its non-recording channels onto the
		// live fleet BEFORE the kill. In-progress recordings on a node that is
		// still online stay pinned (protectedOwnerSet) so the file isn't cut
		// mid-stream; once the node actually dies, the normal reaper reclaims
		// any remainder. A node that is already briefly unreachable is NOT
		// deadline-migrated — the reaper handles a genuinely-dead node.
		if fresh && n.SessionDeadline != nil && !now.Add(time.Duration(cfg.DeadlineMigrationWindowMin)*time.Minute).Before(*n.SessionDeadline) {
			deadlineMigrate = append(deadlineMigrate, n)
			deadlineMigrateSet[n.NodeID] = true
			continue
		}

		if fresh {
			active = append(active, n)
			activeSet[n.NodeID] = true
			continue
		}
		// Not fresh → offline/stale. Hold its channels during the grace window so
		// a brief blip doesn't cause a mass reassignment; only reclaim (free +
		// redistribute) once it has been down for >= nodeReclaimGrace.
		offlineCount++
		if off >= nodeReclaimGrace {
			reclaim = append(reclaim, n)
			reclaimSet[n.NodeID] = true
		} else {
			heldNodes = append(heldNodes, n)
			heldSet[n.NodeID] = true
		}
	}

	if len(deadlineMigrate) > 0 {
		var names, deadlines []string
		for _, n := range deadlineMigrate {
			names = append(names, n.NodeID)
			if n.SessionDeadline != nil {
				deadlines = append(deadlines, n.SessionDeadline.Format(time.RFC3339))
			}
		}
		log.Printf("[controller] deadline migration: %d node(s) entering migration (deadline within/min passed): %s (deadlines: %s)",
			len(deadlineMigrate), strings.Join(names, ","), strings.Join(deadlines, ","))

		// Failsafe: if ALL fresh nodes are in deadline migration (e.g. stale deadlines
		// after a transient boot outage, or entire fleet started simultaneously), there are
		// no healthier nodes to migrate to. Dropping active to 0 would unassign the entire
		// pool and paralyze recording across the fleet. Fall back to keeping all fresh nodes
		// active so recordings continue.
		if len(active) == 0 {
			log.Printf("[controller] WARNING: all %d fresh node(s) are in deadline migration with no alternative receivers — keeping them active to prevent fleet paralysis", len(deadlineMigrate))
			for _, n := range deadlineMigrate {
				active = append(active, n)
				activeSet[n.NodeID] = true
			}
			deadlineMigrate = nil
			deadlineMigrateSet = map[string]bool{}
		}
	}

	all, err := c.Client.GetAllAssignments()
	if err != nil {
		log.Printf("[controller] get assignments error: %v", err)
		return
	}

	// Housekeeping every cycle: free channels owned by DEAD nodes only. A dead
	// node can't record, so its channels must be reassigned (Step A below claims
	// them onto live nodes). We deliberately do NOT release offline channels on a
	// live node: the operator requires that NO channel is ever left unassigned,
	// so an offline channel keeps its node and is simply not recorded until it
	// goes live. balanceSite then redistributes the whole pool equally; it never
	// moves "recording" rows, so in-progress recordings are never lost.
	// Free channels only from nodes that have been down past the grace window.
	// Held nodes (briefly offline) keep their channels so reassignments — and the
	// recordings they carry — are not disturbed by a transient blip.
	for _, d := range reclaim {
		n, err := c.Client.ReclaimChannels(d.NodeID)
		if err != nil {
			log.Printf("[controller] reclaim %s error: %v", d.NodeID, err)
			continue
		}
		if n > 0 {
			log.Printf("[controller] reclaimed %d channels from node %s (down >= %s) and redistributing", n, d.NodeID, nodeReclaimGrace)
		}

		// Clean up the node row itself once its heartbeat is genuinely stale:
		// ReclaimChannels only clears channel_assignments, leaving crashed or
		// retired nodes stuck as status="online" with frozen current_load.
		hb, perr := time.Parse(time.RFC3339Nano, d.LastHeartbeat)
		if perr != nil {
			continue
		}
		off := now.Sub(hb)
		if off < nodeReclaimGrace {
			continue
		}
		if off >= nodePruneAge && n == 0 {
			if err := c.Client.DeleteNode(d.NodeID); err != nil {
				log.Printf("[controller] prune retired node %s error: %v", d.NodeID, err)
			} else {
				log.Printf("[controller] pruned retired node %s (no heartbeat for %s)", d.NodeID, off.Round(time.Minute))
			}
			continue
		}
		if d.Status != "offline" || d.CurrentLoad != 0 || d.WebURL != "" {
			if err := c.Client.MarkNodeOffline(d.NodeID); err != nil {
				log.Printf("[controller] mark node %s offline error: %v", d.NodeID, err)
			}
		}
	}

	// ── Automatic orphan prune: REMOVED ────────────────────────────────────
	// Operator directive: "do not delete any channels automatically — I will
	// delete the channels manually from the dashboards of any nodes."  The
	// leader used to call PruneOrphanedAssignments() here on every cycle to
	// drop assignments whose username was missing from the channels table.
	// That silently deleted freshly added channels: a brand-new pool entry has
	// no channels-catalogue row yet (the row only appears once a node starts
	// recording it), so the next cycle pruned it before any node could claim it
	// — the "we add channels but the pool never grows" bug.  Nothing deletes
	// pool rows on a schedule now; removals happen only through an explicit
	// operator action (the pool editor / a node dashboard).
	//
	// database.PruneOrphanedAssignments is deliberately kept (and still tested)
	// so an operator can run it as an explicit one-shot cleanup if the fleet
	// ever accumulates rows for channels that were deleted by hand.  It is no
	// longer wired into the controller loop.

	// ── Assignment gating ──────────────────────────────────────────────────
	// The fleet gets ONE equal assignment once every node is live (the "startup"
	// assignment). After that, channels are NOT continuously reshuffled: a
	// stable, healthy fleet keeps exactly the channels it was given. Reassignment
	// happens ONLY on a membership change —
	//   • a node goes offline for >= the grace window (20m) → ALL its channels are
	//     reclaimed and redistributed equally ONCE to the remaining live nodes;
	//   • a node comes back / a new node joins → it receives an equal share (moved
	//     from others).
	// A node that is merely briefly offline (< grace) is HELD: it keeps its
	// channels so a blip never triggers a mass reassignment or recording loss.
	// Only the ELECTED leader (this goroutine, guarded by the controller lease)
	// assigns or unassigns channels — no other node ever reassigns. Recording
	// channels are never moved by the controller, so in-progress recordings on a
	// live node are never lost; balanceSite only relocates non-recording rows.
	needAssignment := false
	// inFleet = nodes that still own their channels (live or briefly offline and
	// within the grace window). A node only leaves inFleet once it has been down
	// past the grace, so a transient blip does NOT change the signature and does
	// NOT trigger a rebalance. Crossing the grace (or a node joining/leaving)
	// changes the signature → one rebalance.
	inFleet := append(append([]database.Node{}, active...), heldNodes...)
	fleetSig := fleetSignature(inFleet, reclaim, deadlineMigrate)
	c.assignerAssignMu.Lock()
	if !c.assignerAssigned {
		// Cold-start: wait until ALL nodes are live before the one-time split,
		// so no node grabs every channel before the rest boot. A broken node can
		// never block the fleet forever — after ColdStartWaitSec we proceed with
		// whoever is up.
		if offlineCount == 0 {
			needAssignment = true
		} else {
			if c.assignerColdStart == nil {
				t := now
				c.assignerColdStart = &t
				log.Printf("[controller] cold-start: %d node(s) offline — holding one-time assignment until all nodes are live (max %ds)",
					offlineCount, cfg.ColdStartWaitSec)
			}
			if now.Sub(*c.assignerColdStart) >= time.Duration(cfg.ColdStartWaitSec)*time.Second {
				needAssignment = true
				log.Printf("[controller] cold-start window elapsed with %d offline — proceeding with one-time assignment", offlineCount)
			}
		}
	} else if fleetSig != c.assignerFleetSig {
		needAssignment = true
		log.Printf("[controller] fleet membership changed (was %q) — rebalancing once", c.assignerFleetSig)
	}
	c.assignerAssignMu.Unlock()

	// A cancelled runner leaves its final recording marker in the database. An
	// expired marker (channel heartbeat older than recordingLeaseTTL) is made
	// movable so a full restart can converge instead of preserving stale
	// imbalance forever — but only when its owner is NOT protected. The reset is
	// filtered server-side to exclude protectedOwnerSet (nodes alive within the
	// reclaim grace), so a live node's in-progress recording can never be
	// unpinned and handed to a second node just because its assignment-sync
	// refresh lagged.
	c.clearStaleRecordingLeases(all, now, protectedOwnerSet)

	// ── Liveness recomputation (leader only; probes internally throttled) ──
	// computeLiveness exists since the controller was written but was never
	// called, so is_live/live_checked_at stayed at insert-time defaults
	// (false/null) fleet-wide and rebalanceLiveLoad below could never move
	// anything. Run it every cycle: actual network probes are throttled by
	// the per-site caches inside computeLiveness (Chaturbate: one cached
	// affiliate bulk call plus a 2-minute per-channel cache; Stripchat:
	// SCStaleMin cache plus a per-cycle probe budget), definitive results
	// only are written (flip-only PATCHes; recording rows are excluded from
	// the dead set), and the fresh flags are merged into this cycle's
	// snapshot so the live-aware rebalance sees them. Offline channels on
	// live nodes are NOT released to unassigned — see the housekeeping note
	// above; balanceSite keeps the whole pool assigned.
	if len(all) > 0 {
		liveCtx, liveCancel := context.WithTimeout(context.Background(), 50*time.Second)
		liveNow := c.computeLiveness(liveCtx, cfg, all)
		liveCancel()
		for i := range all {
			if live, ok := liveNow[keyOf(all[i])]; ok {
				all[i].IsLive = live
			}
		}
	}

	// Do not let the repair check bypass the cold-start gate.  In particular, an
	// early worker must not claim the entire unassigned pool merely because it
	// arrived before the rest of the fleet.  Once an initial allocation has been
	// made, later unassigned rows and genuine imbalance can be repaired safely.
	c.assignerAssignMu.Lock()
	assignedBefore := c.assignerAssigned
	c.assignerAssignMu.Unlock()
	canAssign := needAssignment || assignedBefore

	// Assign the complete pool as one deterministic sequence.  Per-site splits
	// could give the same early-sorting nodes an extra channel for each site.
	// Whole-pool splitting guarantees a max difference of one with no unassigned
	// rows, and only moves existing assignments while repairing an imbalance.
	if canAssign && len(active) > 0 {
		// After the cold-start assignment, ALWAYS attempt rebalance (doRebalance=true).
		// The previous logic gated rebalance on hasMovableImbalance, which returns
		// false when all over-target channels are recordings (nothing movable). This
		// caused the controller to never retry: recordings finish, channels become
		// movable, but the controller only rebalances on fleet-signature changes.
		// balanceSite is cheap when balanced (iterates pool, finds nothing to move).
		doRebalance := assignedBefore || needAssignment
		renewLease := func() bool {
			held, err := c.Client.TryAcquireControllerLease(c.NodeID, cfg.LeaseTTLSec)
			if err != nil {
				log.Printf("[controller] lease renewal error: %v", err)
				return false
			}
			return held
		}
		c.balanceSite("", all, active, activeSet, reclaimSet, heldSet, protectedOwnerSet, doRebalance, renewLease)
		// Live-aware load rebalance: relieve a node carrying more concurrent live
		// recordings than its fair share by re-pointing its CLAIMED live (not yet
		// recording) channels to the live-coldest node. Never touches recording rows.
		c.rebalanceLiveLoad(all, activeSet, renewLease)
	}
	if needAssignment {
		c.assignerAssignMu.Lock()
		c.assignerAssigned = true
		c.assignerColdStart = nil
		c.assignerFleetSig = fleetSig
		c.assignerAssignMu.Unlock()
		log.Printf("[controller] assignment sweep: %d active node(s), equal split applied (Step B rebalance on membership change only)", len(active))
	}
}

const recordingLeaseTTL = 2 * time.Minute

func (c *Coordinator) clearStaleRecordingLeases(all []database.ChannelAssignment, now time.Time, protectedOwnerSet map[string]bool) {
	protected := make([]string, 0, len(protectedOwnerSet))
	for nodeID := range protectedOwnerSet {
		protected = append(protected, nodeID)
	}
	reset, err := c.Client.ResetStaleRecordingAssignments(now.Add(-recordingLeaseTTL), protected)
	if err != nil {
		log.Printf("[controller] clear stale recording leases: %v", err)
		return
	}
	if len(reset) == 0 {
		return
	}
	resetKeys := make(map[string]struct{}, len(reset))
	for _, ca := range reset {
		resetKeys[keyOf(ca)] = struct{}{}
	}
	for i := range all {
		if _, ok := resetKeys[keyOf(all[i])]; ok {
			all[i].Status = "claimed"
		}
	}
	log.Printf("[controller] reset %d stale recording lease(s)", len(reset))
}

func recordingLeaseFresh(lastHeartbeat string, now time.Time) bool {
	if lastHeartbeat == "" {
		return false
	}
	hb, err := time.Parse(time.RFC3339Nano, lastHeartbeat)
	return err == nil && now.Sub(hb) <= recordingLeaseTTL
}

// hasMovableImbalance reports whether the assignment sweep can and should run:
// true when some work is stranded (unassigned, or owned by a node outside the
// active set), or when some active node's share deviates from the equal split
// AND the over-target node owns at least one movable (claimed) row.
//
// A pinned recording COUNTS toward its owner's share — it occupies a slot on
// that node until the stream ends — but is never movable itself. Counting it
// while excluding it from movability is what makes equality achievable and
// stable: recordings starting/ending change no counts at all, so a healthy
// fleet converges after one sweep and stays put. (The previous version counted
// only movable rows: every recording start/end then shifted the targets, the
// deviation never cleared, and the controller re-swept the whole pool every
// cycle — fleet-wide stop/start churn.)
func (c *Coordinator) hasMovableImbalance(all []database.ChannelAssignment, active []database.Node, activeSet, heldSet, protectedOwnerSet map[string]bool) bool {
	if len(active) == 0 || len(all) == 0 {
		return false
	}
	nodes := append([]database.Node(nil), active...)
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].NodeID < nodes[j].NodeID })

	// Shares over the whole balancable pool: everything except rows on held
	// nodes (they keep their channels during the grace) and recordings that are
	// finishing on a non-active protected owner (draining/migrating — the work
	// leaves the fleet with that node, so it must not shape the split).
	counts := make(map[string]int, len(nodes))
	total := 0
	for _, ca := range all {
		owner := ca.AssignedNode
		if heldSet[owner] {
			continue
		}
		if ca.Status == "recording" && !activeSet[owner] {
			if protectedOwnerSet[owner] || owner == "" {
				continue // finishing on its (draining/migrating) owner, or being reclaimed
			}
			return true // recording marker on a dead node's row — needs a sweep/reclaim
		}
		if owner == "" || !activeSet[owner] {
			return true // stranded work: must be claimed/redistributed
		}
		counts[owner]++
		total++
	}
	targets := equalSplitCounts(total, nodes)

	deviates := false
	for _, n := range nodes {
		if counts[n.NodeID] != targets[n.NodeID] {
			deviates = true
			break
		}
	}
	if !deviates {
		return false
	}
	// Only sweep if the deviation is actually correctable: some over-share
	// node must own a movable (claimed) row. A node that is over its share
	// purely because of pinned recordings cannot shed anything yet.
	for _, ca := range all {
		if ca.Status == "recording" || heldSet[ca.AssignedNode] || !activeSet[ca.AssignedNode] {
			continue
		}
		if counts[ca.AssignedNode] > targets[ca.AssignedNode] {
			return true
		}
	}
	return false
}

// fleetSignature returns a stable string describing the current fleet
// membership (which nodes are active, migrating, or dead). It changes exactly
// when a node joins, leaves, or enters/exits the deadline-migration window,
// and is used to trigger a one-time rebalance only on such a membership
// change rather than on every liveness tick.
func fleetSignature(active, migrate, dead []database.Node) string {
	act := make([]string, 0, len(active))
	for _, n := range active {
		act = append(act, "A:"+n.NodeID)
	}
	for _, n := range migrate {
		act = append(act, "M:"+n.NodeID)
	}
	d := make([]string, 0, len(dead))
	for _, n := range dead {
		d = append(d, "D:"+n.NodeID)
	}
	sort.Strings(act)
	sort.Strings(d)
	return strings.Join(act, ",") + "|" + strings.Join(d, ",")
}

// computeLiveness evaluates liveness for every pooled channel and writes is_live.
// Returns a map keyed by "site/username" -> live (true if live). Only channels
// with a definitive result are present; unknown probes (errors, geo-bans) are
// skipped so their previous is_live is preserved.
func (c *Coordinator) computeLiveness(ctx context.Context, cfg assignerConfig, all []database.ChannelAssignment) map[string]bool {
	live := map[string]bool{}

	// ── Chaturbate: bulk affiliate call (fast path) + per-channel fallback ──
	// The onlinerooms affiliate API returns ONLY the models under that white-label
	// affiliate, so even when it works it structurally under-reports the full
	// channel set the DVRs actually record. We use it as a fast confirmation for
	// the models it lists, then probe every channel it did NOT confirm live
	// per-channel (the cookie-less chatvideocontext endpoint, cached + rate-limited)
	// so the controller always holds a truthful live set to distribute. When
	// AffiliateWM is empty or the call errors, we probe every channel.
	if cfg.CBEnabled && server.Config != nil {
		affiliateAvailable := false
		var affiliate map[string]internal.AffiliateModel
		if server.Config.AffiliateWM != "" {
			models, affiliateErr := internal.FetchAffiliateOnlineModels(ctx, server.Config.AffiliateWM, server.Config.Domain)
			if affiliateErr == nil {
				affiliate = models
				affiliateAvailable = true
			} else {
				log.Printf("[controller] CB affiliate check error: %v — falling back to per-channel liveness", affiliateErr)
			}
		} else {
			log.Printf("[controller] CB affiliate WM not configured — using per-channel liveness fallback")
		}

		var cbLive, cbDead []string
		sem := make(chan struct{}, maxInt(4, cfg.SCConcurrency*2))
		var wg sync.WaitGroup
		var liveMu sync.Mutex
		for _, ca := range all {
			if ca.Site != "chaturbate" {
				continue
			}
			k := keyOf(ca)
			if affiliateAvailable {
				if m, ok := affiliate[strings.ToLower(ca.Username)]; ok && m.CurrentShow != "away" && m.CurrentShow != "offline" {
					liveMu.Lock()
					live[k] = true
					cbLive = append(cbLive, ca.Username)
					liveMu.Unlock()
					continue
				}
			}
			if ctx.Err() != nil {
				break
			}
			wg.Add(1)
			go func(username, key string) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				res := c.checkChaturbateLive(ctx, username)
				liveMu.Lock()
				switch res {
				case LivenessLive:
					live[key] = true
					cbLive = append(cbLive, username)
				case LivenessOffline:
					live[key] = false
					cbDead = append(cbDead, username)
				}
				liveMu.Unlock()
			}(ca.Username, k)
		}
		wg.Wait()
		cbDead = filterNonRecording(all, cbDead)
		if err := c.Client.SetSiteLiveness("chaturbate", cbLive, cbDead); err != nil {
			log.Printf("[controller] CB is_live update error: %v", err)
		}
	}

	// ── Stripchat: per-model checks, throttled ──
	var sc []database.ChannelAssignment
	for _, ca := range all {
		if ca.Site == "stripchat" {
			sc = append(sc, ca)
		}
	}
	if len(sc) > 0 {
		results := c.checkStripchatBatch(ctx, cfg, sc)
		var scLive, scDead []string
		for _, ca := range sc {
			entry, ok := results[ca.Username]
			if !ok || !entry.known {
				continue // geo-ban / error → keep prior flag
			}
			k := keyOf(ca)
			live[k] = entry.live
			if entry.live {
				scLive = append(scLive, ca.Username)
			} else {
				scDead = append(scDead, ca.Username)
			}
		}
		scDead = filterNonRecording(all, scDead)
		if err := c.Client.SetSiteLiveness("stripchat", scLive, scDead); err != nil {
			log.Printf("[controller] SC is_live update error: %v", err)
		}
	}

	return live
}

// cbLiveEntry caches a single per-channel chaturbate liveness probe result.
type cbLiveEntry struct {
	res LivenessResult
	at  time.Time
}

// checkChaturbateLive probes one chaturbate channel via the configured
// LivenessChecker (the chatvideocontext room check, cookie-authenticated when
// server.Config.Cookies is set) and caches the result. This is the per-channel
// fallback used when the bulk affiliate onlinerooms API is unset or
// under-reports non-affiliate models, so the controller always has a truthful
// live set to distribute.
//
// Definitive results (live/offline) are cached for 2 minutes. Transient/unknown
// probes are cached only briefly (20s) so a channel whose probe was cut off by
// the cycle timeout (or hit a Cloudflare challenge) is retried on the very next
// cycle instead of being stranded as unassigned for minutes — otherwise the
// fleet plateaus at "however many channels one 90s pass can probe".
func (c *Coordinator) checkChaturbateLive(ctx context.Context, username string) LivenessResult {
	c.cbLiveMu.Lock()
	if c.cbLiveCache == nil {
		c.cbLiveCache = map[string]cbLiveEntry{}
	} else if e, ok := c.cbLiveCache[username]; ok {
		ttl := 2 * time.Minute
		if e.res == LivenessUnknown {
			ttl = 20 * time.Second
		}
		if time.Since(e.at) < ttl {
			c.cbLiveMu.Unlock()
			return e.res
		}
	}
	c.cbLiveMu.Unlock()

	var res LivenessResult
	if c.LiveCheck != nil {
		res = c.LiveCheck.CheckLive(ctx, "chaturbate", username)
	} else {
		res = LivenessUnknown
	}

	c.cbLiveMu.Lock()
	c.cbLiveCache[username] = cbLiveEntry{res: res, at: time.Now()}
	c.cbLiveMu.Unlock()
	return res
}

// scLiveResult is the outcome of a Stripchat liveness probe for one model.
type scLiveResult struct {
	live  bool
	known bool
}

// scLiveEntry caches one definitive Stripchat liveness probe result.
// Unknown/failed probes are never cached (they retry next cycle).
type scLiveEntry struct {
	live bool
	at   time.Time
}

// scLivenessProbeBudget bounds how many stale Stripchat models the leader
// probes in one controller cycle. The SCStaleMin cache spreads steady-state
// probing across cycles; the budget additionally caps the cold-start scan
// (every model stale after a restart) so one cycle cannot spend minutes
// probing ~500 models two-requests-each before assignment runs. Models past
// the budget keep their previous is_live flag and are probed next cycle.
const scLivenessProbeBudget = 80

// scProbeSelection splits the Stripchat pool into models to probe this cycle
// (stale or never probed, oldest first, capped at budget) and models answered
// from the fresh cache. Pure function — unit-tested.
func scProbeSelection(chs []database.ChannelAssignment, cache map[string]scLiveEntry, now time.Time, ttl time.Duration, budget int) (probe []database.ChannelAssignment, cached map[string]scLiveResult) {
	cached = make(map[string]scLiveResult)
	var stale []database.ChannelAssignment
	for _, ca := range chs {
		if e, ok := cache[ca.Username]; ok && now.Sub(e.at) < ttl {
			cached[ca.Username] = scLiveResult{live: e.live, known: true}
			continue
		}
		stale = append(stale, ca)
	}
	sort.SliceStable(stale, func(i, j int) bool {
		ei, iok := cache[stale[i].Username]
		ej, jok := cache[stale[j].Username]
		switch {
		case iok != jok:
			return !iok // never probed first
		case iok && !ei.at.Equal(ej.at):
			return ei.at.Before(ej.at) // oldest probe first
		default:
			return stale[i].Username < stale[j].Username
		}
	})
	if budget >= 0 && len(stale) > budget {
		stale = stale[:budget]
	}
	return stale, cached
}

// checkStripchatBatch checks the stale Stripchat models concurrently with a
// bounded worker pool. Returns username -> result for every model it could
// answer (fresh cache hits plus this cycle's probes). A parse/HTTP failure
// yields no entry so the caller preserves the prior flag.
func (c *Coordinator) checkStripchatBatch(ctx context.Context, cfg assignerConfig, chs []database.ChannelAssignment) map[string]scLiveResult {
	ttl := time.Duration(maxInt(1, cfg.SCStaleMin)) * time.Minute

	c.scLiveMu.Lock()
	if c.scLiveCache == nil {
		c.scLiveCache = make(map[string]scLiveEntry)
	}
	probe, out := scProbeSelection(chs, c.scLiveCache, time.Now(), ttl, scLivenessProbeBudget)
	c.scLiveMu.Unlock()

	var mu sync.Mutex
	sem := make(chan struct{}, maxInt(1, cfg.SCConcurrency))
	var wg sync.WaitGroup

	client := &http.Client{Timeout: time.Duration(maxInt(1, cfg.SCCheckTimeoutSec)) * time.Second}

	for _, ca := range probe {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(u string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return // cycle budget spent; model keeps its previous flag
			}
			defer func() { <-sem }()
			live, known := fetchStripchatLive(client, u)
			if known {
				mu.Lock()
				out[u] = scLiveResult{live: live, known: true}
				mu.Unlock()
			}
		}(ca.Username)
	}
	wg.Wait()

	// Cache definitive results only.
	c.scLiveMu.Lock()
	for _, ca := range probe {
		if res, ok := out[ca.Username]; ok && res.known {
			c.scLiveCache[ca.Username] = scLiveEntry{live: res.live, at: time.Now()}
		}
	}
	c.scLiveMu.Unlock()

	return out
}

func fetchStripchatLive(client *http.Client, username string) (live, known bool) {
	// Try the v2 cam API first — this is the working endpoint used by
	// StreaMonitor and other scrapers. Stripchat removed __PRELOADED_STATE__
	// from their SSR pages around August 2026.
	if l, k := fetchStripchatLiveV2(client, username); k {
		return l, k
	}

	// Fall back to SSR page parsing (legacy).
	return fetchStripchatLiveSSR(client, username)
}

// fetchStripchatLiveV2 queries the Stripchat v2 cam API and returns live status.
// Uses the two-step flow: resolve username → model ID via hu.stripchat.com,
// then fetch cam data by model ID (the username-based endpoint returns 418).
func fetchStripchatLiveV2(client *http.Client, username string) (live, known bool) {
	cloakClient := &http.Client{Transport: internal.CreateTransport()}

	// Step 1: Resolve username to model ID.
	modelIDURL := fmt.Sprintf("https://hu.stripchat.com/api/front/users/user-ids/%s", username)
	modelReq, err := http.NewRequest("GET", modelIDURL, nil)
	if err != nil {
		return false, false
	}
	modelReq.Header.Set("User-Agent", controllerUA)
	modelReq.Header.Set("Accept", "application/json")
	modelResp, err := cloakClient.Do(modelReq)
	if err != nil {
		return false, false
	}
	defer modelResp.Body.Close()
	if modelResp.StatusCode == http.StatusNotFound {
		return false, true
	}
	if modelResp.StatusCode != http.StatusOK {
		return false, false
	}
	modelBody, err := io.ReadAll(modelResp.Body)
	if err != nil {
		return false, false
	}
	var modelResult struct {
		ID int `json:"id"`
	}
	if err := json.Unmarshal(modelBody, &modelResult); err != nil || modelResult.ID == 0 {
		return false, false
	}

	// Step 2: Fetch cam data by model ID.
	apiURL := fmt.Sprintf("https://stripchat.com/api/front/v2/models/%d/cam?uniq=%s", modelResult.ID, controllerUniq())
	req, err := http.NewRequest("GET", apiURL, nil)
	if err != nil {
		return false, false
	}
	req.Header.Set("User-Agent", controllerUA)
	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("X-Requested-With", "XMLHttpRequest")
	req.Header.Set("Origin", "https://stripchat.com")
	req.Header.Set("Referer", "https://stripchat.com/")

	resp, err := cloakClient.Do(req)
	if err != nil {
		return false, false
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return false, true
	}
	if resp.StatusCode != http.StatusOK {
		return false, false
	}

	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return false, false
	}

	var data struct {
		User struct {
			User struct {
				Status   string `json:"status"`
				IsLive   bool   `json:"isLive"`
				IsOnline bool   `json:"isOnline"`
			} `json:"user"`
		} `json:"user"`
		Cam struct {
		} `json:"cam"`
		Error *struct {
			Code string `json:"code"`
		} `json:"error,omitempty"`
	}
	if err := json.Unmarshal(b, &data); err != nil {
		return false, false
	}

	// API-level errors (e.g. "NOT_FOUND").
	if data.Error != nil {
		if data.Error.Code == "NOT_FOUND" {
			return false, true
		}
		return false, false
	}

	m := data.User.User
	// No cam data = model doesn't exist or is offline.
	if m.Status == "" && !m.IsLive && !m.IsOnline {
		return false, true
	}
	return m.IsLive && m.Status == "public", true
}

// controllerUniq generates a random alphanumeric string to defeat CDN caching.
func controllerUniq() string {
	const chars = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, 16)
	for i := range b {
		n, _ := rand.Int(rand.Reader, big.NewInt(int64(len(chars))))
		b[i] = chars[n.Int64()]
	}
	return string(b)
}

// fetchStripchatLiveSSR is the legacy SSR parser for window.__PRELOADED_STATE__.
func fetchStripchatLiveSSR(client *http.Client, username string) (live, known bool) {
	cloakClient := &http.Client{Transport: internal.CreateTransport()}
	pageURL := "https://stripchat.com/" + username
	req, err := http.NewRequest("GET", pageURL, nil)
	if err != nil {
		return false, false
	}
	req.Header.Set("User-Agent", controllerUA)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")

	resp, err := cloakClient.Do(req)
	if err != nil {
		return false, false
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return false, true
	}
	if resp.StatusCode != http.StatusOK {
		return false, false
	}

	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return false, false
	}
	html := string(b)

	// Try multiple known SSR state variable names.
	for _, stateMarker := range []string{"window.__PRELOADED_STATE__", "window.__INITIAL_STATE__", "window.__APP_STATE__"} {
		idx := strings.Index(html, stateMarker)
		if idx < 0 {
			continue
		}
		start := idx + len(stateMarker)
		for start < len(html) && (html[start] == ' ' || html[start] == '=') {
			start++
		}
		end := findControllerJSONEnd(html, start)
		if end < 0 {
			continue
		}
		var state struct {
			ViewCamBase struct {
				Model struct {
					Status   string `json:"status"`
					IsLive   bool   `json:"isLive"`
					IsOnline bool   `json:"isOnline"`
				} `json:"model"`
			} `json:"viewCamBase"`
		}
		if err := json.Unmarshal([]byte(html[start:end]), &state); err != nil {
			continue
		}
		m := state.ViewCamBase.Model
		if m.Status == "" && !m.IsLive && !m.IsOnline {
			return false, true
		}
		return m.IsLive && m.Status == "public", true
	}

	return false, false
}

// findControllerJSONEnd returns the index after the closing } of the JSON object
// starting at pos. Returns -1 if not found.
func findControllerJSONEnd(s string, pos int) int {
	if pos >= len(s) || s[pos] != '{' {
		return -1
	}
	depth := 0
	inStr := false
	escape := false
	for i := pos; i < len(s); i++ {
		c := s[i]
		if escape {
			escape = false
			continue
		}
		if c == '\\' && inStr {
			escape = true
			continue
		}
		if c == '"' {
			inStr = !inStr
			continue
		}
		if inStr {
			continue
		}
		if c == '{' {
			depth++
		} else if c == '}' {
			depth--
			if depth == 0 {
				return i + 1
			}
		}
	}
	return -1
}

// balanceSite distributes the ENTIRE pool (live + offline) of one site evenly
// across the active nodes, so that NO channel is ever left unassigned.
//
// Assignment is a pure, deterministic equal split — it does NOT depend on
// liveness. The pool is sorted by username and handed out in contiguous blocks
// so the first (N%M) nodes get base+1 channels and the rest get base; this is
// stable across cycles (no churn on a healthy fleet) and reproducible. Every
// channel ends up on an active node, so even an offline/unknown channel is
// placed and simply records when it goes live.
//
// Two channels are deliberately NOT relocated: a channel actively recording on a
// LIVE node (moving it would lose the in-progress recording) and a channel on a
// HELD (briefly-offline, within the grace window) node (a transient blip must
// not trigger a mass reassignment). Everything else is moved onto its equal slot,
// so the fleet converges to an exact even split with zero unassigned channels.
func (c *Coordinator) balanceSite(site string, all []database.ChannelAssignment, active []database.Node, activeSet map[string]bool, reclaimSet map[string]bool, heldSet map[string]bool, protectedOwnerSet map[string]bool, doRebalance bool, renewLease func() bool) {
	// Rows held for a briefly offline node are deliberately outside this sweep.
	// The rest of the pool is balanced only by count, which preserves stable
	// ownership while still ensuring no channel is left unassigned. A
	// deadline-migrating node's in-progress recordings are also pinned (their
	// owner is still alive), but its claimed channels remain in the pool so
	// they move onto live nodes before the runner is killed.
	var pool []database.ChannelAssignment
	for _, ca := range all {
		owner := ca.AssignedNode
		if heldSet[owner] {
			continue // held node keeps its channels during the grace window
		}
		if ca.Status == "recording" && !activeSet[owner] && (protectedOwnerSet[owner] || owner == "") {
			continue // finishing on a draining/migrating owner, or being reclaimed
		}
		pool = append(pool, ca)
	}
	if len(active) == 0 || len(pool) == 0 {
		return
	}

	// Deterministic order so the split is stable across cycles (no churn).
	sort.Slice(pool, func(i, j int) bool {
		if pool[i].Site == pool[j].Site {
			return pool[i].Username < pool[j].Username
		}
		return pool[i].Site < pool[j].Site
	})

	sorted := append([]database.Node{}, active...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].NodeID < sorted[j].NodeID })
	targets := equalSplitCounts(len(pool), sorted)
	// A pinned recording counts toward its owner's share (it occupies a slot on
	// that node until the stream ends) but the move loop below never relocates
	// it. This is what makes the split achievable and stable: recordings
	// starting/ending change no counts, so a converged fleet stops moving.
	counts := make(map[string]int, len(sorted))
	for _, ca := range pool {
		if activeSet[ca.AssignedNode] {
			counts[ca.AssignedNode]++
		}
	}

	// First fill empty slots. This runs even without a membership rebalance so
	// newly discovered channels cannot remain unassigned.
	mutations := 0
	for _, ca := range pool {
		if ca.AssignedNode != "" {
			continue
		}
		want := pickUnderTarget(sorted, targets, counts)
		if want == "" {
			continue
		}
		if mutations > 0 && mutations%10 == 0 && !renewLease() {
			log.Printf("[controller] lease lost during assignment sweep; stopping")
			return
		}
		if ok, err := c.Client.ClaimSpecificChannel(ca.Username, ca.Site, want); err != nil {
			log.Printf("[controller] claim %s/%s -> %s error: %v", ca.Site, ca.Username, want, err)
			continue
		} else if ok {
			counts[want]++
			mutations++
		}
	}
	if !doRebalance {
		return
	}

	// Then move only from an overloaded/dead node to an under-target node.
	// A recording is NEVER moved — whatever its owner's state, it occupies one
	// of its node's slots until the stream ends (the RPC refuses it anyway); a
	// dead node's rows are freed by the reclaim path above instead.
	for _, ca := range pool {
		cur := ca.AssignedNode
		if cur == "" || heldSet[cur] || ca.Status == "recording" {
			continue
		}
		if activeSet[cur] && counts[cur] <= targets[cur] {
			continue
		}
		want := pickUnderTarget(sorted, targets, counts)
		if want == "" || want == cur {
			continue
		}
		if mutations > 0 && mutations%10 == 0 && !renewLease() {
			log.Printf("[controller] lease lost during assignment sweep; stopping")
			return
		}
		moved, err := c.Client.ReassignChannel(ca.Username, ca.Site, cur, want)
		if err != nil {
			log.Printf("[controller] reassign %s/%s %s -> %s error: %v", ca.Site, ca.Username, cur, want, err)
			continue
		}
		if !moved {
			// Zero rows matched: the row moved or became recording underneath us.
			// Our snapshot is stale for this row — leave the counts untouched (they
			// are wrong either way) and let the next cycle's fresh read correct it.
			log.Printf("[controller] reassign %s/%s %s -> %s was a no-op (row moved or became recording elsewhere)", ca.Site, ca.Username, cur, want)
			continue
		}
		if activeSet[cur] {
			counts[cur]--
		}
		counts[want]++
		mutations++
	}
}

// rebalanceLiveLoad relieves a node that is carrying more concurrent live
// recordings than its fair share by re-pointing its CLAIMED live (is_live &&
// status != recording) channels to the node with the fewest live recordings.
//
// It ONLY touches rows where is_live=true AND status != "recording". At that
// instant no node is capturing the channel, so re-pointing assigned_node loses
// nothing — this is a pure pre-recording redirect. In-progress recordings
// (status=="recording") are never candidates and never moved, so no recording
// is ever split, moved, or lost. The move is applied atomically via
// ReassignChannel, and only the excess over fair share is moved (and only to a
// node strictly below its own share) to prevent churn / ping-pong.
// liveRebalanceMove describes a single safe pre-recording reassignment.
type liveRebalanceMove struct {
	ca  database.ChannelAssignment
	src string
	dst string
}

// pickLiveRebalanceMove finds one reassignment that relieves a node over its
// live fair share. Only a channel that is is_live && status != "recording"
// (live but not yet recording — nothing is being captured) and owned by an
// over-share node is a candidate, and it is re-pointed to the live-coldest
// active node (fewest recordings, tie-break node_id) that is strictly below its
// own share. Returns nil when balanced or nothing is safely movable. This pure
// function carries the recording-safety invariants and is unit-tested.
func pickLiveRebalanceMove(all []database.ChannelAssignment, active map[string]bool, rec map[string]int, fair int) *liveRebalanceMove {
	for _, ca := range all {
		if !ca.IsLive || ca.Status == "recording" || ca.AssignedNode == "" || !active[ca.AssignedNode] {
			continue // never a recording, never an unassigned/off-node channel
		}
		src := ca.AssignedNode
		if rec[src] <= fair {
			continue // source within its fair share — no need to shed
		}
		dst := ""
		dstRec := -1
		for n := range active {
			if rec[n] >= fair {
				continue // target must be strictly below share to avoid ping-pong
			}
			if dst == "" || rec[n] < dstRec || (rec[n] == dstRec && n < dst) {
				dst = n
				dstRec = rec[n]
			}
		}
		if dst == "" || dst == src {
			continue
		}
		return &liveRebalanceMove{ca: ca, src: src, dst: dst}
	}
	return nil
}

func (c *Coordinator) rebalanceLiveLoad(all []database.ChannelAssignment, active map[string]bool, renewLease func() bool) {
	if c.Client == nil || len(active) == 0 {
		return
	}

	// Live-recording load per node (the work that actually stresses a node).
	rec := make(map[string]int, len(active))
	totalRec := 0
	for _, ca := range all {
		if ca.Status == "recording" && ca.AssignedNode != "" && active[ca.AssignedNode] {
			rec[ca.AssignedNode]++
			totalRec++
		}
	}
	if totalRec == 0 {
		return
	}
	fair := (totalRec + len(active) - 1) / len(active)
	if fair < 1 {
		fair = 1
	}

	mutations := 0
	for {
		m := pickLiveRebalanceMove(all, active, rec, fair)
		if m == nil {
			return
		}
		if mutations > 0 && mutations%10 == 0 && !renewLease() {
			log.Printf("[controller] lease lost during live-load balance; stopping")
			return
		}
		moved, err := c.Client.ReassignChannel(m.ca.Username, m.ca.Site, m.src, m.dst)
		if err != nil {
			log.Printf("[controller] live-load reassign %s/%s %s -> %s error: %v", m.ca.Site, m.ca.Username, m.src, m.dst, err)
			// Degrade conservatively: stop shedding this source on a persistent
			// error rather than retrying the same move forever.
			rec[m.src] = fair
			continue
		}
		if !moved {
			// The RPC's guarded UPDATE matched zero rows: the row moved elsewhere
			// or flipped to recording between the snapshot and the write. Mark it
			// recording in the local snapshot so pickLiveRebalanceMove skips it —
			// without this the same row is re-picked forever (it once produced six
			// identical moves of one channel in a single tick). The stale flag only
			// lives in this cycle's snapshot; the next cycle re-reads fresh state.
			log.Printf("[controller] live-load reassign %s/%s %s -> %s was a no-op (row moved or became recording elsewhere) — skipping it this cycle", m.ca.Site, m.ca.Username, m.src, m.dst)
			for i := range all {
				if all[i].Site == m.ca.Site && all[i].Username == m.ca.Username {
					all[i].Status = "recording"
					break
				}
			}
			continue
		}
		rec[m.src]--
		rec[m.dst]++
		mutations++
		// Reflect the move in the snapshot so the next pick sees the row on its
		// new owner instead of re-moving the same row.
		for i := range all {
			if all[i].Site == m.ca.Site && all[i].Username == m.ca.Username {
				all[i].AssignedNode = m.dst
				break
			}
		}
		log.Printf("[controller] live-load balance: moved %s/%s %s -> %s", m.ca.Site, m.ca.Username, m.src, m.dst)
	}
}

func equalSplitCounts(total int, nodes []database.Node) map[string]int {
	targets := make(map[string]int, len(nodes))
	if len(nodes) == 0 {
		return targets
	}
	base, remainder := total/len(nodes), total%len(nodes)
	for i, n := range nodes {
		targets[n.NodeID] = base
		if i < remainder {
			targets[n.NodeID]++
		}
	}
	return targets
}

// equalSplitTarget assigns the first remainder nodes one additional channel.
// It is safe when there are fewer channels than nodes.
func equalSplitTarget(i, total int, nodes []database.Node) string {
	base := total / len(nodes)
	rem := total % len(nodes)
	if i < rem*(base+1) {
		return nodes[i/(base+1)].NodeID
	}
	return nodes[rem+(i-rem*(base+1))/base].NodeID
}

// pickUnderTarget returns an active node whose current count is below its
// target, preferring the least-loaded (tie-break by node_id). "" if none.
func pickUnderTarget(active []database.Node, target, counts map[string]int) string {
	best := ""
	bestCount := -1
	for _, n := range active {
		cnt := counts[n.NodeID]
		if cnt >= target[n.NodeID] {
			continue
		}
		if best == "" || cnt < bestCount || (cnt == bestCount && n.NodeID < best) {
			best = n.NodeID
			bestCount = cnt
		}
	}
	return best
}

func keyOf(ca database.ChannelAssignment) string {
	return ca.Site + "/" + ca.Username
}

// filterNonRecording removes usernames whose row is currently "recording",
// so a transient offline reading can never flip a live recording's is_live.
func filterNonRecording(all []database.ChannelAssignment, usernames []string) []string {
	rec := map[string]bool{}
	for _, ca := range all {
		if ca.Status == "recording" {
			rec[strings.ToLower(ca.Username)] = true
		}
	}
	out := usernames[:0]
	for _, u := range usernames {
		if !rec[strings.ToLower(u)] {
			out = append(out, u)
		}
	}
	return out
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// assignerConfig returns the (cached) assignment tunables, loading any overrides
// from app_settings.key = 'assigner_config' on first use.
func (c *Coordinator) assignerConfig() assignerConfig {
	c.assignerCfgMu.Lock()
	defer c.assignerCfgMu.Unlock()
	if c.assignerCfg != nil {
		return *c.assignerCfg
	}
	cfg := defaultAssignerConfig()
	if c.Client != nil {
		var raw map[string]int
		if err := c.Client.GetSetting("assigner_config", &raw); err == nil {
			if v, ok := raw["cycle_interval_sec"]; ok && v > 0 {
				cfg.CycleIntervalSec = v
			}
			if v, ok := raw["heartbeat_timeout_sec"]; ok && v > 0 {
				cfg.HeartbeatTimeoutSec = v
			}
			if v, ok := raw["cold_start_offline_threshold"]; ok {
				cfg.ColdStartOfflineThr = v
			}
			if v, ok := raw["cold_start_wait_sec"]; ok && v > 0 {
				cfg.ColdStartWaitSec = v
			}
			if v, ok := raw["sc_concurrency"]; ok && v > 0 {
				cfg.SCConcurrency = v
			}
			if v, ok := raw["sc_check_timeout_sec"]; ok && v > 0 {
				cfg.SCCheckTimeoutSec = v
			}
			if v, ok := raw["sc_stale_min"]; ok && v > 0 {
				cfg.SCStaleMin = v
			}
			if v, ok := raw["cb_enabled"]; ok {
				cfg.CBEnabled = v != 0
			}
			if v, ok := raw["lease_ttl_sec"]; ok && v > 0 {
				cfg.LeaseTTLSec = v
			}
			if v, ok := raw["deadline_migration_window_min"]; ok && v > 0 {
				cfg.DeadlineMigrationWindowMin = v
			}
		}
	}
	c.assignerCfg = &cfg
	return cfg
}
