package coordinator

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/teacat/chaturbate-dvr/database"
	"github.com/teacat/chaturbate-dvr/entity"
	"github.com/teacat/chaturbate-dvr/server"
)

// fakeLiveChecker is a deterministic LivenessChecker for tests.
type fakeLiveChecker struct {
	live map[string]bool // username -> live (absent = offline)
}

func (f fakeLiveChecker) CheckLive(_ context.Context, _, username string) LivenessResult {
	if f.live[username] {
		return LivenessLive
	}
	return LivenessOffline
}

// TestSCProbeSelection verifies the Stripchat probe throttle: fresh cache
// hits are answered without probing, stale/never-probed models are probed
// oldest-first, and the per-cycle budget caps the probe list.
func TestSCProbeSelection(t *testing.T) {
	now := time.Now()
	ttl := 10 * time.Minute
	cache := map[string]scLiveEntry{
		"fresh": {live: true, at: now.Add(-2 * time.Minute)},
		"stale": {live: true, at: now.Add(-30 * time.Minute)},
		"mid":   {live: false, at: now.Add(-15 * time.Minute)},
	}
	var chs []database.ChannelAssignment
	for _, u := range []string{"never1", "fresh", "stale", "never2", "mid"} {
		chs = append(chs, database.ChannelAssignment{Username: u, Site: "stripchat"})
	}

	probe, cached := scProbeSelection(chs, cache, now, ttl, 2)
	if len(cached) != 1 || !cached["fresh"].known || !cached["fresh"].live {
		t.Fatalf("fresh cache hit missing/wrong: %+v", cached)
	}
	if len(probe) != 2 {
		t.Fatalf("budget=2: probe=%d want 2 (%+v)", len(probe), probe)
	}
	// Never-probed first (deterministic username order), then oldest.
	if probe[0].Username != "never1" || probe[1].Username != "never2" {
		t.Fatalf("probe order = [%s %s], want [never1 never2]", probe[0].Username, probe[1].Username)
	}

	probe, _ = scProbeSelection(chs, cache, now, ttl, 80)
	want := []string{"never1", "never2", "stale", "mid"}
	if len(probe) != len(want) {
		t.Fatalf("probe=%d want %d", len(probe), len(want))
	}
	for i, w := range want {
		if probe[i].Username != w {
			t.Fatalf("probe[%d]=%s want %s", i, probe[i].Username, w)
		}
	}
}

// liveFakeDB is a minimal Supabase fake for the liveness-wiring cycle test.
// It models the flip-only is_live PATCH (site+username in-list) and records
// every reassign RPC so the test can prove recordings are never moved.
type liveFakeDB struct {
	nodes       []database.Node
	assignments []database.ChannelAssignment
	reassigned  []string // "username:from->to"
}

func (f *liveFakeDB) handler(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	switch {
	case r.Method == "POST" && strings.Contains(r.URL.Path, "/rpc/claim_controller_lease"):
		json.NewEncoder(w).Encode(true)
	case r.Method == "GET" && strings.Contains(r.URL.Path, "/app_settings"):
		writeJSON(w, []map[string]interface{}{})
	case r.Method == "GET" && strings.Contains(r.URL.Path, "/nodes"):
		writeJSON(w, f.nodes)
	case r.Method == "GET" && strings.Contains(r.URL.Path, "/channel_assignments"):
		writeJSON(w, f.assignments)
	case r.Method == "PATCH" && strings.Contains(r.URL.Path, "/channel_assignments"):
		f.applyLivenessPatch(r, body)
		writeJSON(w, []database.ChannelAssignment{})
	case r.Method == "POST" && strings.Contains(r.URL.Path, "/rpc/reassign_channel"):
		var req struct {
			Username string `json:"p_username"`
			From     string `json:"p_from_node"`
			To       string `json:"p_to_node"`
		}
		_ = json.Unmarshal(body, &req)
		f.reassigned = append(f.reassigned, req.Username+":"+req.From+"->"+req.To)
		for i := range f.assignments {
			if f.assignments[i].Username == req.Username {
				f.assignments[i].AssignedNode = req.To
			}
		}
		json.NewEncoder(w).Encode([]bool{true})
	case r.Method == "POST" && strings.Contains(r.URL.Path, "/rpc/reclaim_node_channels"):
		writeJSON(w, []map[string]int{{"reclaimed": 0}})
	default:
		w.WriteHeader(http.StatusInternalServerError)
	}
}

// applyLivenessPatch applies the flip-only SetSiteLiveness PATCH semantics:
// only rows whose current is_live differs from the body's are touched.
func (f *liveFakeDB) applyLivenessPatch(r *http.Request, body []byte) {
	q := r.URL.Query()
	if !strings.Contains(q.Get("username"), "in.(") {
		return // stale-lease reset etc.: no-op in this fake
	}
	var payload struct {
		IsLive bool `json:"is_live"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return
	}
	inList := q.Get("username")
	inList = strings.TrimPrefix(inList, "in.(")
	inList = strings.TrimSuffix(inList, ")")
	want := map[string]bool{}
	for _, u := range strings.Split(inList, ",") {
		want[strings.Trim(u, `" `)] = true
	}
	site := q.Get("site")
	site = strings.TrimPrefix(site, "eq.")
	for i := range f.assignments {
		ca := &f.assignments[i]
		if ca.Site == site && want[ca.Username] && ca.IsLive != payload.IsLive {
			ca.IsLive = payload.IsLive
			ca.LiveCheckedAt = time.Now().UTC().Format(time.RFC3339)
		}
	}
}

func (f *liveFakeDB) byUsername(u string) *database.ChannelAssignment {
	for i := range f.assignments {
		if f.assignments[i].Username == u {
			return &f.assignments[i]
		}
	}
	return nil
}

// TestControllerCycleWritesLivenessAndNeverMovesRecordings drives a full
// leader cycle with a live-checker confirming "liveone" is live. The cycle
// must (a) flip liveone's is_live to true via the liveness PATCH — proving
// computeLiveness is wired into the cycle — (b) keep recording rows' is_live
// true (filterNonRecording), and (c) never reassign a recording row.
func TestControllerCycleWritesLivenessAndNeverMovesRecordings(t *testing.T) {
	prevCfg := server.Config
	server.Config = &entity.Config{Domain: "https://www.cb.xxx/"}
	defer func() { server.Config = prevCfg }()

	hb := time.Now().UTC().Add(-20 * time.Second).Format(time.RFC3339Nano)
	fake := &liveFakeDB{
		nodes: []database.Node{
			{NodeID: "node-a", Status: "online", LastHeartbeat: hb},
			{NodeID: "node-b", Status: "online", LastHeartbeat: hb},
		},
		assignments: []database.ChannelAssignment{
			{Username: "aaa-rec1", Site: "chaturbate", AssignedNode: "node-a", Status: "recording", IsLive: true, LastHeartbeat: hb},
			{Username: "aab-rec2", Site: "chaturbate", AssignedNode: "node-a", Status: "recording", IsLive: true, LastHeartbeat: hb},
			{Username: "aac-rec3", Site: "chaturbate", AssignedNode: "node-a", Status: "recording", IsLive: true, LastHeartbeat: hb},
			{Username: "bbb-rec1", Site: "chaturbate", AssignedNode: "node-b", Status: "recording", IsLive: true, LastHeartbeat: hb},
			{Username: "liveone", Site: "chaturbate", AssignedNode: "node-a", Status: "claimed", IsLive: false},
		},
	}
	srv := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer srv.Close()

	coord := &Coordinator{
		NodeID:    "node-a",
		Client:    database.NewClient(srv.URL, "test-key"),
		LiveCheck: fakeLiveChecker{live: map[string]bool{"liveone": true}},
	}
	coord.runControllerCycle()

	live := fake.byUsername("liveone")
	if live == nil || !live.IsLive {
		t.Fatalf("liveone is_live must be flipped true by the cycle's liveness pass, got %+v", live)
	}
	if live.LiveCheckedAt == "" {
		t.Fatalf("liveone live_checked_at must be set by the liveness pass")
	}
	for _, rec := range []string{"aaa-rec1", "aab-rec2", "aac-rec3", "bbb-rec1"} {
		row := fake.byUsername(rec)
		if row == nil || !row.IsLive || row.Status != "recording" {
			t.Fatalf("recording %s must stay recording+live, got %+v", rec, row)
		}
		for _, mv := range fake.reassigned {
			if strings.HasPrefix(mv, rec+":") {
				t.Fatalf("recording %s must never be reassigned, moves=%v", rec, fake.reassigned)
			}
		}
	}
}
