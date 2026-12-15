package outboundgroup

import (
	"encoding/json"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

// A single fast sample must not be trusted at face value; many
// samples at the same latency must score better.

func TestSmartConfidenceShrinksSingleFastSample(t *testing.T) {
	now := time.Now()
	single := &smartPolicyState{}
	single.observeLatency(40, now)
	effSingle := single.effectiveScore(smartUnknownScore, now)
	if !(effSingle > 40 && effSingle < smartUnknownScore) {
		t.Fatalf("single sample must shrink toward the prior, got %v", effSingle)
	}

	many := &smartPolicyState{}
	for i := 0; i < 20; i++ {
		many.observeLatency(40, now)
	}
	effMany := many.effectiveScore(smartUnknownScore, now)
	if !(effMany > 40 && effMany < effSingle) {
		t.Fatalf("many samples must shrink less than one, many=%v single=%v", effMany, effSingle)
	}
}

// histFakeProxy adds DelayHistoryForTestUrl to fakeProxy so synthetic
// fallback shrinkage can be exercised.
type histFakeProxy struct {
	*fakeProxy
	history []C.DelayHistory
}

func (h *histFakeProxy) DelayHistoryForTestUrl(url string) []C.DelayHistory {
	return h.history
}

func histProxy(name string, delay uint16, samples int) *histFakeProxy {
	h := &histFakeProxy{fakeProxy: newFakeProxy(name, delay)}
	for i := 0; i < samples; i++ {
		h.history = append(h.history, C.DelayHistory{Time: time.Now(), Delay: delay})
	}
	return h
}

func TestSmartSyntheticFallbackShrinksOnThinHistory(t *testing.T) {
	thin := histProxy("thin", 40, 1)
	rich := histProxy("rich", 40, 12)
	proxies := []C.Proxy{thin, rich}
	s := newTestSmartWithProxies(proxies...)
	ranked := s.rankedCandidates(proxies, time.Now())
	if len(ranked) != 2 {
		t.Fatalf("expected 2 candidates, got %d", len(ranked))
	}
	if ranked[0].proxy.Name() != "rich" {
		t.Fatalf("equal last delay: richer history must rank first, got %s (scores %v)",
			ranked[0].proxy.Name(), []float64{ranked[0].score, ranked[1].score})
	}
}

// Latency swing must add penalty; stable latency must not.

func TestSmartLatencyDevPenalty(t *testing.T) {
	now := time.Now()
	stable := &smartPolicyState{}
	for i := 0; i < 15; i++ {
		stable.observeLatency(100, now)
	}
	if got := stable.penalty(now); got != 0 {
		t.Fatalf("stable latency must carry no dev penalty, got %v", got)
	}

	swinging := &smartPolicyState{}
	for i := 0; i < 20; i++ {
		if i%2 == 0 {
			swinging.observeLatency(100, now)
		} else {
			swinging.observeLatency(2100, now)
		}
	}
	if got := swinging.penalty(now); got <= 20 {
		t.Fatalf("swinging latency must carry a dev penalty, got %v (score %v dev %v)",
			got, swinging.score, swinging.latDev)
	}
}

// A cluster of failures across many members with no success is a
// local outage, not per-node guilt; failures after a success count again.

func TestSmartOutageClusterSuppressesFailures(t *testing.T) {
	proxies := make([]C.Proxy, 0, 6)
	names := []string{"o0", "o1", "o2", "o3", "o4", "o5"}
	for _, name := range names {
		proxies = append(proxies, newFakeProxy(name, 100))
	}
	s := newTestSmartWithProxies(proxies...)
	md := &C.Metadata{Host: "example.com"}

	// Two distinct failures alone still count.
	s.reportFailure("o0", md)
	s.reportFailure("o1", md)
	if s.states["o0"].failStreak != 1 || s.states["o1"].failStreak != 1 {
		t.Fatalf("isolated failures must be recorded, got o0=%d o1=%d",
			s.states["o0"].failStreak, s.states["o1"].failStreak)
	}

	// Fail the rest inside the same window: the cluster is an outage and the
	// whole window (including the first two) must be rolled back.
	for _, name := range names[2:] {
		s.reportFailure(name, md)
	}
	for _, name := range names {
		if st := s.states[name]; st != nil && st.failStreak != 0 {
			t.Fatalf("outage failures must not stick to %s, streak=%d", name, st.failStreak)
		}
	}

	// A success ends the outage window; the next failure counts again.
	s.reportLatencyWithGen("o0", md, 100, 0, false)
	s.reportFailure("o0", md)
	if s.states["o0"].failStreak != 1 {
		t.Fatalf("failure after a success must count, streak=%d", s.states["o0"].failStreak)
	}
}

// Failures right after a state import (config reload) are
// in-flight collateral, not new evidence.

func TestSmartImportGraceSuppressesFailures(t *testing.T) {
	proxies := []C.Proxy{newFakeProxy("g0", 100), newFakeProxy("g1", 120)}
	prev := newTestSmartWithProxies(proxies...)
	prev.states["g0"] = &smartPolicyState{score: 100, lastSample: time.Now()}

	s := newTestSmartWithProxies(proxies...)
	s.ImportStateFrom(prev)

	s.reportFailure("g0", &C.Metadata{Host: "example.com"})
	if got := s.states["g0"].failStreak; got != 0 {
		t.Fatalf("failure inside the import grace window must not record, streak=%d", got)
	}
}

// memStateStore is an in-memory smartStateStore for persistence tests.
type memStateStore struct {
	m map[string][]byte
}

func newMemStateStore() *memStateStore { return &memStateStore{m: map[string][]byte{}} }

func (s *memStateStore) SmartStates() map[string][]byte {
	out := make(map[string][]byte, len(s.m))
	for k, v := range s.m {
		cp := make([]byte, len(v))
		copy(cp, v)
		out[k] = cp
	}
	return out
}

func (s *memStateStore) SetSmartState(key string, payload []byte) {
	if len(payload) == 0 {
		delete(s.m, key)
		return
	}
	cp := make([]byte, len(payload))
	copy(cp, payload)
	s.m[key] = cp
}

func newPersistTestSmart(name string, proxies ...C.Proxy) *Smart {
	s, err := NewSmart(
		GroupCommonOption{Name: name, URL: C.DefaultTestURL()},
		SmartOption{},
		nil,
		[]P.ProxyProvider{&fakeProvider{proxies: proxies}},
	)
	if err != nil {
		panic(err)
	}
	return s
}

// Member state survives a restart via the store, matched by
// fingerprint so a renamed node with the same address keeps its history.
func TestSmartStatePersistenceRoundTrip(t *testing.T) {
	store := newMemStateStore()
	old := newFakeProxy("old-name", 100)
	old.addr = "10.0.0.1:443"
	g1 := newPersistTestSmart("persist-test", old)
	g1.reportLatencyWithGen("old-name", &C.Metadata{Host: "example.com"}, 120, 0, false)
	g1.persistStatesNow(store)
	if len(store.m) == 0 {
		t.Fatal("expected persisted state entries")
	}

	renamed := newFakeProxy("new-name", 100)
	renamed.addr = "10.0.0.1:443"
	g2 := newPersistTestSmart("persist-test", renamed)
	restored := g2.loadPersistedStatesFrom(store, []C.Proxy{renamed})
	if restored != 1 {
		t.Fatalf("expected 1 restored member (fingerprint match despite rename), got %d", restored)
	}
	st := g2.states["new-name"]
	if st == nil || st.score != 120 {
		t.Fatalf("restored score must be 120, got %+v", st)
	}
	if st.samples <= 0 {
		t.Fatalf("restored sample count must be positive, got %v", st.samples)
	}
}

func TestSmartStatePersistenceSkipsStale(t *testing.T) {
	store := newMemStateStore()
	fp := newFakeProxy("stale", 100)
	fp.addr = "10.0.0.2:443"
	payload, err := json.Marshal(persistedSmartState{
		Name:        "stale",
		Fingerprint: smartNodeFingerprint(fp),
		Score:       90,
		LastSample:  time.Now().Add(-8 * 24 * time.Hour).UnixMilli(),
		SavedAt:     time.Now().Add(-8 * 24 * time.Hour).UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	store.SetSmartState(smartStateKey("persist-test", smartNodeFingerprint(fp), "stale"), payload)

	g := newPersistTestSmart("persist-test", fp)
	if restored := g.loadPersistedStatesFrom(store, []C.Proxy{fp}); restored != 0 {
		t.Fatalf("stale (>7d) state must not restore, got %d", restored)
	}
}

// A network change ages member state, drops service verdicts and
// asks for persisted verdicts of that service to be deleted.

func TestSmartNetworkChangeAgesStateAndDropsVerdicts(t *testing.T) {
	var deleted []string
	restoreHook := deletePersistedVerdictsHook
	deletePersistedVerdictsHook = func(service string) { deleted = append(deleted, service) }
	restoreStore := smartStateStoreFunc
	smartStateStoreFunc = func() smartStateStore { return newMemStateStore() }
	defer func() {
		deletePersistedVerdictsHook = restoreHook
		smartStateStoreFunc = restoreStore
	}()

	now := time.Now()
	p0 := newFakeProxy("n0", 100)
	s := newTestSmartWithProxies(p0)
	s.service = "openai"
	st := &smartPolicyState{score: 100, lastSample: now}
	st.observeFailure(now)
	s.states["n0"] = st
	s.verdicts["n0"] = serviceVerdict{known: true, region: "US", at: now}
	s.sites["example.com"] = &smartSiteRecord{updated: now}

	before := st.effectiveScore(500, now)
	s.OnNetworkChanged()
	after := st.effectiveScore(500, now)

	if len(s.verdicts) != 0 {
		t.Fatalf("verdicts must be dropped on network change, got %v", s.verdicts)
	}
	if len(s.sites) != 0 {
		t.Fatalf("site memory must be cleared on network change, got %v", s.sites)
	}
	if st.inCooldown(now) {
		t.Fatal("failure cooldown must be aged out by a network change")
	}
	if !(after < before) {
		t.Fatalf("aged state must relax toward fallback: before=%v after=%v", before, after)
	}
	if len(deleted) != 1 || deleted[0] != "openai\x00" {
		t.Fatalf("persisted verdicts must be deleted for the service, got %q", deleted)
	}
}

// Exploration must prefer members with no real samples over
// already-sampled near-top members.

func TestSmartExplorePrefersUnsampled(t *testing.T) {
	now := time.Now()
	s := newTestSmart()

	sampled := func(name string, score float64, cooldown bool) {
		st := &smartPolicyState{}
		st.observeLatency(score, now)
		if cooldown {
			st.observeFailure(now)
		}
		s.states[name] = st
	}
	sampled("p0", 50, false)
	sampled("p1", 60, true) // in cooldown: excluded from the pool either way
	// p2 intentionally has no state: no real samples yet.
	sampled("p3", 80, false)

	ranked := []smartCandidate{
		{proxy: newFakeProxy("p0", 50), score: 50, alive: true, hasRealSample: true},
		{proxy: newFakeProxy("p1", 60), score: 60, alive: true, hasRealSample: true},
		{proxy: newFakeProxy("p2", 70), score: 70, alive: true},
		{proxy: newFakeProxy("p3", 80), score: 80, alive: true, hasRealSample: true},
	}
	for i := 0; i < 50; i++ {
		idx, ok := s.exploreCandidateLocked(ranked, nil, now)
		if !ok || idx != 2 {
			t.Fatalf("exploration must pick the unsampled member p2, got idx=%d ok=%v", idx, ok)
		}
	}
}

// Attempts at a 9s trickle must not hold one outage window open forever:
// beyond the window cap the recorded strikes stand.

func TestSmartOutageWindowCapExpires(t *testing.T) {
	names := []string{"w0", "w1", "w2", "w3", "w4"}
	proxies := make([]C.Proxy, 0, len(names))
	for _, name := range names {
		proxies = append(proxies, newFakeProxy(name, 100))
	}
	s := newTestSmartWithProxies(proxies...)
	base := time.Now()
	for i, name := range names {
		s.mu.Lock()
		s.recordFailureLocked(name, base.Add(time.Duration(i)*9*time.Second))
		s.mu.Unlock()
	}
	// The fifth failure lands 36s after the window opened: past the cap the
	// window resets first, so the earlier strikes stand instead of rolling back.
	for _, name := range names {
		if got := s.states[name].failStreak; got != 1 {
			t.Fatalf("%s must keep its recorded strike past the window cap, got %d", name, got)
		}
	}
}

// The persistence TTL follows the member's last activity, not the flush
// time: an idle member expires even though flushes keep rewriting SavedAt,
// and a recently active member survives an old SavedAt.

func TestSmartStatePersistenceTTLUsesActivity(t *testing.T) {
	store := newMemStateStore()
	fp := newFakeProxy("active", 100)
	fp.addr = "10.0.0.3:443"
	payload, err := json.Marshal(persistedSmartState{
		Name:        "active",
		Fingerprint: smartNodeFingerprint(fp),
		Score:       90,
		LastSample:  time.Now().UnixMilli(),
		SavedAt:     time.Now().Add(-8 * 24 * time.Hour).UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	store.SetSmartState(smartStateKey("persist-test", smartNodeFingerprint(fp), "active"), payload)

	g := newPersistTestSmart("persist-test", fp)
	if restored := g.loadPersistedStatesFrom(store, []C.Proxy{fp}); restored != 1 {
		t.Fatalf("recently active member must restore despite old SavedAt, got %d", restored)
	}
}
