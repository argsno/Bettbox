package outboundgroup

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

func approxEq(a, b, eps float64) bool {
	return math.Abs(a-b) <= eps
}

func TestSmartUncorroboratedFailureHeldUntilArbitration(t *testing.T) {
	blockSmartProbes(t)
	meta := &C.Metadata{Host: "held.example.com"}

	t.Run("held then booked by witness", func(t *testing.T) {
		a := newFakeProxy("A", 100)
		b := newFakeProxy("B", 200)
		s := newTestSmartWithProxies(a, b)

		s.reportFailure("A", meta, 3*time.Second, false)
		s.mu.RLock()
		arb := s.arb
		pending := s.pending[smartFailureKey{name: "A", siteKey: getKey(meta)}]
		st := s.states["A"]
		s.mu.RUnlock()
		if arb == nil || arb.suspect != "A" || arb.witness == "" {
			t.Fatalf("uncorroborated failure must start arbitration with a witness, got %+v", arb)
		}
		if pending == nil || pending.count != 1 {
			t.Fatalf("uncorroborated failure must be held, got %+v", pending)
		}
		if st != nil && st.failures != 0 {
			t.Fatalf("held failure must not penalize the node yet, got %+v", st)
		}
		if record := s.sites[getKey(meta)]; record != nil && record.proxies["A"] != nil && !record.proxies["A"].lastFailure.IsZero() {
			t.Fatalf("held failure must not mark the site missed")
		}

		s.finishArbitration(arb.token, arb.epoch, false, true)
		s.mu.RLock()
		st = s.states["A"]
		pendingLeft := len(s.pending)
		arbLeft := s.arb
		record := s.sites[getKey(meta)]
		s.mu.RUnlock()
		if st == nil || st.failures != 1 {
			t.Fatalf("passing witness must book the held failure, got %+v", st)
		}
		if pendingLeft != 0 || arbLeft != nil {
			t.Fatalf("after booking, pending=%d arb=%+v", pendingLeft, arbLeft)
		}
		if record == nil || record.proxies["A"] == nil || record.proxies["A"].lastFailure.IsZero() {
			t.Fatalf("booked failure must mark the site missed")
		}
	})

	t.Run("both probes fail drops pending and records failed witness", func(t *testing.T) {
		a := newFakeProxy("A", 100)
		b := newFakeProxy("B", 200)
		c := newFakeProxy("C", 300)
		s := newTestSmartWithProxies(a, b, c)
		s.reportFailure("A", meta, 3*time.Second, false)
		s.mu.RLock()
		arb := s.arb
		s.mu.RUnlock()
		if arb == nil || arb.witness == "" {
			t.Fatalf("expected witness arbitration")
		}
		witness := arb.witness
		s.finishArbitration(arb.token, arb.epoch, false, false)
		s.mu.RLock()
		st := s.states["A"]
		left := len(s.pending)
		_, failed := s.failedWitnesses[witness]
		record := s.sites[getKey(meta)]
		s.mu.RUnlock()
		if st != nil && st.failures != 0 {
			t.Fatalf("dropped pending must not penalize the node, got %+v", st)
		}
		if left != 0 || !failed {
			t.Fatalf("expected pending dropped and witness %q marked failed, left=%d failed=%t", witness, left, failed)
		}
		if record != nil && record.proxies["A"] != nil && !record.proxies["A"].lastFailure.IsZero() {
			t.Fatalf("dropped pending must not mark the site missed")
		}

		// Next arbitration must skip the failed witness.
		s.reportFailure("A", meta, 3*time.Second, false)
		s.mu.RLock()
		next := s.arb
		s.mu.RUnlock()
		if next == nil || next.witness == witness {
			t.Fatalf("failed witness %q must be skipped, got %+v", witness, next)
		}
	})

	t.Run("corroborated failure books immediately", func(t *testing.T) {
		a := newFakeProxy("A", 100)
		b := newFakeProxy("B", 200)
		s := newTestSmartWithProxies(a, b)
		s.reportFailure("A", meta, 500*time.Millisecond, true)
		s.mu.RLock()
		st := s.states["A"]
		arb := s.arb
		left := len(s.pending)
		s.mu.RUnlock()
		if st == nil || st.failures != 1 || arb != nil || left != 0 {
			t.Fatalf("corroborated failure must book immediately, st=%+v arb=%+v pending=%d", st, arb, left)
		}
	})

	t.Run("grace suppresses holding", func(t *testing.T) {
		s := newTestSmartWithProxies(newFakeProxy("A", 100), newFakeProxy("B", 200))
		s.graceUntil = time.Now().Add(time.Minute)
		s.reportFailure("A", meta, time.Second, false)
		s.mu.RLock()
		st := s.states["A"]
		left := len(s.pending)
		arb := s.arb
		s.mu.RUnlock()
		if (st != nil && st.failures != 0) || left != 0 || arb != nil {
			t.Fatalf("grace must suppress failure handling, st=%+v pending=%d arb=%+v", st, left, arb)
		}
	})

	t.Run("network change clears pending and ignores stale result", func(t *testing.T) {
		s := newTestSmartWithProxies(newFakeProxy("A", 100), newFakeProxy("B", 200))
		s.reportFailure("A", meta, time.Second, false)
		s.mu.RLock()
		arb := s.arb
		s.mu.RUnlock()
		if arb == nil {
			t.Fatal("expected arbitration")
		}
		s.OnNetworkChanged()
		s.mu.RLock()
		left := len(s.pending)
		cur := s.arb
		_, failed := s.failedWitnesses[arb.witness]
		s.mu.RUnlock()
		if left != 0 || cur != nil || failed {
			t.Fatalf("network change must clear pending/arb/failedWitnesses, left=%d arb=%+v failed=%t", left, cur, failed)
		}
		s.finishArbitration(arb.token, arb.epoch, true, false)
		s.mu.RLock()
		st := s.states["A"]
		s.mu.RUnlock()
		if st != nil && st.failures != 0 {
			t.Fatalf("stale arbitration result must be ignored, got %+v", st)
		}
	})
}

func TestSmartFailurePenaltySuccessOffset(t *testing.T) {
	now := time.Now()
	st := &smartPolicyState{}
	st.observeFailure(now, 3000)
	if got := st.failurePenalty(now); !approxEq(got, 3000, 1e-6) {
		t.Fatalf("first failure penalty = %v, want 3000", got)
	}
	if got := st.penalty(now); got < 3000 {
		t.Fatalf("failure penalty must be part of total penalty, got %v", got)
	}
	if !st.penalized(now) {
		t.Fatal("a 3000ms failure penalty must be visible")
	}

	st.observeSuccess(now)
	if got := st.failurePenalty(now); !approxEq(got, 1500, 1e-6) {
		t.Fatalf("one success must halve F/(S+1), got %v", got)
	}
	st.observeSuccess(now)
	if got := st.failurePenalty(now); !approxEq(got, 1000, 1e-6) {
		t.Fatalf("two successes must yield F/3, got %v", got)
	}

	st.observeFailure(now, 600)
	st.observeFailure(now, 600)
	// T_fail: 3000 -> 2700 -> 2437.5; F=3, S=2 => 3/3 * 2437.5
	if got := st.failurePenalty(now); !approxEq(got, 2437.5, 1e-6) {
		t.Fatalf("EWMA failure penalty = %v, want 2437.5", got)
	}

	later := now.Add(smartFailHalfLife)
	// Both counts halve; the denominator is S+1, so the ratio does not simply halve.
	wantLater := (3 * 0.5) / (2*0.5 + 1) * 2437.5
	if got := st.failurePenalty(later); !approxEq(got, wantLater, 1e-6) {
		t.Fatalf("half-life decay = %v, want %v", got, wantLater)
	}

	floor := &smartPolicyState{}
	floor.observeFailure(now, 10)
	if floor.failureCostMs != smartFailCostMinMs {
		t.Fatalf("fast failure cost = %v, want floor %v", floor.failureCostMs, smartFailCostMinMs)
	}
	if got := floor.failurePenalty(now); !approxEq(got, smartFailCostMinMs, 1e-6) {
		t.Fatalf("floor penalty = %v", got)
	}
	floor.observeSuccess(now)
	floor.observeSuccess(now)
	if floor.penalized(now) {
		t.Fatalf("penalty %v after successes must not remain visible", floor.failurePenalty(now))
	}

	ceiling := &smartPolicyState{}
	ceiling.observeFailure(now, 10000)
	if ceiling.failureCostMs != smartFailCostMaxMs {
		t.Fatalf("slow failure cost = %v, want cap %v", ceiling.failureCostMs, smartFailCostMaxMs)
	}
	for i := 0; i < 20; i++ {
		ceiling.observeFailure(now, 10000)
	}
	if got := ceiling.failurePenalty(now); !approxEq(got, smartFailPenaltyMaxMs, 1e-6) {
		t.Fatalf("penalty cap = %v, want %v", got, smartFailPenaltyMaxMs)
	}

	// Successful latency samples must offset failures even when the latency
	// itself is too high to enter the EWMA score.
	s := newTestSmartWithProxies(newFakeProxy("A", 100))
	meta := &C.Metadata{Host: "offset.example.com"}
	s.mu.Lock()
	s.stateOf("A").observeFailure(time.Now(), 600)
	s.mu.Unlock()
	before := func() float64 {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.states["A"].failurePenalty(time.Now())
	}()
	s.reportLatencyWithGen("A", meta, smartSampleCap+100, 0, false)
	after := func() float64 {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.states["A"].failurePenalty(time.Now())
	}()
	if after >= before {
		t.Fatalf("a real response above the latency cap must still count as a success: %v -> %v", before, after)
	}
}

func TestSmartSiteSticksDespiteFasterProbe(t *testing.T) {
	a := newFakeProxy("A", 100)
	b := newFakeProxy("B", 10)
	s := newTestSmartWithProxies(a, b)
	meta := &C.Metadata{Host: "sticky.example.com"}
	other := &C.Metadata{Host: "other-site.test"}

	s.reportLatency("A", meta, 100)
	if got := s.orderedCandidates(meta, false); len(got) == 0 || got[0].Name() != "A" {
		t.Fatalf("site must stick to A even though B is much faster, got %v", names(got))
	}
	if got := s.orderedCandidates(other, false); len(got) == 0 || got[0].Name() != "B" {
		t.Fatalf("other site must still pick the globally faster B, got %v", names(got))
	}

	// Once A fails for this site, B takes over and becomes the new sticky pick.
	s.reportFailure("A", meta, time.Second, true)
	if got := s.orderedCandidates(meta, false); len(got) == 0 || got[0].Name() != "B" {
		t.Fatalf("site miss must move the site off A, got %v", names(got))
	}

	// A later success on B keeps B sticky even if A produces a faster sample.
	s.reportLatency("B", meta, 120)
	s.reportLatency("A", meta, 15)
	if got := s.orderedCandidates(meta, false); len(got) == 0 || got[0].Name() != "B" {
		t.Fatalf("new sticky site member must stay, got %v", names(got))
	}
}

func TestSmartStickySiteEligibility(t *testing.T) {
	a := newFakeProxy("A", 100)
	b := newFakeProxy("B", 20)
	s := newTestSmartWithProxies(a, b)
	meta := &C.Metadata{Host: "avoid.example.com"}
	s.reportLatency("A", meta, 100)
	AvoidProxy("A")
	defer UnavoidProxy("A")
	if got := s.orderedCandidates(meta, false); len(got) == 0 || got[0].Name() != "B" {
		t.Fatalf("avoided sticky member must yield to B, got %v", names(got))
	}
}

func TestSmartSiteSRTTRankingAndFallback(t *testing.T) {
	a := newFakeProxy("A", 100)
	b := newFakeProxy("B", 300)
	s := newTestSmartWithProxies(a, b)
	meta := &C.Metadata{Host: "srtt.example.com"}
	now := time.Now()

	s.reportLatency("A", meta, 300)
	s.reportLatency("A", meta, 200)
	s.mu.RLock()
	entry := s.sites[getKey(meta)].proxies["A"]
	gotSRTT, gotVar := entry.srttMs, entry.rttvarMs
	s.mu.RUnlock()
	if !approxEq(gotSRTT, 287.5, 1e-6) || !approxEq(gotVar, 137.5, 1e-6) {
		t.Fatalf("site SRTT = %v/%v, want 287.5/137.5", gotSRTT, gotVar)
	}
	// Samples above the latency cap must not enter the per-site RTT.
	s.reportLatency("A", meta, smartSampleCap+100)
	s.mu.RLock()
	if got := s.sites[getKey(meta)].proxies["A"].srttMs; got != gotSRTT {
		s.mu.RUnlock()
		t.Fatalf("oversized sample changed site SRTT: %v -> %v", gotSRTT, got)
	}
	s.mu.RUnlock()

	// All members have a fresh site miss: choose by per-site SRTT, not global score.
	s.mu.Lock()
	s.sites[getKey(meta)] = &smartSiteRecord{
		updated: now,
		proxies: map[string]*smartSiteEntry{
			"A": {lastFailure: now, srttMs: 500, rttvarMs: 100, srttAt: now},
			"B": {lastFailure: now, srttMs: 30, rttvarMs: 10, srttAt: now},
		},
	}
	s.invalidateRankCacheLocked()
	s.mu.Unlock()
	if got := s.orderedCandidates(meta, false); len(got) == 0 || got[0].Name() != "B" {
		t.Fatalf("all-miss site must pick lowest per-site SRTT B, got %v", names(got))
	}

	// Expired SRTT falls back to the normal ranking (A is globally faster).
	s.mu.Lock()
	stale := now.Add(-smartSiteMemoryTTL - time.Minute)
	for _, e := range s.sites[getKey(meta)].proxies {
		e.srttAt = stale
	}
	s.invalidateRankCacheLocked()
	s.mu.Unlock()
	if got := s.orderedCandidates(meta, false); len(got) == 0 || got[0].Name() != "A" {
		t.Fatalf("expired SRTT must fall back to global order A, got %v", names(got))
	}
}

func TestSmartFailureStatePersistenceMigration(t *testing.T) {
	store := newMemStateStore()
	fp := newFakeProxy("persisted", 100)
	fp.addr = "10.0.0.9:443"
	lastFail := time.Now().Add(-time.Hour)
	payload, err := json.Marshal(persistedSmartState{
		Name:        "persisted",
		Fingerprint: smartNodeFingerprint(fp),
		FailStreak:  3,
		LastFail:    lastFail.UnixMilli(),
		SavedAt:     time.Now().UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	store.SetSmartState(smartStateKey("migrate-test", smartNodeFingerprint(fp), "persisted"), payload)

	g := newPersistTestSmart("migrate-test", fp)
	if restored := g.loadPersistedStatesFrom(store, []C.Proxy{fp}); restored != 1 {
		t.Fatalf("expected migrated state restored, got %d", restored)
	}
	st := g.states["persisted"]
	if st == nil || st.failures != 3 || st.failureCostMs != smartFailCostMinMs || st.failCountedAt.UnixMilli() != lastFail.UnixMilli() {
		t.Fatalf("migrated failure state = %+v", st)
	}

	// New fields round-trip.
	g.mu.Lock()
	st.successes = 2
	st.failures = 4
	st.failCountedAt = time.Now()
	st.failureCostMs = 300
	g.mu.Unlock()
	g.persistStatesNow(store)

	fp2 := newFakeProxy("persisted", 100)
	fp2.addr = "10.0.0.9:443"
	g2 := newPersistTestSmart("migrate-test", fp2)
	if restored := g2.loadPersistedStatesFrom(store, []C.Proxy{fp2}); restored != 1 {
		t.Fatalf("expected state restored, got %d", restored)
	}
	st2 := g2.states["persisted"]
	if st2 == nil || !approxEq(st2.successes, 2, 1e-6) || !approxEq(st2.failures, 4, 1e-6) || !approxEq(st2.failureCostMs, 300, 1e-6) {
		t.Fatalf("persisted failure fields = %+v, want successes=2 failures=4 tFail=300", st2)
	}
}

func TestSmartStickyEligibilityFollowsDeadAndUnverifiedMembers(t *testing.T) {
	meta := &C.Metadata{Host: "dead-sticky.example.com"}
	a := newFakeProxy("A", 100)
	b := newFakeProxy("B", 200)
	s := newTestSmartWithProxies(a, b)
	s.reportLatency("A", meta, 100)

	// A dies; healthCheck clears its sticky slot, and B's next success takes it.
	a.alive = false
	s.healthCheck()
	s.reportLatency("B", meta, 200)
	a.alive = true
	if got := s.orderedCandidates(meta, false); len(got) == 0 || got[0].Name() != "B" {
		t.Fatalf("a recovered dead member must not reclaim the site, got %v", names(got))
	}

	// A service group prefers a verified member over an unverified sticky one.
	svcMeta := &C.Metadata{Host: "verified-sticky.example.com"}
	sa := newFakeProxy("A", 100)
	sb := newFakeProxy("B", 110)
	svc := newTestSmartWithProxies(sa, sb)
	svc.service = "openai"
	svc.lastProbe = time.Now()
	svc.reportLatency("A", svcMeta, 100)
	svc.verdicts["B"] = serviceVerdict{known: true, at: time.Now()}
	svc.reportLatency("B", svcMeta, 110)
	svc.mu.RLock()
	sticky := svc.sites["openai"].sticky
	svc.mu.RUnlock()
	if sticky != "B" {
		t.Fatalf("a verified success must take sticky from an unverified member, got %q", sticky)
	}
}

func TestSmartArbitrationBoundsAndWitnessFallback(t *testing.T) {
	blockSmartProbes(t)
	meta := &C.Metadata{Host: "bounds.example.com"}

	t.Run("count cap and TTL", func(t *testing.T) {
		s := newTestSmartWithProxies(newFakeProxy("A", 100), newFakeProxy("B", 200))
		for i := 0; i < smartHeldFailureCountCap+3; i++ {
			s.reportFailure("A", meta, time.Second, false)
		}
		s.mu.RLock()
		held := s.pending[smartFailureKey{name: "A", siteKey: getKey(meta)}]
		s.mu.RUnlock()
		if held == nil || held.count != smartHeldFailureCountCap {
			t.Fatalf("held failure count = %+v, want cap %d", held, smartHeldFailureCountCap)
		}
		s.mu.Lock()
		held.firstAt = time.Now().Add(-smartHeldFailureTTL - time.Second)
		s.mu.Unlock()
		other := &C.Metadata{Host: "other-bounds.test"}
		s.reportFailure("A", other, time.Second, false)
		s.mu.RLock()
		_, oldExists := s.pending[smartFailureKey{name: "A", siteKey: getKey(meta)}]
		newHeld := s.pending[smartFailureKey{name: "A", siteKey: getKey(other)}]
		s.mu.RUnlock()
		if oldExists || newHeld == nil {
			t.Fatalf("stale held failure must be pruned by firstAt TTL, oldExists=%t new=%+v", oldExists, newHeld)
		}
	})

	t.Run("no witness probes suspect alone", func(t *testing.T) {
		s := newTestSmartWithProxies(newFakeProxy("A", 100))
		s.reportFailure("A", meta, time.Second, false)
		s.mu.RLock()
		arb := s.arb
		s.mu.RUnlock()
		if arb == nil || arb.witness != "" || arb.suspect != "A" {
			t.Fatalf("a single-member group must probe the suspect alone, got %+v", arb)
		}
		s.finishArbitration(arb.token, arb.epoch, true, false)
		s.mu.RLock()
		st := s.states["A"]
		s.mu.RUnlock()
		if st == nil || st.failures != 1 {
			t.Fatalf("passing suspect probe must book the held failure, got %+v", st)
		}

		s2 := newTestSmartWithProxies(newFakeProxy("A", 100))
		s2.reportFailure("A", meta, time.Second, false)
		s2.mu.RLock()
		arb2 := s2.arb
		s2.mu.RUnlock()
		s2.finishArbitration(arb2.token, arb2.epoch, false, false)
		s2.mu.RLock()
		left := len(s2.pending)
		s2.mu.RUnlock()
		if left != 0 {
			t.Fatalf("failed suspect-only probe must drop pending, left=%d", left)
		}
	})

	t.Run("close discards pending and stale result", func(t *testing.T) {
		restore := smartStateStoreFunc
		smartStateStoreFunc = func() smartStateStore { return newMemStateStore() }
		defer func() { smartStateStoreFunc = restore }()

		s := newTestSmartWithProxies(newFakeProxy("A", 100), newFakeProxy("B", 200))
		s.reportFailure("A", meta, time.Second, false)
		s.mu.RLock()
		arb := s.arb
		s.mu.RUnlock()
		if arb == nil {
			t.Fatal("expected arbitration")
		}
		if err := s.Close(); err != nil {
			t.Fatalf("close failed: %v", err)
		}
		s.mu.RLock()
		pending := len(s.pending)
		cur := s.arb
		witnesses := len(s.failedWitnesses)
		s.mu.RUnlock()
		if pending != 0 || cur != nil || witnesses != 0 {
			t.Fatalf("Close must clear pending/arb/witnesses, pending=%d arb=%+v witnesses=%d", pending, cur, witnesses)
		}
		s.finishArbitration(arb.token, arb.epoch, true, false)
		s.mu.RLock()
		st := s.states["A"]
		s.mu.RUnlock()
		if st != nil && st.failures != 0 {
			t.Fatalf("stale result after Close must be ignored, got %+v", st)
		}
	})
}

func TestSmartSilentRetractionTracksOnlySilentFailures(t *testing.T) {
	meta := &C.Metadata{Host: "retract.example.com"}

	s := newTestSmartWithProxies(newFakeProxy("A", 100))
	s.reportFailure("A", meta, time.Second, true)
	s.mu.RLock()
	st := s.states["A"]
	s.mu.RUnlock()
	if st == nil || !approxEq(st.failures, 1, 1e-6) || st.silentFailures != 0 {
		t.Fatalf("non-silent failure must not be retractable, got %+v", st)
	}
	s.revertSilentFailure("A", meta)
	s.mu.RLock()
	st = s.states["A"]
	s.mu.RUnlock()
	if !approxEq(st.failures, 1, 1e-6) {
		t.Fatalf("late response must not erase a dial failure, got %+v", st)
	}

	s.reportFailureTracked("A", meta, time.Second, true, true)
	s.mu.RLock()
	st = s.states["A"]
	s.mu.RUnlock()
	if !approxEq(st.failures, 2, 1e-6) || !approxEq(st.silentFailures, 1, 1e-6) {
		t.Fatalf("silent failure must carry a retractable mark, got %+v", st)
	}
	s.revertSilentFailure("A", meta)
	s.mu.RLock()
	st = s.states["A"]
	s.mu.RUnlock()
	if !approxEq(st.failures, 1, 1e-6) || !approxEq(st.silentFailures, 0, 1e-6) {
		t.Fatalf("late response must retract exactly one silent failure, got %+v", st)
	}
}

func TestSmartSiteSRTTPruneImportAndServicePick(t *testing.T) {
	meta := &C.Metadata{Host: "srtt-extra.example.com"}
	now := time.Now()

	t.Run("prune keeps fresh SRTT-only entries then expires", func(t *testing.T) {
		s := newTestSmart()
		s.sites[getKey(meta)] = &smartSiteRecord{
			updated: now,
			proxies: map[string]*smartSiteEntry{"A": {srttMs: 10, srttAt: now}},
		}
		s.pruneSites(now.Add(smartSiteMemoryTTL - time.Second))
		if len(s.sites) != 1 {
			t.Fatal("fresh SRTT must keep the site entry")
		}
		s.pruneSites(now.Add(smartSiteMemoryTTL + time.Second))
		if len(s.sites) != 0 {
			t.Fatal("expired SRTT-only site entry must be pruned")
		}
	})

	t.Run("import copies sticky and SRTT", func(t *testing.T) {
		prev := newTestSmartWithProxies(newFakeProxy("A", 100), newFakeProxy("B", 200))
		prev.reportLatency("A", meta, 120)
		cur := newTestSmartWithProxies(newFakeProxy("A", 100), newFakeProxy("B", 200))
		cur.ImportStateFrom(prev)
		cur.mu.RLock()
		rec := cur.sites[getKey(meta)]
		cur.mu.RUnlock()
		if rec == nil || rec.sticky != "A" || rec.proxies["A"] == nil || rec.proxies["A"].srttMs != 120 {
			t.Fatalf("import must copy sticky and per-site SRTT, got %+v", rec)
		}
	})

	t.Run("servicePick falls back to lowest per-site SRTT", func(t *testing.T) {
		a := newFakeProxy("A", 100)
		b := newFakeProxy("B", 300)
		s := newTestSmartWithProxies(a, b)
		s.service = "openai"
		s.lastProbe = now
		s.sites["openai"] = &smartSiteRecord{
			updated: now,
			proxies: map[string]*smartSiteEntry{
				"A": {lastFailure: now, srttMs: 500, rttvarMs: 100, srttAt: now},
				"B": {lastFailure: now, srttMs: 30, rttvarMs: 10, srttAt: now},
			},
		}
		pick := s.servicePick([]C.Proxy{a, b}, now)
		if pick == nil || pick.proxy.Name() != "B" {
			t.Fatalf("servicePick all-miss fallback must choose lowest per-site SRTT B, got %+v", pick)
		}
	})
}
