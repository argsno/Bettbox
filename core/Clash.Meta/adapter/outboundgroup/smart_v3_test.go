package outboundgroup

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/provider"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type timedFakeProxy struct {
	*fakeProxy
	lastTest time.Time
}

func (p *timedFakeProxy) LastTestTime(string) time.Time {
	return p.lastTest
}

func TestSmartConcurrentNewSiteSharesPolicy(t *testing.T) {
	a := newFakeProxy("A", 100)
	b := newFakeProxy("B", 102)
	c := newFakeProxy("C", 104)
	s := newTestSmartWithProxies(a, b, c)
	meta := &C.Metadata{Host: "burst-new-site.example.com"}

	const workers = 24
	picks := make([]string, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			candidates, _, _, _ := s.selectDialCandidates(meta, false, false)
			if len(candidates) > 0 {
				picks[idx] = candidates[0].Name()
			}
		}(i)
	}
	close(start)
	wg.Wait()

	first := picks[0]
	if first == "" {
		t.Fatalf("expected non-empty pick")
	}
	for i, got := range picks {
		if got != first {
			t.Fatalf("concurrent connections to a new site must share the same policy: pick[0]=%q pick[%d]=%q", first, i, got)
		}
	}
}

func TestSmartHedgeTakeoverMovesSiteImmediatelyAndBlocksStaleReclaim(t *testing.T) {
	origDelay := smartHedgeDelayFn
	smartHedgeDelayFn = func(float64) time.Duration { return 25 * time.Millisecond }
	defer func() { smartHedgeDelayFn = origDelay }()

	slowPrimary := &hangingProxy{fakeProxy: newFakeProxy("Primary", 50), wait: 400 * time.Millisecond}
	backup := newFakeProxy("Backup", 180)
	backup.dialConn = &fakeConn{}
	s := newTestSmartWithProxies(slowPrimary, backup)
	meta := &C.Metadata{Host: "takeover.example.com"}

	// Seed Primary as the site's fast historical choice.
	s.reportLatency("Primary", meta, 45)
	// Simulate an older in-flight connection created on Primary before takeover.
	_, _, _, oldSiteGen := s.selectDialCandidates(meta, false, false)
	stalePrimaryConn := newSmartConn(&fakeConn{readData: []byte("late")}, s, "Primary", meta, time.Now(), 0, oldSiteGen)
	defer stalePrimaryConn.Close()

	// Trigger hedged dial: Primary hangs, Backup wins takeover.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := s.DialContext(ctx, meta)
	if err != nil {
		t.Fatalf("hedged dial failed: %v", err)
	}
	_ = conn.Close()

	// Site must immediately prefer Backup on the very next request without waiting on Primary.
	order := s.orderedCandidates(meta, false)
	if len(order) < 2 || order[0].Name() != "Backup" {
		t.Fatalf("after backup takeover site must immediately route to Backup, got %v", names(order))
	}

	// Even if the stale in-flight Primary connection later receives data with a faster score,
	// it must not reclaim the site from Backup.
	if _, err := stalePrimaryConn.Read(make([]byte, 4)); err != nil {
		t.Fatalf("stale read failed: %v", err)
	}
	orderAfter := s.orderedCandidates(meta, false)
	if orderAfter[0].Name() != "Backup" {
		t.Fatalf("stale in-flight primary must not reclaim site after backup takeover, got %v", names(orderAfter))
	}
}

func TestSmartSlowTransferFirstMegabyteSwitchesSite(t *testing.T) {
	fast := newFakeProxy("Fast", 80)
	alt := newFakeProxy("Alt", 140)
	s := newTestSmartWithProxies(fast, alt)
	site := &C.Metadata{Host: "video.example.com"}
	otherSite := &C.Metadata{Host: "docs.example.org"}

	// Establish site success and a healthy 400ms / 1 MiB baseline on Fast.
	s.reportLatency("Fast", site, 80)
	s.reportTransfer("Fast", site, 400, 0)

	// Single slow transfer (3000ms >= max(400*3, 2000)) must NOT switch yet (steadier exits).
	s.reportTransfer("Fast", site, 3000, 0)
	if got := s.orderedCandidates(site, false)[0].Name(); got != "Fast" {
		t.Fatalf("single slow transfer must not switch site prematurely, got %s", got)
	}

	// Second consecutive slow transfer confirms persistent slowdown -> new connections switch away.
	s.reportTransfer("Fast", site, 3200, 0)
	if got := s.orderedCandidates(site, false)[0].Name(); got != "Alt" {
		t.Fatalf("repeated slow transfers must switch site to Alt, got %s", got)
	}

	// Unrelated site is unaffected and still prefers Fast.
	if got := s.orderedCandidates(otherSite, false)[0].Name(); got != "Fast" {
		t.Fatalf("unrelated site must still prefer Fast, got %s", got)
	}
}

func TestSmartConnTransferSamplingAbandonsOnIdleGap(t *testing.T) {
	s := newTestSmart()
	meta := &C.Metadata{Host: "sse.example.com"}
	fc := &fakeConn{readData: make([]byte, 4096)}
	sc := newSmartConn(fc, s, "A", meta, time.Now(), 0).(*smartConn)
	defer sc.Close()

	if _, err := sc.Read(make([]byte, 1024)); err != nil {
		t.Fatalf("first read failed: %v", err)
	}
	if sc.ReaderReplaceable() {
		t.Fatalf("should still be sampling before 1 MiB")
	}
	// Simulate an application idle gap longer than smartTransferIdleGap (e.g. SSE pause).
	sc.lastReadNano.Store(time.Now().Add(-smartTransferIdleGap - 100*time.Millisecond).UnixNano())
	if _, err := sc.Read(make([]byte, 1024)); err != nil {
		t.Fatalf("second read failed: %v", err)
	}
	if !sc.ReaderReplaceable() {
		t.Fatalf("idle gap must abandon 1 MiB transfer sampling and allow reader bypass")
	}
}

func TestSmartSilentTimeoutTCPAndRevertOnLateResponse(t *testing.T) {
	origTimeout := smartSilentTimeout
	smartSilentTimeout = 40 * time.Millisecond
	defer func() { smartSilentTimeout = origTimeout }()

	t.Run("silent blackhole fails before close and does not double-count on close", func(t *testing.T) {
		s := newTestSmartWithProxies(newFakeProxy("Blackhole", 100))
		meta := &C.Metadata{Host: "silent-tcp.example.com"}
		sc := newSmartConn(&fakeConn{}, s, "Blackhole", meta, time.Now(), 0).(*smartConn)

		if _, err := sc.Write([]byte("GET / HTTP/1.1\r\n\r\n")); err != nil {
			t.Fatalf("write failed: %v", err)
		}
		time.Sleep(80 * time.Millisecond)
		settleArbitrations(t, s)

		s.mu.RLock()
		st := s.states["Blackhole"]
		failuresBeforeClose := 0.0
		if st != nil {
			failuresBeforeClose = st.failures
		}
		s.mu.RUnlock()
		if failuresBeforeClose != 1 {
			t.Fatalf("silent timeout must record failure before close, got failures=%v", failuresBeforeClose)
		}

		// Close later must not add a second strike.
		sc.firstWriteNano.Store(time.Now().Add(-time.Second).UnixNano())
		_ = sc.Close()
		s.mu.RLock()
		failuresAfterClose := s.states["Blackhole"].failures
		s.mu.RUnlock()
		if failuresAfterClose != 1 {
			t.Fatalf("close after silent timeout must not double-count failure, got %v", failuresAfterClose)
		}
	})

	t.Run("late response after silent timeout clears false failure strike", func(t *testing.T) {
		s := newTestSmartWithProxies(newFakeProxy("SlowLLM", 100))
		meta := &C.Metadata{Host: "llm.example.com"}
		sc := newSmartConn(&fakeConn{readData: []byte("late-ok")}, s, "SlowLLM", meta, time.Now(), 0).(*smartConn)
		defer sc.Close()

		if _, err := sc.Write([]byte("prompt")); err != nil {
			t.Fatalf("write failed: %v", err)
		}
		time.Sleep(80 * time.Millisecond)
		settleArbitrations(t, s)
		s.mu.RLock()
		if st := s.states["SlowLLM"]; st == nil || st.failures != 1 {
			s.mu.RUnlock()
			t.Fatalf("expected silent failure before late reply, got %+v", st)
		}
		s.mu.RUnlock()

		// Even if latency > smartSampleCap (so observeLatency is skipped),
		// revertSilentFailure must clear the premature silent strike.
		sc.firstWriteNano.Store(time.Now().Add(-10 * time.Second).UnixNano())
		if _, err := sc.Read(make([]byte, 8)); err != nil {
			t.Fatalf("late read failed: %v", err)
		}
		s.mu.RLock()
		st := s.states["SlowLLM"]
		hit, miss := siteStatusRaw(s.sites[getKey(meta)].proxies, "SlowLLM", time.Now())
		s.mu.RUnlock()
		if st.failures != 0 || st.successes != 1 || !hit || miss {
			t.Fatalf("late response must revert silent failure, count one success, and restore site hit, failures=%v successes=%v hit=%t miss=%t", st.failures, st.successes, hit, miss)
		}
	})
}

func TestSmartSilentTimeoutUDP(t *testing.T) {
	origTimeout := smartSilentTimeout
	smartSilentTimeout = 40 * time.Millisecond
	defer func() { smartSilentTimeout = origTimeout }()

	s := newTestSmartWithProxies(newFakeProxy("UDPSilent", 100))
	meta := &C.Metadata{Host: "silent-udp.example.com"}
	pc := newSmartPacketConn(&fakePacketConn{}, s, "UDPSilent", meta, time.Now(), 0).(*smartPacketConn)

	if _, err := pc.WriteTo([]byte("hello"), nil); err != nil {
		t.Fatalf("WriteTo failed: %v", err)
	}
	time.Sleep(80 * time.Millisecond)
	settleArbitrations(t, s)

	s.mu.RLock()
	st := s.states["UDPSilent"]
	failures := 0.0
	if st != nil {
		failures = st.failures
	}
	s.mu.RUnlock()
	if failures != 1 {
		t.Fatalf("UDP silent relay timeout must record failure before close, got %v", failures)
	}

	pc.firstWriteNano.Store(time.Now().Add(-time.Second).UnixNano())
	_ = pc.Close()
	s.mu.RLock()
	failuresAfter := s.states["UDPSilent"].failures
	s.mu.RUnlock()
	if failuresAfter != 1 {
		t.Fatalf("UDP close after silent timeout must not double-count failure, got %v", failuresAfter)
	}
}

func TestSmartPeriodicHealthCheckSamplesLargePool(t *testing.T) {
	now := time.Now()
	proxies := make([]C.Proxy, 20)
	for i := 0; i < 20; i++ {
		fp := newFakeProxy(fmt.Sprintf("Node-%02d", i), uint16(50+i*5))
		// Nodes 14..19 have the oldest lastTest timestamps (never tested or very old).
		lastTest := now.Add(-time.Duration(i+1) * time.Minute)
		if i >= 14 {
			lastTest = time.Time{} // never tested -> oldest
		}
		proxies[i] = &timedFakeProxy{fakeProxy: fp, lastTest: lastTest}
	}

	hc := provider.NewHealthCheck(proxies, C.DefaultTestURL(), 5000, 300, true, nil)
	pd, err := provider.NewCompatibleProvider("LargeSmart", proxies, hc)
	if err != nil {
		t.Fatalf("NewCompatibleProvider failed: %v", err)
	}
	defer pd.Close()

	s, err := NewSmart(GroupCommonOption{Name: "LargeSmart", URL: C.DefaultTestURL()}, SmartOption{}, proxies[0], []P.ProxyProvider{pd})
	if err != nil {
		t.Fatalf("NewSmart failed: %v", err)
	}
	defer s.Close()

	// Make Node-00..Node-05 the most frequently used members.
	for i := 0; i < 6; i++ {
		for k := 0; k < 10-i; k++ {
			s.reportUsed(fmt.Sprintf("Node-%02d", i))
		}
	}

	batch := s.selectPeriodicHealthCheckBatch(proxies, C.DefaultTestURL())
	if len(batch) != smartHealthCheckSubsetLimit {
		t.Fatalf("expected subset of %d members for 20-member group, got %d", smartHealthCheckSubsetLimit, len(batch))
	}
	got := make(map[string]bool, len(batch))
	for _, p := range batch {
		got[p.Name()] = true
	}
	for i := 0; i < 6; i++ {
		name := fmt.Sprintf("Node-%02d", i)
		if !got[name] {
			t.Fatalf("most-used member %s missing from periodic subset: %v", name, names(batch))
		}
	}
	for i := 14; i < 20; i++ {
		name := fmt.Sprintf("Node-%02d", i)
		if !got[name] {
			t.Fatalf("least-recently-tested member %s missing from periodic subset: %v", name, names(batch))
		}
	}

	// Small pools (<= 12) test every member.
	small := s.selectPeriodicHealthCheckBatch(proxies[:10], C.DefaultTestURL())
	if len(small) != 10 {
		t.Fatalf("small group must test all 10 members, got %d", len(small))
	}
}

func TestAvoidInAutomaticGroups(t *testing.T) {
	ClearAvoidedProxies()
	defer ClearAvoidedProxies()

	t.Run("Smart skips avoided and falls back when all avoided", func(t *testing.T) {
		fast := newFakeProxy("Fast", 40)
		slow := newFakeProxy("Slow", 160)
		s := newTestSmartWithProxies(fast, slow)
		meta := &C.Metadata{Host: "avoid.example.com"}

		if got := s.orderedCandidates(meta, false)[0].Name(); got != "Fast" {
			t.Fatalf("baseline pick = %q, want Fast", got)
		}

		AvoidProxy("Fast")
		order := s.orderedCandidates(meta, false)
		if order[0].Name() != "Slow" || order[1].Name() != "Fast" {
			t.Fatalf("avoided Fast must be tried after healthy Slow, got %v", names(order))
		}
		if got := s.Now(); got != "Slow" {
			t.Fatalf("Now() must skip avoided Fast, got %q", got)
		}
		if !s.Snapshot().Members["Fast"].Avoided {
			t.Fatalf("Snapshot must report Avoided=true for Fast")
		}

		// Manual lock overrides avoidance.
		s.ForceSet("Fast")
		if got := s.orderedCandidates(meta, false)[0].Name(); got != "Fast" {
			t.Fatalf("manual pin must override avoidance, got %q", got)
		}
		s.ForceSet("")

		// When every member is avoided, Smart still falls back to them rather than failing.
		AvoidProxy("Slow")
		if got := s.orderedCandidates(meta, false)[0].Name(); got != "Fast" {
			t.Fatalf("when all members are avoided, best avoided member must serve as fallback, got %q", got)
		}

		ClearAvoidedProxies()
		if got := s.orderedCandidates(meta, false)[0].Name(); got != "Fast" {
			t.Fatalf("clearing avoidance must restore Fast, got %q", got)
		}
	})

	t.Run("URLTest skips avoided and falls back when all avoided", func(t *testing.T) {
		ClearAvoidedProxies()
		fast := newFakeProxy("Fast", 30)
		slow := newFakeProxy("Slow", 150)
		u, err := NewURLTest(GroupCommonOption{Name: "Auto", URL: C.DefaultTestURL()}, URLTestOption{Tolerance: 100}, fast, []P.ProxyProvider{&fakeProvider{proxies: []C.Proxy{fast, slow}}})
		if err != nil {
			t.Fatalf("NewURLTest failed: %v", err)
		}

		if got := u.Now(); got != "Fast" {
			t.Fatalf("baseline URLTest Now() = %q, want Fast", got)
		}
		AvoidProxy("Fast")
		if got := u.Now(); got != "Slow" {
			t.Fatalf("URLTest must skip avoided Fast even within tolerance, got %q", got)
		}
		AvoidProxy("Slow")
		if got := u.Now(); got != "Fast" && got != "Slow" {
			t.Fatalf("URLTest must fall back when all members are avoided, got %q", got)
		}
	})

	t.Run("Fallback skips avoided and falls back when all avoided", func(t *testing.T) {
		ClearAvoidedProxies()
		first := newFakeProxy("First", 30)
		second := newFakeProxy("Second", 80)
		f, err := NewFallback(GroupCommonOption{Name: "FB", URL: C.DefaultTestURL()}, FallbackOption{}, first, []P.ProxyProvider{&fakeProvider{proxies: []C.Proxy{first, second}}})
		if err != nil {
			t.Fatalf("NewFallback failed: %v", err)
		}

		if got := f.Now(); got != "First" {
			t.Fatalf("baseline Fallback Now() = %q, want First", got)
		}
		AvoidProxy("First")
		if got := f.Now(); got != "Second" {
			t.Fatalf("Fallback must skip avoided First, got %q", got)
		}
		AvoidProxy("Second")
		if got := f.Now(); got != "First" {
			t.Fatalf("Fallback must fall back to First when all avoided, got %q", got)
		}
	})

	t.Run("LoadBalance round-robin skips avoided", func(t *testing.T) {
		ClearAvoidedProxies()
		a := newFakeProxy("A", 50)
		b := newFakeProxy("B", 50)
		lb, err := NewLoadBalance(GroupCommonOption{Name: "LB", URL: C.DefaultTestURL()}, LoadBalanceOption{Strategy: "round-robin"}, a, []P.ProxyProvider{&fakeProvider{proxies: []C.Proxy{a, b}}})
		if err != nil {
			t.Fatalf("NewLoadBalance failed: %v", err)
		}
		AvoidProxy("A")
		for i := 0; i < 6; i++ {
			if got := lb.Unwrap(&C.Metadata{Host: "lb.example.com"}, true).Name(); got != "B" {
				t.Fatalf("round-robin must skip avoided A, got %q", got)
			}
		}
	})
}

func TestSmartAIServiceSkipsSilentTimeoutButFailsOnUnansweredClose(t *testing.T) {
	origTimeout := smartSilentTimeout
	smartSilentTimeout = 30 * time.Millisecond
	defer func() { smartSilentTimeout = origTimeout }()

	for _, svc := range []string{"openai", "google-gemini"} {
		t.Run(svc, func(t *testing.T) {
			a := newFakeProxy("US-1", 80)
			b := newFakeProxy("US-2", 120)
			s := newTestSmartWithProxies(a, b)
			s.service = svc
			meta := &C.Metadata{Host: "api.example.com"}
			s.reportLatency("US-1", meta, 80)

			// TCP: waiting past smartSilentTimeout during LLM thinking must NOT fail or rotate the pin.
			sc := newSmartConn(&fakeConn{}, s, "US-1", meta, time.Now(), 0).(*smartConn)
			if _, err := sc.Write([]byte("prompt")); err != nil {
				t.Fatalf("write failed: %v", err)
			}
			time.Sleep(70 * time.Millisecond)

			s.mu.RLock()
			failures := 0.0
			if st := s.states["US-1"]; st != nil {
				failures = st.failures
			}
			s.mu.RUnlock()
			if failures != 0 {
				t.Fatalf("%s must not fail on silent timer while connection stays open, got failures=%v", svc, failures)
			}
			if got := s.orderedCandidates(meta, false)[0].Name(); got != "US-1" {
				t.Fatalf("%s must keep US-1 pinned during LLM thinking, got %q", svc, got)
			}

			// UDP: same behavior during open session.
			pc := newSmartPacketConn(&fakePacketConn{}, s, "US-1", meta, time.Now(), 0).(*smartPacketConn)
			if _, err := pc.WriteTo([]byte("ping"), nil); err != nil {
				t.Fatalf("WriteTo failed: %v", err)
			}
			time.Sleep(70 * time.Millisecond)
			s.mu.RLock()
			failuresUDP := 0.0
			if st := s.states["US-1"]; st != nil {
				failuresUDP = st.failures
			}
			s.mu.RUnlock()
			if failuresUDP != 0 {
				t.Fatalf("%s UDP must not fail on silent timer, got failures=%v", svc, failuresUDP)
			}
			_ = pc.Close()

			// Closing unanswered past smartUnansweredMinWait MUST still record failure.
			sc.firstWriteNano.Store(time.Now().Add(-smartUnansweredMinWait - 10*time.Millisecond).UnixNano())
			_ = sc.Close()
			settleArbitrations(t, s)
			s.mu.RLock()
			failuresAfterClose := s.states["US-1"].failures
			s.mu.RUnlock()
			if failuresAfterClose != 1 {
				t.Fatalf("%s must still fail when closed unanswered, got failures=%v", svc, failuresAfterClose)
			}
		})
	}

	t.Run("youtube keeps silent timeout active", func(t *testing.T) {
		s := newTestSmartWithProxies(newFakeProxy("YT-1", 80))
		s.service = "youtube"
		sc := newSmartConn(&fakeConn{}, s, "YT-1", &C.Metadata{Host: "youtube.com"}, time.Now(), 0).(*smartConn)
		defer sc.Close()
		if _, err := sc.Write([]byte("GET /")); err != nil {
			t.Fatalf("write failed: %v", err)
		}
		time.Sleep(70 * time.Millisecond)
		settleArbitrations(t, s)
		s.mu.RLock()
		st := s.states["YT-1"]
		failures := 0.0
		if st != nil {
			failures = st.failures
		}
		s.mu.RUnlock()
		if failures != 1 {
			t.Fatalf("youtube must keep 3s silent timeout active, got failures=%v", failures)
		}
	})
}

func TestSmartAIServiceSkipsSlowTransferAndAllowsImmediateReaderReplaceable(t *testing.T) {
	for _, svc := range []string{"openai", "google-gemini"} {
		t.Run(svc, func(t *testing.T) {
			a := newFakeProxy("US-1", 80)
			b := newFakeProxy("US-2", 140)
			s := newTestSmartWithProxies(a, b)
			s.service = svc
			meta := &C.Metadata{Host: "chatgpt.com"}

			s.reportLatency("US-1", meta, 80)
			s.reportTransfer("US-1", meta, 400, 0)
			s.reportTransfer("US-1", meta, 9000, 0)
			s.reportTransfer("US-1", meta, 9500, 0)

			if got := s.orderedCandidates(meta, false)[0].Name(); got != "US-1" {
				t.Fatalf("%s must not switch away on slow LLM generation stream, got %q", svc, got)
			}

			sc := newSmartConn(&fakeConn{readData: []byte("tok")}, s, "US-1", meta, time.Now(), 0).(*smartConn)
			defer sc.Close()
			if _, err := sc.Read(make([]byte, 3)); err != nil {
				t.Fatalf("read failed: %v", err)
			}
			if !sc.ReaderReplaceable() {
				t.Fatalf("%s smartConn should become reader-replaceable immediately after first byte", svc)
			}
		})
	}

	t.Run("youtube switches on repeated slow 1 MiB transfers", func(t *testing.T) {
		a := newFakeProxy("YT-Slow", 80)
		b := newFakeProxy("YT-Alt", 140)
		s := newTestSmartWithProxies(a, b)
		s.service = "youtube"
		meta := &C.Metadata{Host: "googlevideo.com"}

		s.reportLatency("YT-Slow", meta, 80)
		s.reportTransfer("YT-Slow", meta, 300, 0)
		s.reportTransfer("YT-Slow", meta, 3500, 0)
		s.reportTransfer("YT-Slow", meta, 3800, 0)

		if got := s.orderedCandidates(meta, false)[0].Name(); got != "YT-Alt" {
			t.Fatalf("youtube must switch away after repeated slow transfers, got %q", got)
		}
	})
}

func TestSmartServiceProbeRanksAvoidedMembersLast(t *testing.T) {
	ClearAvoidedProxies()
	defer ClearAvoidedProxies()

	// 5 very fast avoided nodes + 10 slower non-avoided nodes (total 15 > serviceProbeBatch 12).
	var proxies []C.Proxy
	for i := 0; i < 5; i++ {
		name := fmt.Sprintf("Avoided-%02d", i)
		proxies = append(proxies, newFakeProxy(name, uint16(20+i)))
		AvoidProxy(name)
	}
	for i := 0; i < 10; i++ {
		proxies = append(proxies, newFakeProxy(fmt.Sprintf("Usable-%02d", i), uint16(120+i*5)))
	}

	s := newTestSmartWithProxies(proxies...)
	s.service = "openai"
	s.mu.Lock()
	selected, _ := s.selectServiceProbeMembersLocked(s.Proxies(), time.Now())
	s.mu.Unlock()

	if len(selected) != serviceProbeBatch {
		t.Fatalf("expected %d probe targets, got %d", serviceProbeBatch, len(selected))
	}
	// First 10 slots must all go to non-avoided candidates; remaining 2 slots backfill avoided ones.
	for i := 0; i < 10; i++ {
		if IsProxyAvoided(selected[i].Name()) {
			t.Fatalf("non-avoided candidate must precede avoided member at slot %d: %v", i, names(selected))
		}
	}
	for i := 10; i < 12; i++ {
		if !IsProxyAvoided(selected[i].Name()) {
			t.Fatalf("expected avoided member backfill at slot %d: %v", i, names(selected))
		}
	}
}
