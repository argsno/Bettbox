package outboundgroup

import (
	"context"
	"math"
	"strings"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

type smartFailureKey struct {
	name    string
	siteKey string
}

type smartHeldFailure struct {
	count       int
	silentCount int
	elapsedSum  time.Duration
	firstAt     time.Time
	lastAt      time.Time
}

type smartHeldCover struct {
	count  int
	silent int
}

type smartArbitration struct {
	token   uint64
	epoch   uint64
	started time.Time
	suspect string
	witness string
	covered map[smartFailureKey]smartHeldCover
	probe   smartProbeFunc
}

// failureCorroborated reports whether another proxied response through this
// group succeeded since seqBefore, or the dial itself got an explicit RST.
func (s *Smart) failureCorroborated(seqBefore uint64, err error) bool {
	if s.successSeq.Load() > seqBefore {
		return true
	}
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "connection refused")
}

func (s *Smart) pruneHeldFailuresLocked(now time.Time) {
	for key, held := range s.pending {
		if held == nil || held.count <= 0 || now.Sub(held.firstAt) >= smartHeldFailureTTL {
			delete(s.pending, key)
		}
	}
}

func (s *Smart) holdFailureLocked(name, siteKey string, now time.Time, elapsed time.Duration, retractable bool) {
	if s.pending == nil {
		s.pending = make(map[smartFailureKey]*smartHeldFailure)
	}
	s.pruneHeldFailuresLocked(now)
	key := smartFailureKey{name: name, siteKey: siteKey}
	held, ok := s.pending[key]
	if !ok {
		if len(s.pending) >= smartHeldFailureMaxEntries {
			s.evictOldestHeldFailureLocked()
		}
		held = &smartHeldFailure{firstAt: now}
		s.pending[key] = held
	}
	if held.count == 0 {
		held.firstAt = now
	}
	if held.count < smartHeldFailureCountCap {
		held.count++
		if retractable {
			held.silentCount++
		}
		if elapsed < 0 {
			elapsed = 0
		}
		if max := time.Duration(smartFailCostMaxMs) * time.Millisecond; elapsed > max {
			elapsed = max
		}
		held.elapsedSum += elapsed
	}
	held.lastAt = now
}

func (s *Smart) evictOldestHeldFailureLocked() {
	oldestKey := smartFailureKey{}
	var oldest time.Time
	found := false
	for key, held := range s.pending {
		if held == nil {
			delete(s.pending, key)
			continue
		}
		if !found || held.lastAt.Before(oldest) {
			oldestKey, oldest, found = key, held.lastAt, true
		}
	}
	if found {
		delete(s.pending, oldestKey)
	}
}

// releaseHeldFailureLocked removes take units from a held entry and returns
// their summed elapsed cost.
func (s *Smart) releaseHeldFailureLocked(key smartFailureKey, held *smartHeldFailure, take int) time.Duration {
	if held == nil || take <= 0 || held.count <= 0 {
		return 0
	}
	if take > held.count {
		take = held.count
	}
	avg := held.elapsedSum / time.Duration(held.count)
	held.count -= take
	held.elapsedSum -= avg * time.Duration(take)
	if held.count <= 0 {
		delete(s.pending, key)
	}
	return avg * time.Duration(take)
}

// retractSilentFailureLocked removes one held or booked unit that originated
// from a silent timeout; other failure sources are never retracted here.
func (s *Smart) retractSilentFailureLocked(name, siteKey string, now time.Time) bool {
	key := smartFailureKey{name: name, siteKey: siteKey}
	if held := s.pending[key]; held != nil && held.count > 0 && held.silentCount > 0 {
		elapsed := s.releaseHeldFailureLocked(key, held, 1)
		if held.silentCount > 0 {
			held.silentCount--
		}
		_ = elapsed
		return true
	}
	if st := s.states[name]; st != nil && st.failures > 0 && st.silentFailures > 0 {
		st.decayFailCounts(now)
		if st.failures > 0 && st.silentFailures > 0 {
			st.failures = math.Max(0, st.failures-1)
			st.silentFailures = math.Max(0, st.silentFailures-1)
			st.failCountedAt = now
			s.markStateDirtyLocked()
			return true
		}
	}
	return false
}

func (s *Smart) bookFailureLocked(name, siteKey string, now time.Time, count int, elapsedSum time.Duration, retractable int) {
	if count <= 0 || name == "" {
		return
	}
	st := s.stateOf(name)
	st.observeFailures(now, count, elapsedSum)
	if retractable > 0 {
		if retractable > count {
			retractable = count
		}
		st.silentFailures += float64(retractable)
	}
	if siteKey != "" {
		s.rememberSiteByKey(siteKey, name, false, now)
		s.clearPendingPickLocked(siteKey, name)
	}
	s.markStateDirtyLocked()
}

func (s *Smart) startArbitrationLocked(suspect string, proxies []C.Proxy, now time.Time) *smartArbitration {
	s.pruneHeldFailuresLocked(now)
	if len(s.pending) == 0 {
		return nil
	}
	if suspect == "" {
		var oldest time.Time
		for key, held := range s.pending {
			if held == nil || held.count <= 0 {
				continue
			}
			if suspect == "" || held.firstAt.Before(oldest) {
				suspect, oldest = key.name, held.firstAt
			}
		}
	}
	if suspect == "" {
		return nil
	}
	covered := make(map[smartFailureKey]smartHeldCover, len(s.pending))
	for key, held := range s.pending {
		if held == nil || held.count <= 0 {
			continue
		}
		covered[key] = smartHeldCover{count: held.count, silent: held.silentCount}
	}
	if len(covered) == 0 {
		return nil
	}
	s.arbSeq++
	arb := &smartArbitration{
		token:   s.arbSeq,
		epoch:   s.arbEpoch,
		started: now,
		suspect: suspect,
		witness: s.pickWitnessLocked(proxies, suspect, now),
		covered: covered,
		probe:   smartProbeMemberFunc,
	}
	s.arb = arb
	return arb
}

func (s *Smart) pickWitnessLocked(proxies []C.Proxy, suspect string, now time.Time) string {
	bestName := ""
	bestPending := true
	bestAvoided := true
	bestScore := 0.0
	for _, proxy := range proxies {
		if proxy == nil {
			continue
		}
		name := proxy.Name()
		if name == suspect {
			continue
		}
		if _, failed := s.failedWitnesses[name]; failed {
			continue
		}
		if !proxy.AliveForTestUrl(s.testUrl) || s.serviceUnusableLocked(name, now) {
			continue
		}
		hasPending := false
		for key, held := range s.pending {
			if key.name == name && held != nil && held.count > 0 {
				hasPending = true
				break
			}
		}
		avoided := IsProxyAvoided(name)
		score := s.scoreOf(proxy, s.states[name], now)
		better := bestName == ""
		if !better {
			if bestPending != hasPending {
				better = !hasPending
			} else if bestAvoided != avoided {
				better = !avoided
			} else {
				better = score < bestScore
			}
		}
		if better {
			bestName, bestPending, bestAvoided, bestScore = name, hasPending, avoided, score
		}
	}
	return bestName
}

func (s *Smart) arbitrationProbeTimeout() time.Duration {
	if s.GroupBase != nil && s.testTimeout > 0 {
		return time.Duration(s.testTimeout) * time.Millisecond
	}
	return smartArbitrationMinTimeout
}

func (s *Smart) runArbitration(arb smartArbitration) {
	var proxies []C.Proxy
	if s.GroupBase != nil {
		proxies = s.GetProxies(false)
	}
	find := func(name string) C.Proxy {
		for _, proxy := range proxies {
			if proxy != nil && proxy.Name() == name {
				return proxy
			}
		}
		return nil
	}
	timeout := s.arbitrationProbeTimeout()
	ctx, cancel := context.WithTimeout(s.probeContext(), timeout)
	defer cancel()
	expected, _ := utils.NewUnsignedRanges[uint16](s.expectedStatus)

	probeFn := arb.probe
	if probeFn == nil {
		probeFn = smartProbeMemberFunc
	}
	probe := func(name string) bool {
		proxy := find(name)
		if proxy == nil {
			return false
		}
		_, err := probeFn(ctx, proxy, s.testUrl, expected)
		return err == nil
	}

	if arb.witness == "" {
		s.finishArbitration(arb.token, arb.epoch, probe(arb.suspect), false)
		return
	}

	type result struct {
		suspect bool
		ok      bool
	}
	probeCtx, cancelProbe := context.WithCancel(ctx)
	defer cancelProbe()
	ch := make(chan result, 2)
	for _, side := range []struct {
		suspect bool
		name    string
	}{{true, arb.suspect}, {false, arb.witness}} {
		side := side
		go func() {
			proxy := find(side.name)
			ok := false
			if proxy != nil {
				_, err := probeFn(probeCtx, proxy, s.testUrl, expected)
				ok = err == nil
			}
			ch <- result{suspect: side.suspect, ok: ok}
		}()
	}
	for i := 0; i < 2; i++ {
		res := <-ch
		if res.ok {
			cancelProbe()
			s.finishArbitration(arb.token, arb.epoch, res.suspect, !res.suspect)
			return
		}
	}
	s.finishArbitration(arb.token, arb.epoch, false, false)
}

func (s *Smart) finishArbitration(token, epoch uint64, suspectOK, witnessOK bool) {
	now := time.Now()
	var proxies []C.Proxy
	if s.GroupBase != nil {
		proxies = s.GetProxies(false)
	}
	var next *smartArbitration
	booked := false

	s.mu.Lock()
	arb := s.arb
	if arb == nil || arb.token != token || arb.epoch != epoch || s.arbEpoch != epoch {
		s.mu.Unlock()
		return
	}
	s.arb = nil
	if suspectOK {
		delete(s.failedWitnesses, arb.suspect)
	}
	if witnessOK && arb.witness != "" {
		delete(s.failedWitnesses, arb.witness)
	}
	if !suspectOK && !witnessOK && arb.witness != "" {
		if s.failedWitnesses == nil {
			s.failedWitnesses = make(map[string]struct{})
		}
		s.failedWitnesses[arb.witness] = struct{}{}
	}
	book := suspectOK || witnessOK
	s.resolveCoveredFailuresLocked(arb, book, now)
	if len(s.pending) > 0 {
		next = s.startArbitrationLocked("", proxies, now)
	}
	if book {
		s.invalidateRankCacheLocked()
		booked = true
	}
	s.mu.Unlock()

	if booked {
		notifySmartSelectionChanged()
	}
	if next != nil {
		go s.runArbitration(*next)
	}
}

func (s *Smart) resolveCoveredFailuresLocked(arb *smartArbitration, book bool, now time.Time) {
	for key, covered := range arb.covered {
		held := s.pending[key]
		if held == nil || held.count <= 0 || covered.count <= 0 {
			continue
		}
		take := covered.count
		if take > held.count {
			take = held.count
		}
		retractable := covered.silent
		if retractable > held.silentCount {
			retractable = held.silentCount
		}
		if retractable > take {
			retractable = take
		}
		elapsed := s.releaseHeldFailureLocked(key, held, take)
		if held.count > 0 && retractable > 0 {
			held.silentCount -= retractable
		}
		if book {
			s.bookFailureLocked(key.name, key.siteKey, now, take, elapsed, retractable)
		}
	}
}
