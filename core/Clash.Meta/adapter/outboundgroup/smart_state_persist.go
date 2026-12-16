package outboundgroup

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strings"
	"time"

	"github.com/metacubex/mihomo/component/profile/cachefile"
	C "github.com/metacubex/mihomo/constant"
)

const (
	// Member states are written back debounce-style, not on every sample:
	// routing hot paths only mark the group dirty.
	smartStatePersistDebounce = 30 * time.Second
	// Entries older than this are ignored on load; the decay inside the
	// state would retire them anyway, this caps junk accumulation.
	smartStatePersistTTL = 7 * 24 * time.Hour
	// A network change moves every timestamp back by this much (three
	// half-lives), which relaxes scores toward the synthetic fallback,
	// expires failure cooldowns and drops sample confidence.
	smartNetworkAgeShift = 30 * time.Minute
)

// smartStateStore abstracts the cachefile bucket so persistence can be
// tested against an in-memory store.
type smartStateStore interface {
	SmartStates() map[string][]byte
	SetSmartState(key string, payload []byte)
}

// smartStateStoreFunc resolves the production store; tests override it to
// keep the real cache DB untouched.
var smartStateStoreFunc = func() smartStateStore {
	return cachefile.Cache()
}

// deletePersistedVerdictsHook removes persisted verdicts for a key prefix
// (service name plus separator). It is a variable so tests can observe it
// without touching the real cache DB.
var deletePersistedVerdictsHook = func(prefix string) {
	if cache := cachefile.Cache(); cache != nil {
		cache.DeleteSmartVerdictsByPrefix(prefix)
	}
}

// persistedSmartState is the on-disk form of one member's policy state.
// Timestamps are Unix milliseconds; SavedAt drives the TTL check on load.
type persistedSmartState struct {
	Name           string  `json:"name"`
	Fingerprint    string  `json:"fingerprint"`
	Score          float64 `json:"score,omitempty"`
	LastSample     int64   `json:"lastSample,omitempty"`
	Samples        float64 `json:"samples,omitempty"`
	LatDev         float64 `json:"latDev,omitempty"`
	LatDevAt       int64   `json:"latDevAt,omitempty"`
	LossPenalty    float64 `json:"lossPenalty,omitempty"`
	LossAt         int64   `json:"lossAt,omitempty"`
	Jitter         float64 `json:"jitter,omitempty"`
	JitterAt       int64   `json:"jitterAt,omitempty"`
	Successes      float64 `json:"successes,omitempty"`
	Failures       float64 `json:"failures,omitempty"`
	FailCountedAt  int64   `json:"failCountedAt,omitempty"`
	FailureCostMs  float64 `json:"failureCostMs,omitempty"`
	SilentFailures float64 `json:"silentFailures,omitempty"`
	// Legacy fields kept read-only so older persisted states migrate.
	FailStreak int   `json:"failStreak,omitempty"`
	LastFail   int64 `json:"lastFail,omitempty"`
	SavedAt    int64 `json:"savedAt"`
}

// smartNodeFingerprint identifies a node by type and address so a renamed
// node (subscription refresh) keeps its history. Proxies without an address
// (nested groups) fall back to their name, matching the old name-keyed
// behavior for them.
func smartNodeFingerprint(proxy C.Proxy) string {
	if proxy == nil {
		return ""
	}
	addr := proxy.Addr()
	if addr == "" {
		return "name:" + proxy.Name()
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(proxy.Type().String()))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(addr))
	return fmt.Sprintf("%x", h.Sum64())
}

func smartStateKey(group, fingerprint, name string) string {
	return group + "\x00" + fingerprint + "\x00" + name
}

func timeToMilli(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func timeFromMilli(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

// hasData reports whether the state carries anything worth persisting.
func (st *smartPolicyState) hasData() bool {
	return st.score > 0 || st.lossPenalty > 0 || st.jitterPenalty > 0 ||
		st.latDev > 0 || st.successes > 0 || st.failures > 0 || st.failureCostMs > 0 || st.usage > 0
}

// ageBy shifts every timestamp back by d, aging the state as if d had passed
// without new evidence. Used on network change, where scores measured under
// the old egress path are stale.
func (st *smartPolicyState) ageBy(d time.Duration) {
	shift := func(t time.Time) time.Time {
		if t.IsZero() {
			return t
		}
		return t.Add(-d)
	}
	st.lastSample = shift(st.lastSample)
	st.latDevUpdated = shift(st.latDevUpdated)
	st.lossUpdated = shift(st.lossUpdated)
	st.jitterUpdated = shift(st.jitterUpdated)
	st.failCountedAt = shift(st.failCountedAt)
	st.usageUpdated = shift(st.usageUpdated)
}

func (s *Smart) smartGroupName() string {
	if s.GroupBase == nil {
		return ""
	}
	return s.Name()
}

// markStateDirtyLocked schedules a debounced persist. Caller must hold s.mu.
func (s *Smart) markStateDirtyLocked() {
	if s.persistTimer != nil {
		return
	}
	s.persistTimer = time.AfterFunc(smartStatePersistDebounce, func() {
		s.mu.Lock()
		s.persistTimer = nil
		s.mu.Unlock()
		s.persistStatesNow(smartStateStoreFunc())
	})
}

// persistStatesNow writes the current member states to the store and deletes
// entries for members that are gone. It is the synchronous flush behind the
// debounce timer, Close and network-change handling.
func (s *Smart) persistStatesNow(store smartStateStore) {
	group := s.smartGroupName()
	if store == nil || group == "" {
		return
	}
	proxies := s.GetProxies(false)
	if len(proxies) == 0 {
		// A transiently empty member list must not wipe persisted state.
		return
	}
	// Merge disk state before snapshotting, otherwise the sweep below would
	// delete rows for members that were never loaded into this instance.
	s.ensureStatesLoaded(proxies)
	fingerprintByName := make(map[string]string, len(proxies))
	for _, proxy := range proxies {
		if proxy != nil {
			fingerprintByName[proxy.Name()] = smartNodeFingerprint(proxy)
		}
	}

	s.mu.RLock()
	snapshot := make(map[string]smartPolicyState, len(s.states))
	for name, st := range s.states {
		if st != nil {
			snapshot[name] = *st
		}
	}
	s.mu.RUnlock()

	now := time.Now()
	desired := make(map[string][]byte, len(snapshot))
	for name, st := range snapshot {
		if !st.hasData() {
			continue
		}
		fingerprint, ok := fingerprintByName[name]
		if !ok {
			continue
		}
		payload, err := json.Marshal(persistedSmartState{
			Name:           name,
			Fingerprint:    fingerprint,
			Score:          st.score,
			LastSample:     timeToMilli(st.lastSample),
			Samples:        st.samples,
			LatDev:         st.latDev,
			LatDevAt:       timeToMilli(st.latDevUpdated),
			LossPenalty:    st.lossPenalty,
			LossAt:         timeToMilli(st.lossUpdated),
			Jitter:         st.jitterPenalty,
			JitterAt:       timeToMilli(st.jitterUpdated),
			Successes:      st.successes,
			Failures:       st.failures,
			FailCountedAt:  timeToMilli(st.failCountedAt),
			FailureCostMs:  st.failureCostMs,
			SilentFailures: st.silentFailures,
			SavedAt:        now.UnixMilli(),
		})
		if err != nil {
			continue
		}
		desired[smartStateKey(group, fingerprint, name)] = payload
	}

	// Drop entries for members that left the group so the bucket does not
	// grow stale rows forever.
	prefix := group + "\x00"
	for key := range store.SmartStates() {
		if strings.HasPrefix(key, prefix) {
			if _, keep := desired[key]; !keep {
				store.SetSmartState(key, nil)
			}
		}
	}
	for key, payload := range desired {
		store.SetSmartState(key, payload)
	}
}

// loadPersistedStatesFrom restores member states from the store, matching by
// fingerprint (unique) or by exact name+fingerprint. Members that already
// carry fresher in-memory state are left alone. Returns the restore count.
func (s *Smart) loadPersistedStatesFrom(store smartStateStore, proxies []C.Proxy) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.statesLoaded {
		return 0
	}
	s.statesLoaded = true
	group := s.smartGroupName()
	if store == nil || group == "" {
		return 0
	}
	raw := store.SmartStates()
	if len(raw) == 0 {
		return 0
	}
	byFingerprint := make(map[string][]C.Proxy)
	byName := make(map[string]C.Proxy)
	for _, proxy := range proxies {
		if proxy == nil {
			continue
		}
		fp := smartNodeFingerprint(proxy)
		byFingerprint[fp] = append(byFingerprint[fp], proxy)
		byName[proxy.Name()] = proxy
	}

	now := time.Now()
	prefix := group + "\x00"
	restored := 0
	for key, payload := range raw {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		var saved persistedSmartState
		if err := json.Unmarshal(payload, &saved); err != nil || saved.Fingerprint == "" || saved.SavedAt <= 0 {
			continue
		}
		// TTL keys on the member's own last activity, not SavedAt: a flush
		// rewrites SavedAt for every member, which would keep idle members
		// alive forever.
		newest := saved.LastSample
		for _, activity := range []int64{saved.LatDevAt, saved.LossAt, saved.JitterAt, saved.FailCountedAt, saved.LastFail} {
			if activity > newest {
				newest = activity
			}
		}
		if newest <= 0 || now.Sub(timeFromMilli(newest)) > smartStatePersistTTL {
			continue
		}
		var member C.Proxy
		if matches := byFingerprint[saved.Fingerprint]; len(matches) == 1 {
			member = matches[0]
		} else if proxy, ok := byName[saved.Name]; ok && smartNodeFingerprint(proxy) == saved.Fingerprint {
			member = proxy
		}
		if member == nil {
			continue
		}
		name := member.Name()
		if existing := s.states[name]; existing != nil && existing.hasData() {
			continue
		}
		score := saved.Score
		if score < 0 {
			score = 0
		}
		if score > smartMaxScore {
			score = smartMaxScore
		}
		if s.states == nil {
			s.states = make(map[string]*smartPolicyState)
		}
		failures := saved.Failures
		failCountedAt := timeFromMilli(saved.FailCountedAt)
		failureCostMs := saved.FailureCostMs
		if failures == 0 && saved.FailStreak > 0 {
			failures = float64(saved.FailStreak)
			if failCountedAt.IsZero() {
				failCountedAt = timeFromMilli(saved.LastFail)
			}
			if failureCostMs <= 0 {
				failureCostMs = smartFailCostMinMs
			}
		}
		if failures > 0 && failureCostMs <= 0 {
			failureCostMs = smartFailCostMinMs
		}
		if failures > 0 && failCountedAt.IsZero() {
			failCountedAt = timeFromMilli(saved.LastFail)
		}
		s.states[name] = &smartPolicyState{
			score:          score,
			lastSample:     timeFromMilli(saved.LastSample),
			samples:        saved.Samples,
			latDev:         saved.LatDev,
			latDevUpdated:  timeFromMilli(saved.LatDevAt),
			lossPenalty:    saved.LossPenalty,
			lossUpdated:    timeFromMilli(saved.LossAt),
			jitterPenalty:  saved.Jitter,
			jitterUpdated:  timeFromMilli(saved.JitterAt),
			successes:      saved.Successes,
			failures:       failures,
			failCountedAt:  failCountedAt,
			failureCostMs:  failureCostMs,
			silentFailures: saved.SilentFailures,
		}
		restored++
	}
	if restored > 0 {
		// Loading is a reload: failures from connections the restart itself
		// interrupted must not extend the restored streaks.
		s.graceUntil = now.Add(smartReloadGrace)
		s.invalidateRankCacheLocked()
	}
	return restored
}

// ensureStatesLoaded lazily restores persisted states on first ranking use,
// when the current member list (and thus fingerprints) is known.
func (s *Smart) ensureStatesLoaded(proxies []C.Proxy) {
	s.mu.RLock()
	loaded := s.statesLoaded
	s.mu.RUnlock()
	if loaded {
		return
	}
	s.loadPersistedStatesFrom(smartStateStoreFunc(), proxies)
}

// OnNetworkChanged ages member state under the assumption the egress path
// changed: scores relax toward the synthetic fallback, failure cooldowns
// expire, service verdicts (an egress property) are dropped in memory and
// on disk, and site stickiness is forgotten. The next health check and dial
// re-probe under the new egress.
func (s *Smart) OnNetworkChanged() {
	if s.GroupBase == nil {
		return
	}
	// Load first so disk-restored members age with the in-memory ones.
	s.ensureStatesLoaded(s.GetProxies(false))
	s.mu.Lock()
	for _, st := range s.states {
		st.ageBy(smartNetworkAgeShift)
	}
	s.verdicts = make(map[string]serviceVerdict)
	// Probe attempts/backoff are egress-specific too; keeping them would
	// delay the re-probe the verdict drop is meant to trigger.
	s.attempts = make(map[string]serviceProbeAttempt)
	s.lastProbe = time.Time{}
	s.sites = make(map[string]*smartSiteRecord)
	s.sitePending = make(map[string]smartPendingPick)
	s.pending = make(map[smartFailureKey]*smartHeldFailure)
	s.arb = nil
	s.arbEpoch++
	s.failedWitnesses = make(map[string]struct{})
	s.invalidateRankCacheLocked()
	s.markStateDirtyLocked()
	service := s.service
	s.mu.Unlock()

	if service != "" {
		deletePersistedVerdictsHook(service + "\x00")
	}
	s.persistStatesNow(smartStateStoreFunc())
}
