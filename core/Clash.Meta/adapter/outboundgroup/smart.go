package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dlclark/regexp2"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/buf"
	"github.com/metacubex/mihomo/common/callback"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/sockstat"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"
)

const (
	smartEwmaAlpha              = 0.3     // weight of the newest real-connection sample
	smartEwmaSpikeAlpha         = 0.12    // conservative weight for sudden outlier latency spikes
	smartEwmaStaleAlpha         = 0.5     // faster adaptation after a policy was idle past half-life
	smartUnknownScore           = 500.0   // ms, assumed latency before any sample exists
	smartMinScore               = 1.0     // ms
	smartMaxScore               = 30000.0 // ms, hard clamp for stored/aged scores
	smartSampleCap              = 5000.0  // ms, real-traffic TTFB above this is dropped (slow backend/LLM/long-poll)
	smartSpikeFloor             = 1500.0  // ms, minimum ceiling before Winsorizing a single spike
	smartSpikeMultiplier        = 3.0     // single sample clamped to max(score*3, 1500ms)
	smartPreferredGapRatio      = 0.15    // preferred set: scores within max(15%, 5ms) of the best
	smartPreferredGapMin        = 5.0     // ms
	smartSitePreferredGap       = 0.4     // widened gap for policies that recently worked for the site
	smartFailHalfLife           = 10 * time.Minute
	smartFailCostMinMs          = 200.0 // floor for fast failures (refused fails with no ejection fallback)
	smartFailCostMaxMs          = 5000.0
	smartFailPenaltyMaxMs       = 5000.0
	smartFailCostAlpha          = 1.0 / 8.0
	smartFailPenaltyVisibleMs   = 100.0
	smartHeldFailureMaxEntries  = 256
	smartHeldFailureCountCap    = 8
	smartHeldFailureTTL         = time.Minute
	smartArbitrationMinTimeout  = 5 * time.Second
	smartLossPenaltyPerPct      = 50.0 // ~50ms per 1% retransmission, like Surge
	smartLossPenaltyMax         = 2000.0
	smartJitterBaseMs           = 30.0  // ms of RTTVar tolerated without jitter penalty
	smartJitterWeight           = 0.5   // ms penalty per ms of RTTVar above smartJitterBaseMs
	smartJitterPenaltyMax       = 300.0 // ms
	smartScoreHalfLife          = 10 * time.Minute
	smartLossHalfLife           = 10 * time.Minute
	smartUsageHalfLife          = 10 * time.Minute
	smartSiteMemoryTTL          = time.Hour
	smartSiteFailureTTL         = 10 * time.Minute
	smartSiteSlowTTL            = 10 * time.Minute
	smartPendingSiteTTL         = 5 * time.Second
	smartSiteMemoryMaxSites     = 512
	smartDialRetryLimit         = 3
	smartDialMinBudget          = 500 * time.Millisecond
	smartDialFirstMaxBudget     = 2 * time.Second
	smartHedgeMultiplier        = 1.5
	smartHedgeMinDelay          = 200 * time.Millisecond
	smartHedgeMaxDelay          = time.Second
	smartRankCacheTTL           = time.Second
	smartExploreEvery           = 25 // general groups probe one non-band alive member every N picks
	smartWakeupCooldown         = 2 * time.Minute
	smartTransferSampleBytes    = 1 << 20 // first 1 MiB response duration for slow-transfer detection
	smartTransferIdleGap        = 2 * time.Second
	smartSlowTransferRatio      = 3.0
	smartSlowTransferFloorMs    = 2000.0
	smartSlowTransferAbsMs      = 8000.0
	smartSlowTransferStreak     = 2
	smartHealthCheckSubsetLimit = 12
	smartHealthCheckMostUsed    = 6
	// Confidence shrinkage: a latency estimate backed by n samples is blended
	// toward its fallback with weight n/(n+pseudo), so one lucky sample cannot
	// outrank a proven member on a single fast reading.
	smartConfidencePseudo = 2.0
	smartSyntheticPseudo  = 2.0
	// Latency deviation penalty: EWMA |sample-score| beyond the node's own
	// latency scale (floored) is charged at this rate, capped. The relative
	// floor keeps nodes serving slow sites from being punished for absolute
	// variance that every member serving that site would show.
	smartLatencyDevFloorMs = 200.0
	smartLatencyDevWeight  = 0.2
	smartLatencyDevMaxMs   = 400.0
	// After a reload/import, in-flight failures for this long are collateral
	// of the swap itself and must not extend failure evidence.
	smartReloadGrace = 15 * time.Second
)

// smartUnansweredMinWait prevents fast caller-side cancellations (e.g. closed
// tabs, canceled prefetch, fire-and-forget UDP) from penalizing healthy nodes
// when no read error occurred.
var smartUnansweredMinWait = 200 * time.Millisecond

// smartSilentTimeout marks a connection as failed when no response data arrives
// within 3 seconds of the first write so subsequent connections switch sooner.
// Overridable in tests.
var smartSilentTimeout = 3 * time.Second

// smartHedgeDelayFn computes how long DialContext waits on the first candidate
// before hedging with the second candidate. Overridable in tests.
var smartHedgeDelayFn = defaultSmartHedgeDelay

func defaultSmartHedgeDelay(firstScore float64) time.Duration {
	if firstScore <= 0 {
		return smartHedgeMinDelay
	}
	d := time.Duration(firstScore*smartHedgeMultiplier) * time.Millisecond
	if d < smartHedgeMinDelay {
		return smartHedgeMinDelay
	}
	if d > smartHedgeMaxDelay {
		return smartHedgeMaxDelay
	}
	return d
}

type smartProbeFunc func(ctx context.Context, proxy C.Proxy, url string, expectedStatus utils.IntRanges[uint16]) (uint16, error)

// smartProbeMemberFunc tests one member for arbitration. Overridable in tests.
var smartProbeMemberFunc smartProbeFunc = func(ctx context.Context, proxy C.Proxy, url string, expectedStatus utils.IntRanges[uint16]) (uint16, error) {
	return proxy.URLTest(ctx, url, expectedStatus)
}

// SmartSelectionChangedHook is invoked asynchronously when a Smart group's
// routing state transitions (probe verdict update or node failure) so the UI
// can refresh immediately without waiting for polling timers.
var SmartSelectionChangedHook func()

func notifySmartSelectionChanged() {
	hook := SmartSelectionChangedHook
	if hook != nil {
		go hook()
	}
}

type SmartOption struct {
	PolicyPriority string `group:"policy-priority,omitempty"`
	Service        string `group:"service,omitempty"`
	Pin            string `group:"pin,omitempty"`
}

// SmartMemberSnapshot exposes compact per-member state for diagnostics and UI.
type SmartMemberSnapshot struct {
	Score    int    `json:"score"`
	Verified bool   `json:"verified,omitempty"`
	Blocked  bool   `json:"blocked,omitempty"`
	Region   string `json:"region,omitempty"`
	Cooling  bool   `json:"cooling,omitempty"`
	Avoided  bool   `json:"avoided,omitempty"`
}

// SmartSnapshot summarizes a Smart group's runtime state.
type SmartSnapshot struct {
	Service string                         `json:"service,omitempty"`
	Pin     string                         `json:"pin,omitempty"`
	Probing bool                           `json:"probing,omitempty"`
	Members map[string]SmartMemberSnapshot `json:"members,omitempty"`
}

type smartPriorityRule struct {
	pattern *regexp2.Regexp
	factor  float64
}

// proxyHealthSnap holds a lock-free snapshot of a member proxy's URL-test state
// collected before acquiring Smart.mu.
type proxyHealthSnap struct {
	alive bool
	delay uint16
}

func snapshotProxyHealth(proxies []C.Proxy, testUrl string) []proxyHealthSnap {
	snaps := make([]proxyHealthSnap, len(proxies))
	for i, proxy := range proxies {
		if proxy == nil {
			continue
		}
		snaps[i] = proxyHealthSnap{
			alive: proxy.AliveForTestUrl(testUrl),
			delay: proxy.LastDelayForTestUrl(testUrl),
		}
	}
	return snaps
}

// smartPolicyState tracks the observed quality of one member policy.
type smartPolicyState struct {
	score          float64 // EWMA of first-response latency in ms; 0 means unknown
	lastSample     time.Time
	samples        float64 // decayed count of real latency samples; 0 means unset (legacy/manual states are trusted fully)
	latDev         float64 // EWMA of |sample-score| in ms, decayed like lossPenalty
	latDevUpdated  time.Time
	lossPenalty    float64 // EWMA of the retransmission penalty in ms
	lossUpdated    time.Time
	jitterPenalty  float64 // EWMA of the kernel TCP RTTVar jitter penalty in ms
	jitterUpdated  time.Time
	successes      float64   // decayed count of successful responses/URL tests
	failures       float64   // decayed count of booked failures
	failCountedAt  time.Time // decay basis for successes/failures
	failureCostMs  float64   // EWMA failure cost in ms
	silentFailures float64   // decayed count of booked silent-timeout failures
	usage          float64   // decayed session count, used for Now()
	usageUpdated   time.Time
}

func (st *smartPolicyState) clone() *smartPolicyState {
	if st == nil {
		return nil
	}
	cp := *st
	return &cp
}

func (st *smartPolicyState) observeLatency(delayMs float64, now time.Time) {
	if delayMs < smartMinScore {
		delayMs = smartMinScore
	}
	if delayMs > smartMaxScore {
		delayMs = smartMaxScore
	}
	sample := delayMs
	if st.score <= 0 {
		st.score = delayMs
	} else {
		alpha := smartEwmaAlpha
		if !st.lastSample.IsZero() && now.Sub(st.lastSample) > smartScoreHalfLife {
			alpha = smartEwmaStaleAlpha
		}
		// Winsorize extreme one-off spikes (e.g. slow API/LLM TTFB) so a single
		// slow endpoint cannot knock a healthy node out of the preferred band.
		spikeCap := math.Max(st.score*smartSpikeMultiplier, smartSpikeFloor)
		if sample > spikeCap {
			sample = spikeCap
			if alpha > smartEwmaSpikeAlpha {
				alpha = smartEwmaSpikeAlpha
			}
		}
		// Deviation is measured against the pre-update score with the
		// winsorized sample, so one slow endpoint cannot manufacture swing.
		dev := math.Abs(sample - st.score)
		if prev := st.decayedLatDev(now); prev <= 0 {
			st.latDev = dev
		} else {
			st.latDev = prev*(1-smartEwmaAlpha) + dev*smartEwmaAlpha
		}
		st.latDevUpdated = now
		st.score = st.score*(1-alpha) + sample*alpha
	}
	// The sample count decays on the same half-life as the score, so a member
	// idle for several half-lives loses confidence along with its EWMA.
	if !st.lastSample.IsZero() {
		if age := now.Sub(st.lastSample); age > 0 {
			st.samples *= math.Exp2(-age.Seconds() / smartScoreHalfLife.Seconds())
		}
	}
	st.samples++
	if st.samples > 100 {
		st.samples = 100
	}
	st.lastSample = now
}

// decayedLatDev returns the latency-deviation EWMA aged to now.
func (st *smartPolicyState) decayedLatDev(now time.Time) float64 {
	if st.latDevUpdated.IsZero() || st.latDev <= 0 {
		return st.latDev
	}
	age := now.Sub(st.latDevUpdated)
	if age <= 0 {
		return st.latDev
	}
	return st.latDev * math.Exp2(-age.Seconds()/smartLossHalfLife.Seconds())
}

// decayedSamples returns the real-sample count aged to now.
func (st *smartPolicyState) decayedSamples(now time.Time) float64 {
	if st.samples <= 0 || st.lastSample.IsZero() {
		return st.samples
	}
	age := now.Sub(st.lastSample)
	if age <= 0 {
		return st.samples
	}
	return st.samples * math.Exp2(-age.Seconds()/smartScoreHalfLife.Seconds())
}

// confidence is the weight the EWMA latency keeps against its fallback.
// A zero count means the count was never maintained (hand-built or legacy
// states), in which case the EWMA is trusted fully to preserve prior
// semantics for those states.
func (st *smartPolicyState) confidence(now time.Time) float64 {
	if st.samples <= 0 {
		return 1
	}
	return smartShrinkWeight(st.decayedSamples(now), smartConfidencePseudo)
}

// smartShrinkWeight is the evidence weight n/(n+pseudo): thin evidence is
// pulled toward the fallback/prior instead of being taken at face value.
func smartShrinkWeight(n, pseudo float64) float64 {
	if n <= 0 {
		return 0
	}
	return n / (n + pseudo)
}

// latencyDevPenalty charges for deviation beyond the node's own latency
// scale, so a stable-but-slow node is not punished for absolute variance.
func (st *smartPolicyState) latencyDevPenalty(now time.Time) float64 {
	if st.score <= 0 {
		return 0
	}
	base := math.Max(st.score, smartLatencyDevFloorMs)
	if excess := st.decayedLatDev(now) - base; excess > 0 {
		return math.Min(excess*smartLatencyDevWeight, smartLatencyDevMaxMs)
	}
	return 0
}

// decayFailCounts decays the success/failure counts toward now.
func failDecayFactor(age time.Duration) float64 {
	return math.Exp2(-age.Seconds() / smartFailHalfLife.Seconds())
}

func (st *smartPolicyState) decayFailCounts(now time.Time) (successes, failures float64) {
	successes, failures = st.successes, st.failures
	if st.failCountedAt.IsZero() {
		st.failCountedAt = now
		return successes, failures
	}
	if age := now.Sub(st.failCountedAt); age > 0 {
		k := failDecayFactor(age)
		successes *= k
		failures *= k
		st.successes = successes
		st.failures = failures
		st.silentFailures *= k
		st.failCountedAt = now
	}
	return successes, failures
}

// observeSuccess records a successful probe or real response; successes
// offset earlier failures in failurePenalty.
func (st *smartPolicyState) observeSuccess(now time.Time) {
	st.decayFailCounts(now)
	st.successes++
	st.failCountedAt = now
}

// observeFailure records one booked failure with its elapsed cost; failures
// are weighted against later successes by F/(S+1).
func (st *smartPolicyState) observeFailure(now time.Time, elapsedMs float64) {
	st.decayFailCounts(now)
	st.failures++
	st.failCountedAt = now
	st.observeFailureCost(elapsedMs)
}

// observeFailures books count failures with their summed elapsed cost.
func (st *smartPolicyState) observeFailures(now time.Time, count int, elapsedSum time.Duration) {
	if count <= 0 {
		return
	}
	st.decayFailCounts(now)
	st.failures += float64(count)
	st.failCountedAt = now
	st.observeFailureCost(float64(elapsedSum/time.Duration(count)) / float64(time.Millisecond))
}

func (st *smartPolicyState) observeFailureCost(elapsedMs float64) {
	cost := elapsedMs
	if math.IsNaN(cost) || cost < smartFailCostMinMs {
		cost = smartFailCostMinMs
	}
	if cost > smartFailCostMaxMs {
		cost = smartFailCostMaxMs
	}
	if st.failureCostMs <= 0 {
		st.failureCostMs = cost
		return
	}
	st.failureCostMs += smartFailCostAlpha * (cost - st.failureCostMs)
}

// failurePenalty is F/(S+1) * T_fail with both counts decaying on the
// failure half-life; successes dilute earlier failures and time relaxes them.
func (st *smartPolicyState) failurePenalty(now time.Time) float64 {
	if st.failures <= 0 || st.failureCostMs <= 0 {
		return 0
	}
	successes, failures := st.successes, st.failures
	if !st.failCountedAt.IsZero() {
		if age := now.Sub(st.failCountedAt); age > 0 {
			k := failDecayFactor(age)
			successes *= k
			failures *= k
		}
	}
	if failures <= 0 {
		return 0
	}
	penalty := failures / (successes + 1.0) * st.failureCostMs
	if math.IsNaN(penalty) || penalty < 0 {
		return 0
	}
	if penalty > smartFailPenaltyMaxMs {
		penalty = smartFailPenaltyMaxMs
	}
	return penalty
}

// penalized reports whether a member still carries a meaningful failure
// penalty; used for exploration exclusion and UI cooling state.
func (st *smartPolicyState) penalized(now time.Time) bool {
	return st.failurePenalty(now) >= smartFailPenaltyVisibleMs
}

// observeLoss folds an observed retransmission ratio (0.01 = 1%) into the
// policy's loss penalty, decaying any stale penalty before smoothing so an old
// outage is never resurrected by a clean connection hours later.
func (st *smartPolicyState) observeLoss(ratio float64, now time.Time) {
	penalty := math.Min(ratio*100*smartLossPenaltyPerPct, smartLossPenaltyMax)
	prev := st.decayedLoss(now)
	if prev <= 0 {
		st.lossPenalty = penalty
	} else {
		st.lossPenalty = prev*0.5 + penalty*0.5
	}
	st.lossUpdated = now
}

// observeSocketRTT incorporates transport-level RTT and RTTVar reported by the
// kernel TCP stack (unaffected by target server application think time).
func (st *smartPolicyState) observeSocketRTT(rtt, rttvar time.Duration, now time.Time) {
	if rtt > 0 && st.score <= 0 {
		rttMs := float64(rtt) / float64(time.Millisecond)
		if rttMs >= smartMinScore && rttMs <= smartSampleCap {
			st.score = rttMs
			st.lastSample = now
			st.samples++
		}
	}
	if rttvar <= 0 {
		return
	}
	rttvarMs := float64(rttvar) / float64(time.Millisecond)
	penalty := 0.0
	if rttvarMs > smartJitterBaseMs {
		penalty = math.Min((rttvarMs-smartJitterBaseMs)*smartJitterWeight, smartJitterPenaltyMax)
	}
	prev := st.decayedJitter(now)
	if prev <= 0 {
		st.jitterPenalty = penalty
	} else {
		st.jitterPenalty = prev*0.7 + penalty*0.3
	}
	st.jitterUpdated = now
}

// decayedLoss relaxes a stale loss penalty; without a timestamp the stored
// penalty is used unchanged.
func (st *smartPolicyState) decayedLoss(now time.Time) float64 {
	if st.lossUpdated.IsZero() {
		return st.lossPenalty
	}
	age := now.Sub(st.lossUpdated)
	if age <= 0 {
		return st.lossPenalty
	}
	return st.lossPenalty * math.Exp2(-age.Seconds()/smartLossHalfLife.Seconds())
}

func (st *smartPolicyState) decayedJitter(now time.Time) float64 {
	if st.jitterUpdated.IsZero() || st.jitterPenalty <= 0 {
		return st.jitterPenalty
	}
	age := now.Sub(st.jitterUpdated)
	if age <= 0 {
		return st.jitterPenalty
	}
	return st.jitterPenalty * math.Exp2(-age.Seconds()/smartLossHalfLife.Seconds())
}

// effectiveLatency is the policy's latency in ms: the EWMA sample relaxed
// toward the URL-test fallback by its age and by sample confidence, clamped
// to the configured range. Confidence keeps a one-sample estimate from
// outranking a proven member on a single fast reading.
func (st *smartPolicyState) effectiveLatency(fallback float64, now time.Time) float64 {
	score := fallback
	if st.score > 0 && !st.lastSample.IsZero() {
		age := now.Sub(st.lastSample)
		if age < 0 {
			age = 0
		}
		aged := fallback + (st.score-fallback)*math.Exp2(-age.Seconds()/smartScoreHalfLife.Seconds())
		w := st.confidence(now)
		score = w*aged + (1-w)*fallback
	}
	if score < smartMinScore {
		score = smartMinScore
	}
	if score > smartMaxScore {
		score = smartMaxScore
	}
	return score
}

// penalty is the loss, jitter, failure, and latency deviation penalty in ms.
// It is added after the policy-priority factor has been applied, so a factor
// below 1 cannot soften an observed penalty.
func (st *smartPolicyState) penalty(now time.Time) float64 {
	return st.decayedLoss(now) + st.decayedJitter(now) + st.latencyDevPenalty(now) + st.failurePenalty(now)
}

// effectiveScore is the latency plus penalties, before the policy-priority factor.
func (st *smartPolicyState) effectiveScore(fallback float64, now time.Time) float64 {
	return st.scored(fallback, 1.0, now)
}

// scored applies the policy-priority factor to the latency only: penalties
// describe observed damage and keep their full weight whatever the factor is.
func (st *smartPolicyState) scored(fallback, factor float64, now time.Time) float64 {
	return st.effectiveLatency(fallback, now)*factor + st.penalty(now)
}

func (st *smartPolicyState) bumpUsage(now time.Time) {
	st.usage = st.decayedUsage(now) + 1
	st.usageUpdated = now
}

func (st *smartPolicyState) decayedUsage(now time.Time) float64 {
	if st.usageUpdated.IsZero() {
		return 0
	}
	elapsed := now.Sub(st.usageUpdated)
	if elapsed <= 0 {
		return st.usage
	}
	return st.usage * math.Exp2(-elapsed.Seconds()/smartUsageHalfLife.Seconds())
}

type smartSiteEntry struct {
	lastSuccess time.Time
	lastFailure time.Time
	lastSlow    time.Time
	slowStreak  int
	srttMs      float64
	rttvarMs    float64
	srttAt      time.Time
}

func (e *smartSiteEntry) observeSiteLatency(delayMs float64, now time.Time) {
	if delayMs <= 0 || delayMs > smartSampleCap {
		return
	}
	if e.srttAt.IsZero() {
		e.srttMs = delayMs
		e.rttvarMs = delayMs / 2
	} else {
		e.rttvarMs = 0.75*e.rttvarMs + 0.25*math.Abs(e.srttMs-delayMs)
		e.srttMs = 0.875*e.srttMs + 0.125*delayMs
	}
	e.srttAt = now
}

func (e *smartSiteEntry) siteSRTT(now time.Time) (float64, bool) {
	if e == nil || e.srttMs <= 0 || e.srttAt.IsZero() {
		return 0, false
	}
	if now.Sub(e.srttAt) >= smartSiteMemoryTTL {
		return 0, false
	}
	return e.srttMs, true
}

type smartSiteRecord struct {
	updated        time.Time
	proxies        map[string]*smartSiteEntry
	sticky         string
	takeoverGen    uint64
	takeoverWinner string
	bestTransferMs float64
	transferAt     time.Time
}

type smartPendingPick struct {
	proxy string
	at    time.Time
}

// smartRankCache is a short-lived, read-only score ranking shared by the
// connections of one group. Site memory is not part of it: the caller applies
// it from the current record, per destination for a general group and once
// for the whole service group.
type smartRankCache struct {
	proxies  []C.Proxy
	builtAt  time.Time
	gen      uint64
	avoidVer uint64
	ranked   []smartCandidate
}

type Smart struct {
	*GroupBase
	disableUDP     bool
	testUrl        string
	expectedStatus string
	interval       time.Duration

	ctx    context.Context
	cancel context.CancelFunc

	mu              sync.RWMutex
	selected        string
	states          map[string]*smartPolicyState
	statesLoaded    bool
	persistTimer    *time.Timer
	graceUntil      time.Time
	sites           map[string]*smartSiteRecord
	sitePending     map[string]smartPendingPick
	successSeq      atomic.Uint64
	pending         map[smartFailureKey]*smartHeldFailure
	arb             *smartArbitration
	arbSeq          uint64
	arbEpoch        uint64
	failedWitnesses map[string]struct{}
	priority        []smartPriorityRule
	priorityCache   map[string]float64
	rankCache       *smartRankCache
	rankGen         uint64
	lastWakeup      time.Time
	pickCounter     atomic.Uint64

	// service is empty unless the group ranks members by their ability to
	// reach one service and, unless pinSite is set, fixes on one member for
	// everything it routes; verdicts holds the last decidable probe result
	// per member, attempts the last probe try, decidable or not.
	service string
	// pinSite (pin: site) reverts a service group to per-site memory and
	// in-band rotation: the sticky pick works per destination instead of
	// fixing the whole group on one member.
	pinSite   bool
	verdicts  map[string]serviceVerdict
	attempts  map[string]serviceProbeAttempt
	lastProbe time.Time
	probing   bool
	// verdictRefreshBefore marks the last network change: verdicts older than
	// it keep ranking but are due for a re-probe, so old blocked/verified
	// conclusions hold until fresh answers arrive.
	verdictRefreshBefore time.Time
	// forcePending holds the members a manual re-test asked for while another
	// probe run was in flight, and forcePendingCurrent the member the group was
	// routing through at that moment; the next run picks both up.
	forcePending        map[string]struct{}
	forcePendingCurrent string
}

func (s *Smart) probeContext() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}

// Close flushes persisted member state, then cancels in-flight background
// service probes when the group is replaced during a config reload or shutdown.
func (s *Smart) Close() error {
	s.mu.Lock()
	if s.persistTimer != nil {
		s.persistTimer.Stop()
		s.persistTimer = nil
	}
	s.pending = nil
	s.arb = nil
	s.arbEpoch++
	s.failedWitnesses = nil
	s.mu.Unlock()
	s.persistStatesNow(smartStateStoreFunc())
	if s.cancel != nil {
		s.cancel()
	}
	if s.GroupBase != nil {
		return s.GroupBase.Close()
	}
	return nil
}

// ImportStateFrom migrates still-fresh runtime state (verdicts, attempts,
// latency/loss scores, and site memory) from a replaced Smart group with the
// same service configuration so config reloads do not trigger cold-start resets.
func (s *Smart) ImportStateFrom(prev *Smart) {
	if prev == nil || prev == s {
		return
	}
	now := time.Now()
	proxies := s.GetProxies(false)
	memberSet := make(map[string]struct{}, len(proxies))
	for _, proxy := range proxies {
		if proxy != nil {
			memberSet[proxy.Name()] = struct{}{}
		}
	}

	prev.mu.RLock()
	sameService := prev.service == s.service
	copiedStates := make(map[string]*smartPolicyState, len(prev.states))
	for name, st := range prev.states {
		if _, ok := memberSet[name]; !ok {
			continue
		}
		if st != nil {
			copiedStates[name] = st.clone()
		}
	}
	var copiedVerdicts map[string]serviceVerdict
	var copiedAttempts map[string]serviceProbeAttempt
	if sameService && s.service != "" {
		copiedVerdicts = make(map[string]serviceVerdict, len(prev.verdicts))
		for name, verdict := range prev.verdicts {
			if _, ok := memberSet[name]; !ok {
				continue
			}
			if verdict.known && now.Sub(verdict.at) <= serviceVerdictTTL {
				copiedVerdicts[name] = verdict
			}
		}
		copiedAttempts = make(map[string]serviceProbeAttempt, len(prev.attempts))
		for name, attempt := range prev.attempts {
			if _, ok := memberSet[name]; !ok {
				continue
			}
			if now.Sub(attempt.at) < attempt.backoff() {
				copiedAttempts[name] = attempt
			}
		}
	}
	var copiedSites map[string]*smartSiteRecord
	if prev.serviceGroupPin() == s.serviceGroupPin() && sameService {
		copiedSites = make(map[string]*smartSiteRecord, len(prev.sites))
		for key, rec := range prev.sites {
			if rec == nil || now.Sub(rec.updated) > smartSiteMemoryTTL {
				continue
			}
			newRec := &smartSiteRecord{
				updated:        rec.updated,
				proxies:        make(map[string]*smartSiteEntry, len(rec.proxies)),
				sticky:         rec.sticky,
				bestTransferMs: rec.bestTransferMs,
				transferAt:     rec.transferAt,
			}
			for name, entry := range rec.proxies {
				if _, ok := memberSet[name]; !ok || entry == nil {
					continue
				}
				cp := *entry
				newRec.proxies[name] = &cp
			}
			if newRec.sticky != "" && newRec.proxies[newRec.sticky] == nil {
				newRec.sticky = ""
			}
			if len(newRec.proxies) > 0 {
				copiedSites[key] = newRec
			}
		}
	}
	prev.mu.RUnlock()

	s.mu.Lock()
	if s.states == nil {
		s.states = make(map[string]*smartPolicyState, len(copiedStates))
	}
	for name, st := range copiedStates {
		s.states[name] = st
	}
	if len(copiedVerdicts) > 0 {
		if s.verdicts == nil {
			s.verdicts = make(map[string]serviceVerdict, len(copiedVerdicts))
		}
		for name, verdict := range copiedVerdicts {
			s.verdicts[name] = verdict
		}
	}
	if len(copiedAttempts) > 0 {
		if s.attempts == nil {
			s.attempts = make(map[string]serviceProbeAttempt, len(copiedAttempts))
		}
		for name, attempt := range copiedAttempts {
			s.attempts[name] = attempt
		}
	}
	if len(copiedSites) > 0 {
		if s.sites == nil {
			s.sites = make(map[string]*smartSiteRecord, len(copiedSites))
		}
		for key, rec := range copiedSites {
			s.sites[key] = rec
		}
	}
	// Failures from connections the swap itself interrupted must not extend
	// streaks. Disk state is not latched off: members the previous group did
	// not have still load theirs on first use.
	s.graceUntil = now.Add(smartReloadGrace)
	s.pending = make(map[smartFailureKey]*smartHeldFailure)
	s.arb = nil
	s.arbEpoch++
	s.failedWitnesses = make(map[string]struct{})
	s.invalidateRankCacheLocked()
	s.mu.Unlock()
}

// Now implements ProxyGroup: the pinned policy, else the member a service
// group fixes on, else the most-used policy in the recent period, else the
// best-scored one. Like Surge, the reported selection is not necessarily the
// policy every new connection will use.
func (s *Smart) Now() string {
	proxies := s.GetProxies(false)
	s.ensureStatesLoaded(proxies)
	now := time.Now()

	if selected := s.fixedName(); selected != "" {
		for _, proxy := range proxies {
			if proxy.Name() == selected {
				return selected
			}
		}
	}

	if s.serviceGroupPin() {
		if item := s.servicePick(proxies, now); item != nil {
			return item.proxy.Name()
		}
	}

	snaps := snapshotProxyHealth(proxies, s.testUrl)

	s.mu.RLock()
	defer s.mu.RUnlock()
	// A delay test that failed a member must not keep it on the panel while a
	// usable member is available: routing already skips it on the next dial,
	// so leaving it here makes the group look like it never switched. Members
	// that failed their last URL test stay the last resort.
	if name := s.pickNowLocked(proxies, snaps, now, true); name != "" {
		return name
	}
	return s.pickNowLocked(proxies, snaps, now, false)
}

// pickNowLocked ranks the reported policy for one aliveness tolerance: the
// most-used member, else the best score, else avoided, else blocked. Callers
// must hold s.mu.RLock.
func (s *Smart) pickNowLocked(proxies []C.Proxy, snaps []proxyHealthSnap, now time.Time, aliveOnly bool) string {
	bestName := ""
	bestUsage := 0.0
	bestScoreName := ""
	bestScore := math.MaxFloat64
	avoidedScoreName := ""
	avoidedScore := math.MaxFloat64
	blockedScoreName := ""
	blockedScore := math.MaxFloat64
	for i, proxy := range proxies {
		if proxy == nil {
			continue
		}
		if aliveOnly && (i >= len(snaps) || !snaps[i].alive) {
			continue
		}
		name := proxy.Name()
		st := s.states[name]
		avoided := IsProxyAvoided(name)
		blocked := s.serviceUnusableLocked(name, now)
		if st != nil && !avoided && !blocked {
			if usage := st.decayedUsage(now); usage > bestUsage {
				bestUsage = usage
				bestName = name
			}
		}
		score := s.scoreOfSnapLocked(proxy, snaps[i].delay, st, now)
		if blocked {
			if score < blockedScore {
				blockedScore = score
				blockedScoreName = name
			}
			continue
		}
		if avoided {
			if score < avoidedScore {
				avoidedScore = score
				avoidedScoreName = name
			}
			continue
		}
		if score < bestScore {
			bestScore = score
			bestScoreName = name
		}
	}
	if bestName != "" {
		return bestName
	}
	if bestScoreName != "" {
		return bestScoreName
	}
	if avoidedScoreName != "" {
		return avoidedScoreName
	}
	return blockedScoreName
}

// Snapshot returns a read-only view of the group's scoring and service-probe
// state for UI rendering and API diagnostics.
func (s *Smart) Snapshot() SmartSnapshot {
	proxies := s.GetProxies(false)
	now := time.Now()
	ranked := s.rankedCandidates(proxies, now)

	pinMode := "site"
	if s.serviceGroupPin() {
		pinMode = "group"
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	members := make(map[string]SmartMemberSnapshot, len(ranked))
	for _, item := range ranked {
		name := item.proxy.Name()
		st := s.states[name]
		var region string
		if v, ok := s.verdicts[name]; ok && v.known && now.Sub(v.at) <= serviceVerdictTTL {
			region = v.region
		}
		members[name] = SmartMemberSnapshot{
			Score:    int(math.Round(item.score)),
			Verified: item.verified,
			Blocked:  item.blocked,
			Region:   region,
			Cooling:  st != nil && st.penalized(now),
			Avoided:  item.avoided,
		}
	}
	return SmartSnapshot{
		Service: s.service,
		Pin:     pinMode,
		Probing: s.probing,
		Members: members,
	}
}

// servicePick returns the member a service group fixes on next: the newest
// success still inside the preferred band, else the best band member at cold
// start. It shares preferredBandPick with the connection path so the panel,
// Unwrap and the routing agree on one member.
func (s *Smart) servicePick(proxies []C.Proxy, now time.Time) *smartCandidate {
	ranked := s.rankedCandidates(proxies, now)
	if len(ranked) == 0 {
		return nil
	}
	s.mu.RLock()
	var siteProxies map[string]*smartSiteEntry
	stickyName := ""
	if record := s.sites[s.service]; record != nil {
		siteProxies = record.proxies
		stickyName = record.sticky
	}
	pick, ok := preferredBandPickRaw(ranked, siteProxies, stickyName, now, true, true)
	if !ok {
		pick, ok = siteSRTTPickRaw(ranked, siteProxies, now, func(item smartCandidate) bool {
			return item.alive && !item.blocked && !item.avoided
		})
	}
	s.mu.RUnlock()
	if !ok {
		return nil
	}
	return &ranked[pick]
}

// smartNodeFailure reports whether a first-write error is evidence against the
// node. Caller-side cancellation and unsupported capabilities say nothing about
// the node's health; a deadline here has no caller context to inspect, so it is
// treated as a node failure.
func smartNodeFailure(err error) bool {
	return err != nil &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, C.ErrNotSupport)
}

// smartDialFailure reports whether a dial error is evidence against the node.
// Only an explicit caller cancellation (context.Canceled on the parent context)
// or ErrNotSupport absolves the node. A deadline exceeded during a dial—whether
// from the per-attempt sub-timeout or from a black-hole node exhausting the
// tunnel's dial timeout—is a node failure so the node enters cooldown and
// future requests switch away.
func smartDialFailure(parentCtx context.Context, err error) bool {
	if err == nil || errors.Is(err, C.ErrNotSupport) {
		return false
	}
	if parentCtx != nil && errors.Is(parentCtx.Err(), context.Canceled) {
		return false
	}
	return true
}

// dialAttemptContext derives a per-attempt sub-timeout from parentCtx so a
// single black-hole candidate cannot consume the entire tunnel dial deadline
// and prevent fallback to remaining candidates.
func dialAttemptContext(parentCtx context.Context, attempt, limit int) (context.Context, context.CancelFunc) {
	deadline, hasDeadline := parentCtx.Deadline()
	if !hasDeadline {
		return parentCtx, func() {}
	}
	remaining := time.Until(deadline)
	if remaining <= 0 || attempt >= limit-1 || remaining <= smartDialMinBudget {
		return parentCtx, func() {}
	}
	var budget time.Duration
	if attempt == 0 {
		budget = remaining * 3 / 5
		if budget > smartDialFirstMaxBudget {
			budget = smartDialFirstMaxBudget
		}
	} else {
		left := limit - attempt
		budget = remaining / time.Duration(left)
	}
	if budget < smartDialMinBudget {
		budget = smartDialMinBudget
	}
	if budget >= remaining {
		return parentCtx, func() {}
	}
	return context.WithTimeout(parentCtx, budget)
}

func (s *Smart) wrapDialedConn(conn C.Conn, proxy C.Proxy, metadata *C.Metadata, dialDone time.Time, dialLatency time.Duration, siteGen uint64, trace *smartDiagDial) C.Conn {
	s.reportUsed(proxy.Name())
	conn.AppendToChains(s)

	if N.NeedHandshake(conn) {
		seqBefore := s.successSeq.Load()
		conn = callback.NewFirstWriteCallBackConn(conn, func(err error) {
			if err == nil {
				s.onDialSuccess()
				return
			}
			if smartNodeFailure(err) {
				// EarlyConn handshake failures happen on first write after
				// DialContext already returned; record node failure so tunnel
				// retries immediately pick a different candidate.
				s.reportFailure(proxy.Name(), metadata, time.Since(dialDone), s.failureCorroborated(seqBefore, err))
				s.onDialFailed(proxy.Type(), err, s.healthCheck)
			}
			if trace != nil {
				out := "fail"
				cls := diagErrClass(err)
				if cls == "cancelled" {
					out = "cancel"
				}
				trace.emitConnFailure(out, cls, diagMs(time.Since(trace.start)))
			}
		})
	}
	wrapped := newSmartConn(conn, s, proxy.Name(), metadata, dialDone, dialLatency, siteGen)
	if sc, ok := wrapped.(*smartConn); ok {
		sc.diag = trace
	}
	return wrapped
}

type hedgeResult struct {
	idx           int
	proxy         C.Proxy
	conn          C.Conn
	err           error
	doneAt        time.Time
	latency       time.Duration
	successBefore uint64
}

// dialHedged dials candidates[0], and if it stays silent past hedgeDelay,
// concurrently dials candidates[1] so slow or black-holed nodes fail over in
// sub-second time. The loser is canceled and closed if it finishes late.
func (s *Smart) dialHedged(ctx context.Context, metadata *C.Metadata, first, second C.Proxy, hedgeDelay time.Duration, siteGen uint64, trace *smartDiagDial) (C.Conn, C.Proxy, error, bool) {
	attemptCtx1, cancel1 := dialAttemptContext(ctx, 0, smartDialRetryLimit)
	ch := make(chan hedgeResult, 2)

	dialOne := func(idx int, dialCtx context.Context, p C.Proxy) {
		attemptIdx := trace.beginAttempt(p.Name())
		start := time.Now()
		seqBefore := s.successSeq.Load()
		conn, err := p.DialContext(dialCtx, metadata)
		done := time.Now()
		lat := done.Sub(start)
		if lat < 0 {
			lat = 0
		}
		trace.finishAttempt(attemptIdx, lat, err)
		ch <- hedgeResult{idx: idx, proxy: p, conn: conn, err: err, doneAt: done, latency: lat, successBefore: seqBefore}
	}

	go dialOne(0, attemptCtx1, first)

	timer := time.NewTimer(hedgeDelay)
	defer timer.Stop()

	var cancel2 context.CancelFunc
	hedged := false

	select {
	case res := <-ch:
		cancel1()
		if res.err == nil {
			return s.wrapDialedConn(res.conn, res.proxy, metadata, res.doneAt, res.latency, siteGen, trace), res.proxy, nil, false
		}
		if smartDialFailure(ctx, res.err) {
			s.reportFailure(res.proxy.Name(), metadata, res.latency, s.failureCorroborated(res.successBefore, res.err))
		}
		return nil, res.proxy, res.err, false
	case <-timer.C:
		if ctx.Err() != nil {
			cancel1()
			return nil, first, ctx.Err(), false
		}
		hedged = true
		trace.markHedged(hedgeDelay)
		var attemptCtx2 context.Context
		attemptCtx2, cancel2 = dialAttemptContext(ctx, 1, smartDialRetryLimit)
		go dialOne(1, attemptCtx2, second)
	case <-ctx.Done():
		cancel1()
		return nil, first, ctx.Err(), false
	}

	defer func() {
		cancel1()
		if cancel2 != nil {
			cancel2()
		}
	}()

	var lastErr error
	var lastProxy C.Proxy
	for completed := 0; completed < 2; completed++ {
		res := <-ch
		if res.err == nil {
			connSiteGen := siteGen
			// Cancel the slower branch and drain/close its connection if it arrives.
			if res.idx == 0 && cancel2 != nil {
				cancel2()
			} else if res.idx == 1 {
				cancel1()
				// Backup takeover: move the site to the working policy immediately
				// and advance takeoverGen so any in-flight connection on the slow
				// primary cannot reclaim the site using a faster historical score.
				connSiteGen = s.reportHedgeTakeover(first.Name(), second.Name(), metadata)
			}
			if completed == 0 {
				go func() {
					other := <-ch
					if other.conn != nil {
						_ = other.conn.Close()
					}
				}()
			}
			return s.wrapDialedConn(res.conn, res.proxy, metadata, res.doneAt, res.latency, connSiteGen, trace), res.proxy, nil, hedged
		}
		lastErr = res.err
		lastProxy = res.proxy
		if smartDialFailure(ctx, res.err) {
			s.reportFailure(res.proxy.Name(), metadata, res.latency, s.failureCorroborated(res.successBefore, res.err))
		}
	}
	return nil, lastProxy, lastErr, hedged
}

// DialContext implements C.ProxyAdapter
func (s *Smart) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	trace := s.newSmartDiagDial(metadata, "tcp")
	candidates, canHedge, firstScore, siteGen := s.selectDialCandidatesDiag(metadata, true, false, trace)

	var lastErr error
	var lastProxy C.Proxy
	attempts := 0

	if canHedge && len(candidates) >= 2 && ctx.Err() == nil {
		hedgeDelay := smartHedgeDelayFn(firstScore)
		conn, proxy, err, hedged := s.dialHedged(ctx, metadata, candidates[0], candidates[1], hedgeDelay, siteGen, trace)
		if err == nil {
			return conn, nil
		}
		lastErr = err
		lastProxy = proxy
		if hedged {
			attempts = 2
			candidates = candidates[2:]
		} else {
			attempts = 1
			candidates = candidates[1:]
		}
	}

	for _, proxy := range candidates {
		if err := ctx.Err(); err != nil {
			if lastErr == nil {
				lastErr = err
			}
			break
		}

		attemptIdx := trace.beginAttempt(proxy.Name())
		attemptCtx, cancel := dialAttemptContext(ctx, attempts, smartDialRetryLimit)
		dialStart := time.Now()
		seqBefore := s.successSeq.Load()
		conn, err := proxy.DialContext(attemptCtx, metadata)
		cancel()
		if err != nil {
			elapsed := time.Since(dialStart)
			trace.finishAttempt(attemptIdx, elapsed, err)
			lastErr = err
			lastProxy = proxy
			attempts++
			if smartDialFailure(ctx, err) {
				s.reportFailure(proxy.Name(), metadata, elapsed, s.failureCorroborated(seqBefore, err))
			} else {
				s.clearPendingPick(metadata, proxy.Name())
			}
			if ctx.Err() != nil {
				break
			}
			if attempts >= smartDialRetryLimit {
				break
			}
			log.Debugln("[Smart] %s dial via %s failed: %v, fallback to next candidate", s.Name(), proxy.Name(), err)
			continue
		}
		dialDone := time.Now()
		dialLatency := dialDone.Sub(dialStart)
		if dialLatency < 0 {
			dialLatency = 0
		}
		trace.finishAttempt(attemptIdx, dialLatency, nil)

		return s.wrapDialedConn(conn, proxy, metadata, dialDone, dialLatency, siteGen, trace), nil
	}

	if lastErr == nil {
		lastErr = errors.New("smart: no available proxy")
	} else if lastProxy != nil && smartDialFailure(ctx, lastErr) {
		s.onDialFailed(lastProxy.Type(), lastErr, s.healthCheck)
	}
	if trace != nil {
		out := "fail"
		if ctx.Err() == context.Canceled || errors.Is(lastErr, context.Canceled) {
			out = "cancel"
		}
		trace.emitConnFailure(out, diagErrClass(lastErr), diagMs(time.Since(trace.start)))
	}
	return nil, lastErr
}

// ListenPacketContext implements C.ProxyAdapter
func (s *Smart) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	trace := s.newSmartDiagDial(metadata, "udp")
	candidates, _, _, siteGen := s.selectDialCandidatesDiag(metadata, true, true, trace)

	var lastErr error
	var lastProxy C.Proxy
	attempts := 0
	for _, proxy := range candidates {
		if !proxy.SupportUDP() {
			continue
		}
		if err := ctx.Err(); err != nil {
			if lastErr == nil {
				lastErr = err
			}
			break
		}

		attemptIdx := trace.beginAttempt(proxy.Name())
		attemptCtx, cancel := dialAttemptContext(ctx, attempts, smartDialRetryLimit)
		listenStart := time.Now()
		seqBefore := s.successSeq.Load()
		pc, err := proxy.ListenPacketContext(attemptCtx, metadata)
		cancel()
		if err != nil {
			elapsed := time.Since(listenStart)
			trace.finishAttempt(attemptIdx, elapsed, err)
			lastErr = err
			lastProxy = proxy
			attempts++
			if smartDialFailure(ctx, err) {
				s.reportFailure(proxy.Name(), metadata, elapsed, s.failureCorroborated(seqBefore, err))
			} else {
				s.clearPendingPick(metadata, proxy.Name())
			}
			if ctx.Err() != nil {
				break
			}
			if attempts >= smartDialRetryLimit {
				break
			}
			log.Debugln("[Smart] %s udp via %s failed: %v, fallback to next candidate", s.Name(), proxy.Name(), err)
			continue
		}

		listenDone := time.Now()
		listenLatency := listenDone.Sub(listenStart)
		if listenLatency < 0 {
			listenLatency = 0
		}
		trace.finishAttempt(attemptIdx, listenLatency, nil)
		s.reportUsed(proxy.Name())
		pc.AppendToChains(s)
		wrapped := newSmartPacketConn(pc, s, proxy.Name(), metadata, listenDone, listenLatency, siteGen)
		if sc, ok := wrapped.(*smartPacketConn); ok {
			sc.diag = trace
		}
		return wrapped, nil
	}

	if lastErr == nil {
		if trace != nil {
			trace.emitConnFailure("fail", "no_udp", diagMs(time.Since(trace.start)))
		}
		return nil, C.ErrNotSupport
	}
	if lastProxy != nil && smartDialFailure(ctx, lastErr) {
		s.onDialFailed(lastProxy.Type(), lastErr, s.healthCheck)
	}
	if trace != nil {
		out := "fail"
		if ctx.Err() == context.Canceled || errors.Is(lastErr, context.Canceled) {
			out = "cancel"
		}
		trace.emitConnFailure(out, diagErrClass(lastErr), diagMs(time.Since(trace.start)))
	}
	return nil, lastErr
}

// SupportUDP implements C.ProxyAdapter
func (s *Smart) SupportUDP() bool {
	if s.disableUDP {
		return false
	}
	for _, proxy := range s.GetProxies(false) {
		if proxy != nil && proxy.SupportUDP() {
			return true
		}
	}
	return false
}

// IsL3Protocol implements C.ProxyAdapter
func (s *Smart) IsL3Protocol(metadata *C.Metadata) bool {
	proxy := s.representativeProxy(metadata, false)
	if proxy == nil {
		return false
	}
	return proxy.IsL3Protocol(metadata)
}

// Unwrap implements C.ProxyAdapter
func (s *Smart) Unwrap(metadata *C.Metadata, touch bool) C.Proxy {
	if proxy := s.representativeProxy(metadata, touch); proxy != nil {
		return proxy
	}
	return s.EmptyFallback()
}

// representativeProxy returns the deterministic policy that stands for the
// group: the pinned policy when it is still a member, otherwise for a service
// group the member it fixes on, otherwise the best-scored alive policy,
// otherwise the best-scored policy. Capability queries and Unwrap use it so
// the answer never depends on a random pick.
func (s *Smart) representativeProxy(metadata *C.Metadata, touch bool) C.Proxy {
	proxies := s.GetProxies(touch)
	if len(proxies) == 0 {
		return nil
	}

	now := time.Now()
	ranked := s.rankedCandidates(proxies, now)
	if len(ranked) == 0 {
		return nil
	}

	s.mu.RLock()
	pinned := s.selected
	s.mu.RUnlock()

	if pinned != "" {
		for _, item := range ranked {
			if item.proxy.Name() == pinned {
				return item.proxy
			}
		}
	}
	if s.serviceGroupPin() {
		if item := s.servicePick(proxies, now); item != nil {
			return item.proxy
		}
	}
	for _, item := range ranked {
		if item.alive && !item.blocked && !item.avoided {
			return item.proxy
		}
	}
	for _, item := range ranked {
		if item.alive && !item.blocked {
			return item.proxy
		}
	}
	return ranked[0].proxy
}

// MarshalJSON implements C.ProxyAdapter
func (s *Smart) MarshalJSON() ([]byte, error) {
	all := []string{}
	for _, proxy := range s.GetProxies(false) {
		all = append(all, proxy.Name())
	}
	emptyFallbackName := ""
	if ef := s.EmptyFallback(); ef != nil {
		emptyFallbackName = ef.Name()
	}
	snap := s.Snapshot()
	payload := map[string]any{
		"type":           s.Type().String(),
		"now":            s.Now(),
		"all":            all,
		"testUrl":        s.testUrl,
		"expectedStatus": s.expectedStatus,
		"fixed":          s.fixedName(),
		"hidden":         s.Hidden(),
		"icon":           s.Icon(),
		"emptyFallback":  emptyFallbackName,
		"smart":          snap,
	}
	return json.Marshal(payload)
}

func (s *Smart) fixedName() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.selected
}

func (s *Smart) Set(name string) error {
	for _, proxy := range s.GetProxies(false) {
		if proxy.Name() == name {
			s.ForceSet(name)
			return nil
		}
	}
	return errors.New("proxy not exist")
}

func (s *Smart) ForceSet(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.selected = name
}

func (s *Smart) Providers() []P.ProxyProvider {
	return s.providers
}

func (s *Smart) Proxies() []C.Proxy {
	return s.GetProxies(false)
}

func (s *Smart) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (map[string]uint16, error) {
	return s.GroupBase.URLTest(ctx, s.testUrl, expectedStatus)
}

func (s *Smart) healthCheck() {
	s.GroupBase.healthCheck()
	proxies := s.GetProxies(false)
	s.ensureStatesLoaded(proxies)
	now := time.Now()
	snaps := snapshotProxyHealth(proxies, s.testUrl)
	alive := make(map[string]bool, len(proxies))
	current := make(map[string]struct{}, len(proxies))
	for i, proxy := range proxies {
		if proxy == nil {
			continue
		}
		name := proxy.Name()
		current[name] = struct{}{}
		alive[name] = snaps[i].alive
	}
	s.mu.Lock()
	for name, st := range s.states {
		if _, ok := current[name]; !ok {
			delete(s.states, name)
			continue
		}
		if alive[name] {
			st.observeSuccess(now)
			delete(s.failedWitnesses, name)
			if st.failures > 0 || st.successes > 0 {
				s.markStateDirtyLocked()
			}
		}
	}
	for name := range s.failedWitnesses {
		if _, ok := current[name]; !ok {
			delete(s.failedWitnesses, name)
		}
	}
	for _, record := range s.sites {
		if record == nil || record.sticky == "" {
			continue
		}
		if _, ok := current[record.sticky]; ok && !alive[record.sticky] {
			record.sticky = ""
		}
	}
	for name := range s.priorityCache {
		if _, ok := current[name]; !ok {
			delete(s.priorityCache, name)
		}
	}
	s.invalidateRankCacheLocked()
	s.mu.Unlock()

	s.maybeProbeService(proxies)
}

// maybeWakeupHealthCheck triggers an async URL test when a lazy group wakes up
// without any measured member delays, so cold-start traffic does not stay
// trapped on the first randomly sampled node for up to 10 minutes.
func (s *Smart) maybeWakeupHealthCheck(proxies []C.Proxy, snaps []proxyHealthSnap, now time.Time) {
	if len(proxies) == 0 || len(s.providers) == 0 {
		return
	}
	hasMeasured := false
	for _, snap := range snaps {
		if snap.delay != 0 && snap.delay != 0xffff {
			hasMeasured = true
			break
		}
	}
	if hasMeasured {
		return
	}
	s.mu.Lock()
	if !s.lastWakeup.IsZero() && now.Sub(s.lastWakeup) < smartWakeupCooldown {
		s.mu.Unlock()
		return
	}
	s.lastWakeup = now
	s.mu.Unlock()

	go s.healthCheck()
}

type smartCandidate struct {
	proxy    C.Proxy
	score    float64
	alive    bool
	blocked  bool // probe verdict or repeated failures say this member cannot serve the service
	verified bool // a decidable probe confirmed this member can serve the service
	avoided  bool // user temporarily marked this proxy avoided in automatic groups
	// hasRealSample reports whether real connection traffic has ever fed this
	// member's EWMA; exploration prefers members without it.
	hasRealSample bool
}

// siteStatus classifies a policy for one destination using a snapshot of the
// group's site memory. A hit widens the preferred gap, a miss keeps the policy
// out of the first pick.
func siteStatus(entries map[string]smartSiteEntry, name string, now time.Time) (hit, miss bool) {
	if entries == nil {
		return false, false
	}
	entry, ok := entries[name]
	if !ok {
		return false, false
	}
	return siteEntryStatus(entry, now)
}

func siteStatusRaw(entries map[string]*smartSiteEntry, name string, now time.Time) (hit, miss bool) {
	if entries == nil {
		return false, false
	}
	entry, ok := entries[name]
	if !ok || entry == nil {
		return false, false
	}
	return siteEntryStatus(*entry, now)
}

func siteEntryStatus(entry smartSiteEntry, now time.Time) (hit, miss bool) {
	successFresh := !entry.lastSuccess.IsZero() && now.Sub(entry.lastSuccess) < smartSiteMemoryTTL
	failureFresh := !entry.lastFailure.IsZero() && now.Sub(entry.lastFailure) < smartSiteFailureTTL
	slowFresh := !entry.lastSlow.IsZero() && now.Sub(entry.lastSlow) < smartSiteSlowTTL
	var badAt time.Time
	if failureFresh {
		badAt = entry.lastFailure
	}
	if slowFresh && (!failureFresh || entry.lastSlow.After(badAt)) {
		badAt = entry.lastSlow
	}
	badFresh := failureFresh || slowFresh
	hit = successFresh && (!badFresh || entry.lastSuccess.After(badAt))
	miss = badFresh && !hit
	return hit, miss
}

func siteHasFreshHit(entries map[string]*smartSiteEntry, now time.Time) bool {
	for _, entry := range entries {
		if entry == nil {
			continue
		}
		if hit, _ := siteEntryStatus(*entry, now); hit {
			return true
		}
	}
	return false
}

// stickySitePick returns the preferred member with the newest success among
// the given band; used as the fallback tie-break inside preferredBandPick.
func stickySitePick(ranked []smartCandidate, preferred []int, entries map[string]smartSiteEntry, now time.Time) (int, bool) {
	sticky := -1
	var newest time.Time
	for _, idx := range preferred {
		name := ranked[idx].proxy.Name()
		if hit, _ := siteStatus(entries, name, now); !hit {
			continue
		}
		if success := entries[name].lastSuccess; sticky < 0 || success.After(newest) {
			sticky, newest = idx, success
		}
	}
	return sticky, sticky >= 0
}

func stickySitePickRaw(ranked []smartCandidate, preferred []int, entries map[string]*smartSiteEntry, now time.Time) (int, bool) {
	sticky := -1
	var newest time.Time
	for _, idx := range preferred {
		name := ranked[idx].proxy.Name()
		if hit, _ := siteStatusRaw(entries, name, now); !hit {
			continue
		}
		if success := entries[name].lastSuccess; sticky < 0 || success.After(newest) {
			sticky, newest = idx, success
		}
	}
	return sticky, sticky >= 0
}

// preferredBandPick returns the first choice among the policies inside the
// preferred band around the best usable score. Kept with value-map signature
// for direct unit tests.
func preferredBandPick(ranked []smartCandidate, entries map[string]smartSiteEntry, now time.Time, sticky, deterministic bool) (int, bool) {
	var raw map[string]*smartSiteEntry
	if len(entries) > 0 {
		raw = make(map[string]*smartSiteEntry, len(entries))
		for k, v := range entries {
			entry := v
			raw[k] = &entry
		}
	}
	return preferredBandPickRaw(ranked, raw, "", now, sticky, deterministic)
}

// stickySiteHitPickRaw returns the record's current site member while it is
// eligible and has a fresh hit, else the eligible member with the newest hit.
// A working site member stays until it fails or becomes ineligible, regardless
// of how much faster another member probes.
func stickySiteHitPickRaw(ranked []smartCandidate, entries map[string]*smartSiteEntry, stickyName string, now time.Time, usable func(smartCandidate) bool) (int, bool) {
	if len(entries) == 0 {
		return -1, false
	}
	if stickyName != "" {
		for i, item := range ranked {
			if item.proxy.Name() != stickyName || !usable(item) {
				continue
			}
			entry := entries[stickyName]
			if entry == nil {
				break
			}
			if hit, _ := siteEntryStatus(*entry, now); hit {
				return i, true
			}
			break
		}
	}
	best := -1
	var newest time.Time
	for i, item := range ranked {
		if !usable(item) {
			continue
		}
		entry := entries[item.proxy.Name()]
		if entry == nil {
			continue
		}
		if hit, _ := siteEntryStatus(*entry, now); !hit {
			continue
		}
		if best < 0 || entry.lastSuccess.After(newest) {
			best, newest = i, entry.lastSuccess
		}
	}
	return best, best >= 0
}

// siteSRTTPickRaw chooses the candidate with the lowest fresh per-site RTT
// among those allowed; used when the site memory cannot produce a non-miss
// member and global scores would otherwise ignore which node actually served
// this destination well.
func siteSRTTPickRaw(ranked []smartCandidate, entries map[string]*smartSiteEntry, now time.Time, allowed func(smartCandidate) bool) (int, bool) {
	if len(entries) == 0 {
		return -1, false
	}
	best := -1
	bestSRTT := math.MaxFloat64
	for i, item := range ranked {
		if !allowed(item) {
			continue
		}
		entry := entries[item.proxy.Name()]
		srtt, ok := entry.siteSRTT(now)
		if !ok {
			continue
		}
		if best < 0 || srtt < bestSRTT {
			best, bestSRTT = i, srtt
		}
	}
	return best, best >= 0
}

// preferredBandPickRaw performs band selection directly over the group's site
// map under RLock without allocating a copied map per connection.
func preferredBandPickRaw(ranked []smartCandidate, entries map[string]*smartSiteEntry, stickyName string, now time.Time, sticky, deterministic bool) (int, bool) {
	verifiedUsable := false
	for _, item := range ranked {
		if !item.alive || item.blocked || item.avoided || !item.verified {
			continue
		}
		if _, miss := siteStatusRaw(entries, item.proxy.Name(), now); miss {
			continue
		}
		verifiedUsable = true
		break
	}
	usable := func(item smartCandidate) bool {
		if !item.alive || item.blocked || item.avoided {
			return false
		}
		if verifiedUsable && !item.verified {
			return false
		}
		_, miss := siteStatusRaw(entries, item.proxy.Name(), now)
		return !miss
	}
	if sticky {
		if member, ok := stickySiteHitPickRaw(ranked, entries, stickyName, now, usable); ok {
			return member, true
		}
	}

	best := 0.0
	hasBest := false
	for _, item := range ranked {
		if !usable(item) {
			continue
		}
		best = item.score
		hasBest = true
		break
	}
	if !hasBest {
		return -1, false
	}

	baseGap := math.Max(best*smartPreferredGapRatio, smartPreferredGapMin)
	var preferredStack [16]int
	preferred := preferredStack[:0]
	for i, item := range ranked {
		if !usable(item) {
			continue
		}
		hit, _ := siteStatusRaw(entries, item.proxy.Name(), now)
		gap := baseGap
		if hit {
			gap = math.Max(best*smartSitePreferredGap, smartPreferredGapMin)
		}
		if item.score <= best+gap {
			preferred = append(preferred, i)
		}
	}
	if len(preferred) == 0 {
		return -1, false
	}
	if sticky {
		if member, ok := stickySitePickRaw(ranked, preferred, entries, now); ok {
			return member, true
		}
	}
	if deterministic {
		return preferred[0], true
	}
	return preferred[rand.Intn(len(preferred))], true
}

// sameProxyList reports whether both slices share a backing array. GroupBase
// rebuilds its proxy slice when a provider version changes, so backing-array
// identity notices membership updates without comparing every element.
func sameProxyList(a, b []C.Proxy) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

// rankedCandidates returns the group's members ordered by score. The result is
// cached for smartRankCacheTTL and shared between connections; callers must
// treat it as read-only.
func (s *Smart) rankedCandidates(proxies []C.Proxy, now time.Time) []smartCandidate {
	s.ensureStatesLoaded(proxies)
	avoidVer := AvoidVersion()
	s.mu.RLock()
	if cache := s.rankCache; cache != nil &&
		cache.gen == s.rankGen &&
		cache.avoidVer == avoidVer &&
		now.Sub(cache.builtAt) < smartRankCacheTTL &&
		sameProxyList(cache.proxies, proxies) {
		ranked := cache.ranked
		s.mu.RUnlock()
		return ranked
	}
	gen := s.rankGen
	s.mu.RUnlock()

	// Snapshot each proxy's health outside s.mu to maintain lock ordering.
	snaps := snapshotProxyHealth(proxies, s.testUrl)
	s.maybeWakeupHealthCheck(proxies, snaps, now)

	// Precompute priority factors if any rules exist and cache misses occur.
	var factors []float64
	if len(s.priority) > 0 {
		factors = s.resolvePriorityFactors(proxies)
	}

	s.mu.RLock()
	candidates := make([]smartCandidate, 0, len(proxies))
	for i, proxy := range proxies {
		if proxy == nil {
			continue
		}
		name := proxy.Name()
		st := s.states[name]
		factor := 1.0
		if factors != nil {
			factor = factors[i]
		}
		fallback := smartSyntheticFallback(proxy, s.testUrl, snaps[i].delay)
		score := fallback * factor
		if st != nil {
			score = st.scored(fallback, factor, now)
		}
		candidates = append(candidates, smartCandidate{
			proxy:         proxy,
			score:         score,
			alive:         snaps[i].alive,
			blocked:       s.serviceUnusableLocked(name, now),
			verified:      s.serviceVerifiedLocked(name, now),
			avoided:       IsProxyAvoided(name),
			hasRealSample: st != nil && st.score > 0,
		})
	}
	s.mu.RUnlock()

	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].score < candidates[j].score
	})

	s.mu.Lock()
	if s.rankGen == gen && AvoidVersion() == avoidVer {
		s.rankCache = &smartRankCache{
			proxies:  proxies,
			builtAt:  now,
			gen:      gen,
			avoidVer: avoidVer,
			ranked:   candidates,
		}
	}
	s.mu.Unlock()
	return candidates
}

// resolvePriorityFactors returns the priority factor for each proxy, caching
// regex evaluations in s.priorityCache so regexp2 does not run on every cache rebuild.
func (s *Smart) resolvePriorityFactors(proxies []C.Proxy) []float64 {
	factors := make([]float64, len(proxies))
	var missingIdx []int

	s.mu.RLock()
	for i, proxy := range proxies {
		if proxy == nil {
			factors[i] = 1.0
			continue
		}
		if f, ok := s.priorityCache[proxy.Name()]; ok {
			factors[i] = f
		} else {
			missingIdx = append(missingIdx, i)
		}
	}
	s.mu.RUnlock()

	if len(missingIdx) == 0 {
		return factors
	}
	for _, idx := range missingIdx {
		factors[idx] = s.priorityFactor(proxies[idx].Name())
	}
	s.mu.Lock()
	if s.priorityCache == nil {
		s.priorityCache = make(map[string]float64, len(proxies))
	}
	for _, idx := range missingIdx {
		s.priorityCache[proxies[idx].Name()] = factors[idx]
	}
	s.mu.Unlock()
	return factors
}

// findFreshPendingPickLocked returns the shared in-flight pick for a new site
// when it is still fresh, healthy, and within the preferred band.
func (s *Smart) findFreshPendingPickLocked(ranked []smartCandidate, siteKey string, siteProxies map[string]*smartSiteEntry, now time.Time) (int, bool) {
	if siteKey == "" || len(s.sitePending) == 0 {
		return -1, false
	}
	pending, ok := s.sitePending[siteKey]
	if !ok || pending.proxy == "" || now.Sub(pending.at) >= smartPendingSiteTTL {
		return -1, false
	}
	if _, miss := siteStatusRaw(siteProxies, pending.proxy, now); miss {
		return -1, false
	}
	best := math.MaxFloat64
	pendingIdx := -1
	for i, item := range ranked {
		if !item.alive || item.blocked || item.avoided {
			continue
		}
		if _, miss := siteStatusRaw(siteProxies, item.proxy.Name(), now); miss {
			continue
		}
		if best == math.MaxFloat64 {
			best = item.score
		}
		if item.proxy.Name() == pending.proxy {
			pendingIdx = i
		}
	}
	if pendingIdx < 0 || best == math.MaxFloat64 {
		return -1, false
	}
	gap := math.Max(best*smartSitePreferredGap, smartPreferredGapMin)
	if ranked[pendingIdx].score <= best+gap {
		return pendingIdx, true
	}
	return -1, false
}

// pickFirstIndexLocked resolves the first candidate index using the group's
// pinned member, site memory, and preferred band. Callers must hold s.mu.RLock.
func (s *Smart) pickFirstIndexLocked(ranked []smartCandidate, siteKey string, now time.Time, allowExplore bool) (int, bool) {
	idx, pinned, _, _ := s.pickFirstIndexMetaLocked(ranked, siteKey, now, allowExplore)
	return idx, pinned
}

// pickFirstIndexMetaLocked also reports whether the pick came from an
// exploration slot or reused a fresh pending pick, for diagnostics.
// Callers must hold s.mu.RLock.
func (s *Smart) pickFirstIndexMetaLocked(ranked []smartCandidate, siteKey string, now time.Time, allowExplore bool) (idx int, pinned, explore, pending bool) {
	var siteProxies map[string]*smartSiteEntry
	stickyName := ""
	if siteKey != "" {
		if record := s.sites[siteKey]; record != nil {
			siteProxies = record.proxies
			stickyName = record.sticky
		}
	}

	if s.selected != "" {
		for i, item := range ranked {
			if item.proxy.Name() == s.selected {
				return i, true, false, false
			}
		}
	}

	hasHit := siteHasFreshHit(siteProxies, now)
	if !hasHit {
		if idx, ok := s.findFreshPendingPickLocked(ranked, siteKey, siteProxies, now); ok {
			return idx, false, false, true
		}
	}

	// Controlled exploration for general groups only when a site does not yet
	// have a steady exit, so active sites keep consistent egress IPs.
	if allowExplore && !hasHit && s.service == "" && len(ranked) > 1 && s.pickCounter.Add(1)%smartExploreEvery == 0 {
		if idx, ok := s.exploreCandidateLocked(ranked, siteProxies, now); ok {
			return idx, false, true, false
		}
	}

	// Steadier exits: keep a site on its working policy unless another candidate
	// is clearly faster (outside the widened site band).
	if pick, ok := preferredBandPickRaw(ranked, siteProxies, stickyName, now, true, s.serviceGroupPin()); ok {
		return pick, false, false, false
	}

	// A site whose members all carry fresh site misses still prefers the node
	// with the best observed RTT for that destination.
	if idx, ok := siteSRTTPickRaw(ranked, siteProxies, now, func(item smartCandidate) bool {
		return item.alive && !item.blocked && !item.avoided
	}); ok {
		return idx, false, false, false
	}

	// Fallback when every non-avoided live member has a site miss or all usable
	// members are avoided: prefer healthy non-avoided, then avoided, then blocked, then dead.
	for i, item := range ranked {
		if item.alive && !item.blocked && !item.avoided {
			return i, false, false, false
		}
	}
	for i, item := range ranked {
		if item.alive && !item.blocked {
			return i, false, false, false
		}
	}
	for i, item := range ranked {
		if item.alive {
			return i, false, false, false
		}
	}
	return 0, false, false, false
}

// exploreCandidateLocked selects an unsampled or near-top alive member outside
// the immediate winner so general groups can rediscover improved nodes without
// waiting for a full 10-minute decay cycle. Members with no real samples are
// preferred: their rank rests on a synthetic fallback alone, so an exploratory
// connection buys the most information there. Callers must hold s.mu.RLock.
func (s *Smart) exploreCandidateLocked(ranked []smartCandidate, siteProxies map[string]*smartSiteEntry, now time.Time) (int, bool) {
	limit := len(ranked)
	if limit > 8 {
		limit = 8
	}
	eligible := func(i int) bool {
		item := ranked[i]
		if !item.alive || item.blocked || item.avoided {
			return false
		}
		if _, miss := siteStatusRaw(siteProxies, item.proxy.Name(), now); miss {
			return false
		}
		st := s.states[item.proxy.Name()]
		return st == nil || !st.penalized(now)
	}
	var unsampled [8]int
	nu := 0
	var pool [8]int
	n := 0
	for i := 1; i < limit; i++ {
		if !eligible(i) {
			continue
		}
		pool[n] = i
		n++
		if !ranked[i].hasRealSample {
			unsampled[nu] = i
			nu++
		}
	}
	if nu > 0 {
		return unsampled[rand.Intn(nu)], true
	}
	// An unsampled member ranked below the near-top window would never be
	// explored; take the highest-ranked such member instead of a sampled one.
	for i := limit; i < len(ranked); i++ {
		if eligible(i) && !ranked[i].hasRealSample {
			return i, true
		}
	}
	if n == 0 {
		return -1, false
	}
	return pool[rand.Intn(n)], true
}

// selectDialCandidates picks at most smartDialRetryLimit candidates on the hot
// path (or all UDP-capable candidates up to the retry limit) without building
// an O(N) slice on large rosters.
func (s *Smart) selectDialCandidates(metadata *C.Metadata, touch, requireUDP bool) (candidates []C.Proxy, canHedge bool, firstScore float64, siteGen uint64) {
	return s.selectDialCandidatesDiag(metadata, touch, requireUDP, nil)
}

func (s *Smart) selectDialCandidatesDiag(metadata *C.Metadata, touch, requireUDP bool, trace *smartDiagDial) (candidates []C.Proxy, canHedge bool, firstScore float64, siteGen uint64) {
	proxies := s.GetProxies(touch)
	if len(proxies) == 0 {
		return nil, false, 0, 0
	}
	s.maybeProbeService(proxies)

	now := time.Now()
	ranked := s.rankedCandidates(proxies, now)
	if len(ranked) == 0 {
		return nil, false, 0, 0
	}
	siteKey := s.memoryKey(metadata)

	s.mu.RLock()
	firstPick, isPinned, explored, pendingUsed := s.pickFirstIndexMetaLocked(ranked, siteKey, now, !requireUDP)
	var hit, miss, hasHit, hasPending bool
	if siteKey != "" && firstPick >= 0 {
		if record := s.sites[siteKey]; record != nil {
			siteGen = record.takeoverGen
			hit, miss = siteStatusRaw(record.proxies, ranked[firstPick].proxy.Name(), now)
			hasHit = siteHasFreshHit(record.proxies, now)
		}
		if pending, ok := s.sitePending[siteKey]; ok && pending.proxy != "" && now.Sub(pending.at) < smartPendingSiteTTL {
			hasPending = true
		}
	}
	s.mu.RUnlock()

	// Concurrent connections opened to a new site share the same policy so the
	// site sees a steady egress IP from the first burst of requests.
	if siteKey != "" && !isPinned && !hasHit && !hasPending && firstPick >= 0 &&
		ranked[firstPick].alive && !ranked[firstPick].blocked && !ranked[firstPick].avoided {
		s.mu.Lock()
		var siteProxies map[string]*smartSiteEntry
		stickyName := ""
		if record := s.sites[siteKey]; record != nil {
			siteGen = record.takeoverGen
			siteProxies = record.proxies
			stickyName = record.sticky
		}
		if siteHasFreshHit(siteProxies, now) {
			if idx, ok := preferredBandPickRaw(ranked, siteProxies, stickyName, now, true, s.serviceGroupPin()); ok {
				firstPick = idx
				hit, miss = siteStatusRaw(siteProxies, ranked[firstPick].proxy.Name(), now)
			}
		} else if idx, ok := s.findFreshPendingPickLocked(ranked, siteKey, siteProxies, now); ok {
			firstPick = idx
		} else {
			s.setPendingPickLocked(siteKey, ranked[firstPick].proxy.Name(), now)
		}
		s.mu.Unlock()
	}

	order := make([]C.Proxy, 0, smartDialRetryLimit)
	var secondHealthy bool
	addIfEligible := func(idx int) bool {
		p := ranked[idx].proxy
		if requireUDP && !p.SupportUDP() {
			return false
		}
		if len(order) == 1 && ranked[idx].alive && !ranked[idx].blocked && !ranked[idx].avoided {
			secondHealthy = true
		}
		order = append(order, p)
		return len(order) >= smartDialRetryLimit
	}

	if firstPick >= 0 {
		first := ranked[firstPick]
		firstScore = first.score
		log.Debugln("[Smart] %s picked %s (score %.1fms, siteHit=%t, siteMiss=%t, verified=%t, avoided=%t, site=%q)",
			s.Name(), first.proxy.Name(), first.score, hit, miss, first.verified, first.avoided, siteKey)
		if addIfEligible(firstPick) {
			s.fillSmartDiagDecision(trace, ranked, siteKey, firstPick, hit, miss, hasHit, hasPending || pendingUsed, isPinned, explored, now)
			return order, false, firstScore, siteGen
		}
	}

	for i, item := range ranked {
		if i == firstPick || !item.alive || item.blocked || item.avoided || !item.verified {
			continue
		}
		if addIfEligible(i) {
			break
		}
	}
	if len(order) < smartDialRetryLimit {
		for i, item := range ranked {
			if i == firstPick || !item.alive || item.blocked || item.avoided || item.verified {
				continue
			}
			if addIfEligible(i) {
				break
			}
		}
	}
	if len(order) < smartDialRetryLimit {
		for i, item := range ranked {
			if i == firstPick || !item.alive || item.blocked || !item.avoided {
				continue
			}
			if addIfEligible(i) {
				break
			}
		}
	}
	if len(order) < smartDialRetryLimit {
		for i, item := range ranked {
			if i == firstPick || !item.alive || !item.blocked {
				continue
			}
			if addIfEligible(i) {
				break
			}
		}
	}
	if len(order) < smartDialRetryLimit {
		for i, item := range ranked {
			if i == firstPick || item.alive {
				continue
			}
			if addIfEligible(i) {
				break
			}
		}
	}

	// Only hedge on non-pinned, non-service-group-pin TCP dials when the second
	// candidate is healthy so service groups preserve strict single-IP affinity.
	canHedge = !requireUDP && !isPinned && !s.serviceGroupPin() && len(order) >= 2 && secondHealthy
	s.fillSmartDiagDecision(trace, ranked, siteKey, firstPick, hit, miss, hasHit, hasPending || pendingUsed, isPinned, explored, now)
	return order, canHedge, firstScore, siteGen
}

// orderedCandidates returns the full ordered list of policies to try for one
// request (preferred pick first, then remaining healthy verified, unverified,
// avoided, blocked, and dead policies). Kept for full-order callers and unit tests.
func (s *Smart) orderedCandidates(metadata *C.Metadata, touch bool) []C.Proxy {
	proxies := s.GetProxies(touch)
	if len(proxies) == 0 {
		return nil
	}
	s.maybeProbeService(proxies)

	now := time.Now()
	ranked := s.rankedCandidates(proxies, now)
	if len(ranked) == 0 {
		return nil
	}
	siteKey := s.memoryKey(metadata)

	s.mu.RLock()
	firstPick, _ := s.pickFirstIndexLocked(ranked, siteKey, now, false)
	var hit, miss bool
	if siteKey != "" && firstPick >= 0 {
		if record := s.sites[siteKey]; record != nil {
			hit, miss = siteStatusRaw(record.proxies, ranked[firstPick].proxy.Name(), now)
		}
	}
	s.mu.RUnlock()

	order := make([]C.Proxy, 0, len(ranked))
	if firstPick >= 0 {
		first := ranked[firstPick]
		order = append(order, first.proxy)
		log.Debugln("[Smart] %s picked %s (score %.1fms, siteHit=%t, siteMiss=%t, verified=%t, avoided=%t, site=%q)",
			s.Name(), first.proxy.Name(), first.score, hit, miss, first.verified, first.avoided, siteKey)
	}

	for i, item := range ranked {
		if i == firstPick || !item.alive || item.blocked || item.avoided || !item.verified {
			continue
		}
		order = append(order, item.proxy)
	}
	for i, item := range ranked {
		if i == firstPick || !item.alive || item.blocked || item.avoided || item.verified {
			continue
		}
		order = append(order, item.proxy)
	}
	for i, item := range ranked {
		if i == firstPick || !item.alive || item.blocked || !item.avoided {
			continue
		}
		order = append(order, item.proxy)
	}
	for i, item := range ranked {
		if i == firstPick || !item.alive || !item.blocked {
			continue
		}
		order = append(order, item.proxy)
	}
	for i, item := range ranked {
		if i == firstPick || item.alive {
			continue
		}
		order = append(order, item.proxy)
	}
	return order
}

// smartSyntheticFallback turns the last URL-test delay into the fallback
// latency. When the proxy exposes its per-URL test history, a thin history
// (one lucky test) is shrunk toward the unknown prior; proxies without a
// history interface keep the raw last delay, matching prior behavior.
func smartSyntheticFallback(proxy C.Proxy, testUrl string, delay uint16) float64 {
	if delay == 0xffff || delay == 0 {
		return smartUnknownScore
	}
	fallback := float64(delay)
	historyProxy, ok := proxy.(interface {
		DelayHistoryForTestUrl(url string) []C.DelayHistory
	})
	if !ok {
		return fallback
	}
	// Only successful tests count as evidence for the last delay; a history
	// of mostly failures ending in one lucky success is still thin.
	n := float64(0)
	for _, entry := range historyProxy.DelayHistoryForTestUrl(testUrl) {
		if entry.Delay > 0 {
			n++
		}
	}
	if n <= 0 {
		return fallback
	}
	if n > 20 {
		n = 20
	}
	w := smartShrinkWeight(n, smartSyntheticPseudo)
	return w*fallback + (1-w)*smartUnknownScore
}

// scoreOfSnapLocked scores one member using a pre-fetched delay snapshot.
// Callers must hold s.mu (read or write).
func (s *Smart) scoreOfSnapLocked(proxy C.Proxy, delay uint16, st *smartPolicyState, now time.Time) float64 {
	fallback := smartSyntheticFallback(proxy, s.testUrl, delay)
	name := ""
	if proxy != nil {
		name = proxy.Name()
	}
	factor := 1.0
	if len(s.priority) > 0 {
		if cached, ok := s.priorityCache[name]; ok {
			factor = cached
		} else {
			factor = s.priorityFactor(name)
		}
	}
	if st == nil {
		return fallback * factor
	}
	return st.scored(fallback, factor, now)
}

// scoreOf combines the policy's EWMA latency (seeded by URL test results) with
// its loss and failure penalties.
func (s *Smart) scoreOf(proxy C.Proxy, st *smartPolicyState, now time.Time) float64 {
	return s.scoreOfSnapLocked(proxy, proxy.LastDelayForTestUrl(s.testUrl), st, now)
}

func (s *Smart) priorityFactor(name string) float64 {
	for _, rule := range s.priority {
		if matched, _ := rule.pattern.MatchString(name); matched {
			return rule.factor
		}
	}
	return 1.0
}

func (s *Smart) stateOf(name string) *smartPolicyState {
	if s.states == nil {
		s.states = make(map[string]*smartPolicyState)
	}
	st, ok := s.states[name]
	if !ok {
		st = &smartPolicyState{}
		s.states[name] = st
	}
	return st
}

func (s *Smart) reportLatency(name string, metadata *C.Metadata, delayMs float64) {
	s.reportLatencyWithGen(name, metadata, delayMs, 0, false)
}

func (s *Smart) reportLatencyWithGen(name string, metadata *C.Metadata, delayMs float64, connSiteGen uint64, checkTakeover bool) {
	now := time.Now()
	s.successSeq.Add(1)
	s.mu.Lock()
	if delayMs < smartMinScore {
		delayMs = smartMinScore
	}
	st := s.stateOf(name)
	st.observeSuccess(now)
	// A response slower than smartSampleCap (e.g. LLM thinking / long-poll) is
	// more likely target server think time than node latency: keep site success
	// and the success count, but do not pollute the latency score.
	if delayMs <= smartSampleCap {
		st.observeLatency(delayMs, now)
	}
	s.markStateDirtyLocked()
	delete(s.failedWitnesses, name)
	if !checkTakeover || !s.supersededByTakeoverLocked(metadata, name, connSiteGen) {
		s.rememberSite(metadata, name, true, now)
		if delayMs <= smartSampleCap {
			s.observeSiteLatencyLocked(metadata, name, delayMs, now)
		}
	}
	s.mu.Unlock()
}

// revertSilentFailure retracts the silent-timeout failure when a slow backend
// eventually responds on the same connection. The response itself is counted
// once by reportLatencyWithGen immediately after this call.
func (s *Smart) revertSilentFailure(name string, metadata *C.Metadata) {
	now := time.Now()
	key := s.memoryKey(metadata)
	s.mu.Lock()
	if s.graceUntil.IsZero() || now.After(s.graceUntil) {
		s.retractSilentFailureLocked(name, key, now)
	}
	s.invalidateRankCacheLocked()
	s.mu.Unlock()
}

// reportHedgeTakeover moves a site immediately to the working backup policy and
// advances takeoverGen so an in-flight slow primary cannot reclaim the site
// based on a faster historical score.
func (s *Smart) reportHedgeTakeover(loserName, winnerName string, metadata *C.Metadata) uint64 {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	key := s.memoryKey(metadata)
	if key == "" {
		return 0
	}
	record := s.ensureSiteRecordLocked(key, now)
	if loserName != "" {
		loser := ensureSiteEntryLocked(record, loserName)
		loser.lastFailure = now
	}
	if winnerName != "" {
		winner := ensureSiteEntryLocked(record, winnerName)
		winner.lastSuccess = now
		s.setPendingPickLocked(key, winnerName, now)
		record.sticky = winnerName
		record.takeoverWinner = winnerName
	}
	record.takeoverGen++
	record.updated = now
	s.invalidateRankCacheLocked()
	return record.takeoverGen
}

// isSlowBackendService reports whether the group serves a slow-TTFB/slow-stream
// AI preset (e.g. openai, google-gemini) where 3s silent-fail and 1 MiB
// slow-transfer demotion would falsely rotate the egress IP during normal LLM
// thinking or token generation.
func (s *Smart) isSlowBackendService() bool {
	if s == nil || s.service == "" {
		return false
	}
	preset, ok := servicePresets[s.service]
	return ok && preset.slowBackend
}

// reportTransfer tracks how long the first 1 MiB of a continuous response takes
// for a site. When a policy repeatedly delivers much slower than the site's
// baseline (or absolute slow threshold), subsequent new connections switch away.
func (s *Smart) reportTransfer(name string, metadata *C.Metadata, elapsedMs float64, connSiteGen uint64) {
	if s.isSlowBackendService() || elapsedMs <= 0 || name == "" {
		return
	}
	key := s.memoryKey(metadata)
	if key == "" {
		return
	}
	now := time.Now()
	s.mu.Lock()
	if s.supersededByTakeoverLocked(metadata, name, connSiteGen) {
		s.mu.Unlock()
		return
	}
	record := s.ensureSiteRecordLocked(key, now)
	entry := ensureSiteEntryLocked(record, name)

	hasBaseline := record.bestTransferMs > 0 && !record.transferAt.IsZero() && now.Sub(record.transferAt) < smartSiteMemoryTTL
	prevBest := record.bestTransferMs
	slow := false
	if hasBaseline {
		slow = elapsedMs >= math.Max(record.bestTransferMs*smartSlowTransferRatio, smartSlowTransferFloorMs)
	} else {
		slow = elapsedMs >= smartSlowTransferAbsMs
	}

	demoted := false
	streak := 0
	if slow {
		entry.slowStreak++
		streak = entry.slowStreak
		if entry.slowStreak >= smartSlowTransferStreak {
			entry.lastSlow = now
			entry.slowStreak = 0
			demoted = true
			if record.sticky == name {
				record.sticky = ""
			}
			s.clearPendingPickLocked(key, name)
			s.invalidateRankCacheLocked()
		}
		record.updated = now
	} else {
		entry.slowStreak = 0
		if !hasBaseline {
			record.bestTransferMs = elapsedMs
		} else if elapsedMs < record.bestTransferMs {
			record.bestTransferMs = record.bestTransferMs*0.6 + elapsedMs*0.4
		} else {
			record.bestTransferMs = record.bestTransferMs*0.9 + elapsedMs*0.1
		}
		record.transferAt = now
		record.updated = now
	}
	s.mu.Unlock()

	if smartDiagEnabled.Load() {
		best := 0.0
		if hasBaseline {
			best = prevBest
		}
		emitSmartDiag(SmartDiagEvent{
			E:       "xfer",
			Group:   s.Name(),
			Service: s.service,
			Site:    key,
			Name:    name,
			XferMs:  diagRound(elapsedMs),
			BestMs:  diagRound(best),
			Slow:    slow,
			Streak:  streak,
			Demoted: demoted,
		})
	}
}

func (s *Smart) supersededByTakeoverLocked(metadata *C.Metadata, name string, connSiteGen uint64) bool {
	key := s.memoryKey(metadata)
	if key == "" {
		return false
	}
	record := s.sites[key]
	if record == nil || record.takeoverGen == 0 {
		return false
	}
	return record.takeoverGen > connSiteGen && record.takeoverWinner != name
}

func (s *Smart) setPendingPickLocked(key, name string, now time.Time) {
	if key == "" || name == "" {
		return
	}
	if s.sitePending == nil {
		s.sitePending = make(map[string]smartPendingPick)
	}
	if len(s.sitePending) >= smartSiteMemoryMaxSites {
		for k, v := range s.sitePending {
			if now.Sub(v.at) >= smartPendingSiteTTL {
				delete(s.sitePending, k)
			}
		}
	}
	s.sitePending[key] = smartPendingPick{proxy: name, at: now}
}

func (s *Smart) clearPendingPickLocked(key, name string) {
	if key == "" || len(s.sitePending) == 0 {
		return
	}
	if pending, ok := s.sitePending[key]; ok && (name == "" || pending.proxy == name) {
		delete(s.sitePending, key)
	}
}

func (s *Smart) clearPendingPick(metadata *C.Metadata, name string) {
	key := s.memoryKey(metadata)
	if key == "" {
		return
	}
	s.mu.Lock()
	s.clearPendingPickLocked(key, name)
	s.mu.Unlock()
}

func (s *Smart) reportFailure(name string, metadata *C.Metadata, elapsed time.Duration, corroborated bool) {
	s.reportFailureTracked(name, metadata, elapsed, corroborated, false)
}

func (s *Smart) reportFailureTracked(name string, metadata *C.Metadata, elapsed time.Duration, corroborated bool, retractable bool) {
	now := time.Now()
	siteKey := s.memoryKey(metadata)
	if corroborated {
		s.mu.Lock()
		if !s.graceUntil.IsZero() && now.Before(s.graceUntil) {
			s.mu.Unlock()
			return
		}
		retractableCount := 0
		if retractable {
			retractableCount = 1
		}
		s.bookFailureLocked(name, siteKey, now, 1, elapsed, retractableCount)
		s.invalidateRankCacheLocked()
		s.mu.Unlock()
		notifySmartSelectionChanged()
		return
	}
	var proxies []C.Proxy
	if s.GroupBase != nil {
		proxies = s.GetProxies(false)
	}
	s.mu.Lock()
	if !s.graceUntil.IsZero() && now.Before(s.graceUntil) {
		s.mu.Unlock()
		return
	}
	s.holdFailureLocked(name, siteKey, now, elapsed, retractable)
	var arb *smartArbitration
	if s.arb == nil || now.Sub(s.arb.started) >= 2*s.arbitrationProbeTimeout() {
		arb = s.startArbitrationLocked(name, proxies, now)
	}
	s.mu.Unlock()
	if arb != nil {
		go s.runArbitration(*arb)
	}
}

// invalidateRankCacheLocked forces the next connection to rebuild the ranking;
// the caller must hold s.mu (write lock).
func (s *Smart) invalidateRankCacheLocked() {
	s.rankGen++
	s.rankCache = nil
}

func (s *Smart) reportRetransmit(name string, delta sockstat.TCPStats, baseOK bool) {
	s.reportRetransmitWithMeta(name, nil, delta, baseOK)
}

func (s *Smart) reportRetransmitWithMeta(name string, metadata *C.Metadata, delta sockstat.TCPStats, baseOK bool) {
	if !baseOK {
		return
	}
	now := time.Now()
	ratio, hasLoss := delta.RetransmitRatio()
	hasRTT := delta.RTT > 0 || delta.RTTVar > 0
	if !hasLoss && !hasRTT {
		return
	}
	s.mu.Lock()
	st := s.stateOf(name)
	if hasLoss {
		st.observeLoss(ratio, now)
	}
	if hasRTT {
		st.observeSocketRTT(delta.RTT, delta.RTTVar, now)
	}
	s.markStateDirtyLocked()
	s.mu.Unlock()

	rttVarMs := float64(delta.RTTVar) / float64(time.Millisecond)
	if smartDiagEnabled.Load() && (hasLoss || rttVarMs > smartJitterBaseMs) {
		ev := SmartDiagEvent{
			E:        "tcp",
			Group:    s.Name(),
			Service:  s.service,
			Name:     name,
			Loss:     hasLoss,
			Ratio:    ratio,
			RTTMs:    diagRound(float64(delta.RTT) / float64(time.Millisecond)),
			RTTVarMs: diagRound(rttVarMs),
		}
		if metadata != nil {
			ev.Site = s.memoryKey(metadata)
		}
		emitSmartDiag(ev)
	}
}

func (s *Smart) reportUsed(name string) {
	now := time.Now()
	s.mu.Lock()
	s.stateOf(name).bumpUsage(now)
	s.mu.Unlock()
}

// serviceGroupPin reports whether the group fixes on one member for
// everything it routes: any service group unless pin: site reverts it to
// per-site memory.
func (s *Smart) serviceGroupPin() bool {
	return s.service != "" && !s.pinSite
}

// memoryKey is the key a connection's outcome records under. A group pin
// keeps one record for the whole service group, so the member that served
// any domain is pinned for them all; every other group remembers per
// destination site.
func (s *Smart) memoryKey(metadata *C.Metadata) string {
	if s.serviceGroupPin() {
		return s.service
	}
	return getKey(metadata)
}

func (s *Smart) ensureSiteRecordLocked(key string, now time.Time) *smartSiteRecord {
	if s.sites == nil {
		s.sites = make(map[string]*smartSiteRecord)
	}
	record, ok := s.sites[key]
	if !ok {
		if len(s.sites) >= smartSiteMemoryMaxSites {
			s.pruneSites(now)
		}
		if len(s.sites) >= smartSiteMemoryMaxSites {
			s.evictOldestSite()
		}
		record = &smartSiteRecord{proxies: make(map[string]*smartSiteEntry)}
		s.sites[key] = record
	}
	return record
}

func ensureSiteEntryLocked(record *smartSiteRecord, name string) *smartSiteEntry {
	entry, ok := record.proxies[name]
	if !ok {
		entry = &smartSiteEntry{}
		record.proxies[name] = entry
	}
	return entry
}

// rememberSite records the outcome that drives the group's site memory; the
// caller must hold s.mu (write lock).
func (s *Smart) rememberSite(metadata *C.Metadata, name string, success bool, now time.Time) {
	s.rememberSiteByKey(s.memoryKey(metadata), name, success, now)
}

func (s *Smart) rememberSiteByKey(key, name string, success bool, now time.Time) {
	if key == "" || name == "" {
		return
	}
	record := s.ensureSiteRecordLocked(key, now)
	entry := ensureSiteEntryLocked(record, name)
	if success {
		entry.lastSuccess = now
		s.clearPendingPickLocked(key, name)
		if record.sticky == "" {
			record.sticky = name
		} else if record.sticky != name {
			if current := record.proxies[record.sticky]; current == nil {
				record.sticky = name
			} else if hit, _ := siteEntryStatus(*current, now); !hit {
				record.sticky = name
			} else if s.serviceUnusableLocked(record.sticky, now) || IsProxyAvoided(record.sticky) ||
				(s.serviceVerifiedLocked(name, now) && !s.serviceVerifiedLocked(record.sticky, now)) {
				record.sticky = name
			}
		}
	} else {
		entry.lastFailure = now
		if record.sticky == name {
			record.sticky = ""
		}
	}
	record.updated = now
}

func (s *Smart) observeSiteLatencyLocked(metadata *C.Metadata, name string, delayMs float64, now time.Time) {
	key := s.memoryKey(metadata)
	if key == "" || name == "" {
		return
	}
	record := s.sites[key]
	if record == nil {
		return
	}
	entry := record.proxies[name]
	if entry == nil {
		return
	}
	entry.observeSiteLatency(delayMs, now)
}

// pruneSites drops records untouched for the success TTL, expired per-proxy
// entries, and records that became empty; the caller must hold s.mu (write lock).
func (s *Smart) pruneSites(now time.Time) {
	for key, pending := range s.sitePending {
		if now.Sub(pending.at) >= smartPendingSiteTTL {
			delete(s.sitePending, key)
		}
	}
	for key, record := range s.sites {
		if !record.updated.IsZero() && now.Sub(record.updated) > smartSiteMemoryTTL {
			delete(s.sites, key)
			continue
		}
		for name, entry := range record.proxies {
			successFresh := !entry.lastSuccess.IsZero() && now.Sub(entry.lastSuccess) < smartSiteMemoryTTL
			failureFresh := !entry.lastFailure.IsZero() && now.Sub(entry.lastFailure) < smartSiteFailureTTL
			slowFresh := !entry.lastSlow.IsZero() && now.Sub(entry.lastSlow) < smartSiteSlowTTL
			srttFresh := !entry.srttAt.IsZero() && now.Sub(entry.srttAt) < smartSiteMemoryTTL
			if !successFresh && !failureFresh && !slowFresh && !srttFresh {
				delete(record.proxies, name)
			}
		}
		if len(record.proxies) == 0 {
			delete(s.sites, key)
			continue
		}
		if record.sticky != "" && record.proxies[record.sticky] == nil {
			record.sticky = ""
		}
	}
}

// evictOldestSite drops the least-recently-updated record to make room for a
// new site; the caller must hold s.mu (write lock).
func (s *Smart) evictOldestSite() {
	oldestKey := ""
	var oldest time.Time
	for key, record := range s.sites {
		if oldestKey == "" || record.updated.Before(oldest) {
			oldestKey = key
			oldest = record.updated
		}
	}
	if oldestKey != "" {
		delete(s.sites, oldestKey)
	}
}

// selectPeriodicHealthCheckBatch caps routine background health checks for
// large Smart groups (>12 members) to the most-used policies plus the
// least-recently-tested ones, while keeping small groups and manual tests full.
func (s *Smart) selectPeriodicHealthCheckBatch(candidates []C.Proxy, url string) []C.Proxy {
	if len(candidates) <= smartHealthCheckSubsetLimit {
		return candidates
	}
	now := time.Now()
	type meta struct {
		proxy    C.Proxy
		usage    float64
		score    float64
		lastTest time.Time
	}
	items := make([]meta, 0, len(candidates))
	snaps := snapshotProxyHealth(candidates, url)

	s.mu.RLock()
	for i, p := range candidates {
		if p == nil {
			continue
		}
		name := p.Name()
		st := s.states[name]
		var usage float64
		if st != nil {
			usage = st.decayedUsage(now)
		}
		var lastTest time.Time
		if tested, ok := p.(interface{ LastTestTime(string) time.Time }); ok {
			lastTest = tested.LastTestTime(url)
		}
		items = append(items, meta{
			proxy:    p,
			usage:    usage,
			score:    s.scoreOfSnapLocked(p, snaps[i].delay, st, now),
			lastTest: lastTest,
		})
	}
	s.mu.RUnlock()

	if len(items) <= smartHealthCheckSubsetLimit {
		return candidates
	}

	selected := make([]C.Proxy, 0, smartHealthCheckSubsetLimit)
	picked := make(map[string]struct{}, smartHealthCheckSubsetLimit)

	byUsage := make([]meta, len(items))
	copy(byUsage, items)
	sort.SliceStable(byUsage, func(i, j int) bool {
		if byUsage[i].usage != byUsage[j].usage {
			return byUsage[i].usage > byUsage[j].usage
		}
		return byUsage[i].score < byUsage[j].score
	})
	for _, it := range byUsage {
		if len(selected) >= smartHealthCheckMostUsed {
			break
		}
		name := it.proxy.Name()
		if _, ok := picked[name]; ok {
			continue
		}
		picked[name] = struct{}{}
		selected = append(selected, it.proxy)
	}

	sort.SliceStable(items, func(i, j int) bool {
		if items[i].lastTest.Equal(items[j].lastTest) {
			return items[i].score < items[j].score
		}
		if items[i].lastTest.IsZero() {
			return true
		}
		if items[j].lastTest.IsZero() {
			return false
		}
		return items[i].lastTest.Before(items[j].lastTest)
	})
	for _, it := range items {
		if len(selected) >= smartHealthCheckSubsetLimit {
			break
		}
		name := it.proxy.Name()
		if _, ok := picked[name]; ok {
			continue
		}
		picked[name] = struct{}{}
		selected = append(selected, it.proxy)
	}
	return selected
}

func parsePolicyPriority(value string) ([]smartPriorityRule, error) {
	var rules []smartPriorityRule
	for _, entry := range strings.Split(value, ";") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		idx := strings.LastIndex(entry, ":")
		if idx <= 0 {
			return nil, fmt.Errorf("invalid policy-priority entry %q, want \"pattern:factor\"", entry)
		}
		pattern := strings.TrimSpace(entry[:idx])
		factorText := strings.TrimSpace(entry[idx+1:])
		factor, err := strconv.ParseFloat(factorText, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid policy-priority factor %q: %w", factorText, err)
		}
		if factor <= 0 || math.IsInf(factor, 0) || math.IsNaN(factor) {
			return nil, fmt.Errorf("invalid policy-priority factor %q: must be positive", factorText)
		}
		patternReg, err := regexp2.Compile(pattern, regexp2.None)
		if err != nil {
			return nil, fmt.Errorf("invalid policy-priority pattern %q: %w", pattern, err)
		}
		rules = append(rules, smartPriorityRule{pattern: patternReg, factor: factor})
	}
	return rules, nil
}

// smartConn wraps a member connection and feeds the group's scorer: it reports
// the first-response latency on the first inbound byte, marks silent relays
// failed after smartSilentTimeout with no reply, measures continuous first-1MiB
// transfer duration for slow-transfer detection, and samples socket TCP stats
// on close. Once the first write completes WriterReplaceable turns true, and
// once the 1 MiB transfer sample finishes (or is abandoned on an idle gap)
// ReaderReplaceable turns true so sing's bufio.Copy bypasses this wrapper.
type smartConn struct {
	C.Conn

	smart         *Smart
	proxyName     string
	metadata      *C.Metadata
	dialDone      time.Time     // dial completion, the earliest point latency can start
	dialLatency   time.Duration // time spent in proxy.DialContext
	siteGen       uint64
	successBefore uint64
	diag          *smartDiagDial

	firstWriteNano atomic.Int64 // UnixNano recorded right before the first outbound write
	wroteData      atomic.Bool

	sampler *sockstat.Sampler
	base    sockstat.TCPStats
	baseOK  bool

	firstByteOnce  sync.Once
	gotData        atomic.Bool
	firstByteNano  atomic.Int64
	lastReadNano   atomic.Int64
	readBytes      atomic.Int64
	transferDone   atomic.Bool
	readErr        atomic.Bool
	closed         atomic.Bool
	silentReported atomic.Bool
	silentTimerMu  sync.Mutex
	silentTimer    *time.Timer
	closeOnce      sync.Once
}

func newSmartConn(conn C.Conn, smart *Smart, proxyName string, metadata *C.Metadata, dialDone time.Time, dialLatency time.Duration, siteGen ...uint64) C.Conn {
	var gen uint64
	if len(siteGen) > 0 {
		gen = siteGen[0]
	}
	sc := &smartConn{
		Conn:        conn,
		smart:       smart,
		proxyName:   proxyName,
		metadata:    metadata,
		dialDone:    dialDone,
		dialLatency: dialLatency,
		siteGen:     gen,
		successBefore: func() uint64 {
			if smart != nil {
				return smart.successSeq.Load()
			}
			return 0
		}(),
	}
	if sampler, ok := sockstat.Bind(conn); ok {
		sc.sampler = sampler
		sc.base, sc.baseOK = sampler.Sample()
	}
	if smart != nil && smart.isSlowBackendService() {
		sc.transferDone.Store(true)
	}
	return sc
}

func (c *smartConn) startSilentTimer() {
	if c.smart != nil && c.smart.isSlowBackendService() {
		return
	}
	timeout := smartSilentTimeout
	if timeout <= 0 {
		return
	}
	c.silentTimerMu.Lock()
	defer c.silentTimerMu.Unlock()
	if c.gotData.Load() || c.closed.Load() || c.silentTimer != nil {
		return
	}
	c.silentTimer = time.AfterFunc(timeout, c.onSilentTimeout)
}

func (c *smartConn) stopSilentTimer() {
	c.silentTimerMu.Lock()
	t := c.silentTimer
	c.silentTimer = nil
	c.silentTimerMu.Unlock()
	if t != nil {
		t.Stop()
	}
}

func (c *smartConn) onSilentTimeout() {
	if c.gotData.Load() || c.closed.Load() {
		return
	}
	if c.silentReported.CompareAndSwap(false, true) {
		c.smart.reportFailureTracked(c.proxyName, c.metadata, c.failureElapsed(), c.smart.failureCorroborated(c.successBefore, nil), true)
		if trace := c.diag; trace != nil {
			trace.emitConnFailure("silent", "silent_timeout", diagMs(time.Since(trace.start)))
		}
	}
}

func (c *smartConn) failureElapsed() time.Duration {
	if first := c.firstWriteNano.Load(); first > 0 {
		if d := time.Since(time.Unix(0, first)); d > 0 {
			return d
		}
	}
	return 0
}

func (c *smartConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		nowNano := time.Now().UnixNano()
		if !c.gotData.Load() {
			c.markFirstByte(nowNano)
		}
		if !c.transferDone.Load() {
			c.observeReadBytes(int64(n), nowNano)
		}
	} else if err != nil && !errors.Is(err, io.EOF) {
		c.readErr.Store(true)
	}
	return n, err
}

func (c *smartConn) ReadBuffer(buffer *buf.Buffer) error {
	err := c.Conn.ReadBuffer(buffer)
	if n := buffer.Len(); n > 0 {
		nowNano := time.Now().UnixNano()
		if !c.gotData.Load() {
			c.markFirstByte(nowNano)
		}
		if !c.transferDone.Load() {
			c.observeReadBytes(int64(n), nowNano)
		}
	} else if err != nil && !errors.Is(err, io.EOF) {
		c.readErr.Store(true)
	}
	return err
}

func (c *smartConn) observeReadBytes(n int64, nowNano int64) {
	prev := c.lastReadNano.Swap(nowNano)
	if prev > 0 && time.Duration(nowNano-prev) > smartTransferIdleGap {
		// Intermittent stream (WebSocket / SSE / paused media): stop sampling
		// so idle application pauses never count as a slow transfer.
		c.transferDone.Store(true)
		return
	}
	if c.readBytes.Add(n) < smartTransferSampleBytes {
		return
	}
	if !c.transferDone.CompareAndSwap(false, true) {
		return
	}
	firstNano := c.firstByteNano.Load()
	if firstNano <= 0 || nowNano <= firstNano {
		return
	}
	elapsedMs := float64(nowNano-firstNano) / float64(time.Millisecond)
	c.smart.reportTransfer(c.proxyName, c.metadata, elapsedMs, c.siteGen)
}

func (c *smartConn) Write(b []byte) (int, error) {
	if c.wroteData.Load() {
		return c.Conn.Write(b)
	}
	// Capture timestamp before the first write so EarlyConn handshake duration
	// is included in first-response latency.
	startNano := time.Now().UnixNano()
	n, err := c.Conn.Write(b)
	if err != nil && c.diag != nil {
		out := "fail"
		cls := diagErrClass(err)
		if cls == "cancelled" {
			out = "cancel"
		}
		c.diag.emitConnFailure(out, cls, diagMs(time.Since(c.diag.start)))
	}
	if n > 0 {
		c.firstWriteNano.CompareAndSwap(0, startNano)
		if c.wroteData.CompareAndSwap(false, true) {
			c.startSilentTimer()
		}
	}
	return n, err
}

func (c *smartConn) WriteBuffer(buffer *buf.Buffer) error {
	if c.wroteData.Load() {
		return c.Conn.WriteBuffer(buffer)
	}
	size := buffer.Len()
	startNano := time.Now().UnixNano()
	err := c.Conn.WriteBuffer(buffer)
	if err != nil && c.diag != nil {
		out := "fail"
		cls := diagErrClass(err)
		if cls == "cancelled" {
			out = "cancel"
		}
		c.diag.emitConnFailure(out, cls, diagMs(time.Since(c.diag.start)))
	}
	if err == nil && size > 0 {
		c.firstWriteNano.CompareAndSwap(0, startNano)
		if c.wroteData.CompareAndSwap(false, true) {
			c.startSilentTimer()
		}
	}
	return err
}

func (c *smartConn) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.stopSilentTimer()
		// Skip socket sampling on multiplexed/UDP transports where Bind failed.
		if c.baseOK && c.sampler != nil {
			if stats, ok := c.sampler.Sample(); ok {
				c.smart.reportRetransmitWithMeta(c.proxyName, c.metadata, stats.Sub(c.base), true)
			}
		}
		if c.wroteData.Load() && !c.gotData.Load() && !c.silentReported.Load() {
			if c.shouldReportUnanswered() {
				c.smart.reportFailureTracked(c.proxyName, c.metadata, c.failureElapsed(), c.smart.failureCorroborated(c.successBefore, nil), true)
			}
		}
		if c.diag != nil && !c.gotData.Load() {
			out, errClass := "cancel", "client_closed"
			switch {
			case c.readErr.Load():
				out, errClass = "read_error", "read_error"
			case c.silentReported.Load():
				out, errClass = "silent", "silent_timeout"
			case !c.wroteData.Load():
				out, errClass = "cancel", "no_write"
			case c.shouldReportUnanswered():
				out, errClass = "unanswered", "unanswered"
			}
			c.diag.emitConnFailure(out, errClass, diagMs(time.Since(c.diag.start)))
		}
	})
	return c.Conn.Close()
}

func (c *smartConn) shouldReportUnanswered() bool {
	if c.readErr.Load() {
		return true
	}
	minWait := smartUnansweredMinWait
	if minWait <= 0 {
		return true
	}
	firstNano := c.firstWriteNano.Load()
	if firstNano <= 0 {
		return false
	}
	return time.Since(time.Unix(0, firstNano)) >= minWait
}

// firstResponseDelay keeps real samples on the same basis as URLTest: the
// caller's think time after the dial is excluded, but the proxy dial leg is
// added back so a real sample and a LastDelayForTestUrl seed are comparable.
func firstResponseDelay(base, firstByte time.Time, dialLatency time.Duration) time.Duration {
	delay := firstByte.Sub(base) + dialLatency
	if delay < 0 {
		return 0
	}
	return delay
}

func (c *smartConn) markFirstByte(nowNano int64) {
	c.firstByteOnce.Do(func() {
		c.gotData.Store(true)
		c.firstByteNano.Store(nowNano)
		c.stopSilentTimer()
		if c.silentReported.Load() {
			c.smart.revertSilentFailure(c.proxyName, c.metadata)
		}
		base := c.dialDone
		if firstNano := c.firstWriteNano.Load(); firstNano > 0 {
			firstWrite := time.Unix(0, firstNano)
			if firstWrite.After(base) {
				base = firstWrite
			}
		}
		firstByteAt := time.Unix(0, nowNano)
		delayMs := float64(firstResponseDelay(base, firstByteAt, c.dialLatency)) / float64(time.Millisecond)
		c.smart.reportLatencyWithGen(c.proxyName, c.metadata, delayMs, c.siteGen, true)
		if trace := c.diag; trace != nil {
			waitMs := diagMs(firstByteAt.Sub(trace.start))
			if c.silentReported.Load() {
				trace.emitConnRevert(c.proxyName, delayMs, waitMs)
			} else {
				trace.emitConnSuccess(c.proxyName, diagMs(c.dialLatency), delayMs, waitMs, false)
			}
		}
	})
}

func (c *smartConn) Upstream() any {
	return c.Conn
}

func (c *smartConn) ReaderReplaceable() bool {
	return c.gotData.Load() && c.transferDone.Load()
}

func (c *smartConn) WriterReplaceable() bool {
	return c.wroteData.Load()
}

var _ C.Conn = (*smartConn)(nil)
var _ N.ExtendedConn = (*smartConn)(nil)

// smartPacketConn wraps a member packet connection the way smartConn wraps a
// TCP one: the first answered datagram feeds the latency scorer and the site
// memory, and a session that wrote and went unanswered (either after
// smartSilentTimeout or on close) counts as a node failure. Retransmission
// counters are TCP-only and have no UDP equivalent.
type smartPacketConn struct {
	C.PacketConn

	smart         *Smart
	proxyName     string
	metadata      *C.Metadata
	siteGen       uint64
	successBefore uint64
	diag          *smartDiagDial

	listenDone    time.Time     // listen completion, the earliest point latency can start
	listenLatency time.Duration // time spent in proxy.ListenPacketContext

	firstWriteNano atomic.Int64
	wroteData      atomic.Bool

	firstReadOnce  sync.Once
	gotData        atomic.Bool
	readErr        atomic.Bool
	closed         atomic.Bool
	silentReported atomic.Bool
	silentTimerMu  sync.Mutex
	silentTimer    *time.Timer
	closeOnce      sync.Once
}

func newSmartPacketConn(pc C.PacketConn, smart *Smart, proxyName string, metadata *C.Metadata, listenDone time.Time, listenLatency time.Duration, siteGen ...uint64) C.PacketConn {
	var gen uint64
	if len(siteGen) > 0 {
		gen = siteGen[0]
	}
	return &smartPacketConn{
		PacketConn:    pc,
		smart:         smart,
		proxyName:     proxyName,
		metadata:      metadata,
		siteGen:       gen,
		listenDone:    listenDone,
		listenLatency: listenLatency,
		successBefore: func() uint64 {
			if smart != nil {
				return smart.successSeq.Load()
			}
			return 0
		}(),
	}
}

func (c *smartPacketConn) startSilentTimer() {
	if c.smart != nil && c.smart.isSlowBackendService() {
		return
	}
	timeout := smartSilentTimeout
	if timeout <= 0 {
		return
	}
	c.silentTimerMu.Lock()
	defer c.silentTimerMu.Unlock()
	if c.gotData.Load() || c.closed.Load() || c.silentTimer != nil {
		return
	}
	c.silentTimer = time.AfterFunc(timeout, c.onSilentTimeout)
}

func (c *smartPacketConn) stopSilentTimer() {
	c.silentTimerMu.Lock()
	t := c.silentTimer
	c.silentTimer = nil
	c.silentTimerMu.Unlock()
	if t != nil {
		t.Stop()
	}
}

func (c *smartPacketConn) onSilentTimeout() {
	if c.gotData.Load() || c.closed.Load() {
		return
	}
	if c.silentReported.CompareAndSwap(false, true) {
		c.smart.reportFailureTracked(c.proxyName, c.metadata, c.failureElapsed(), c.smart.failureCorroborated(c.successBefore, nil), true)
		if trace := c.diag; trace != nil {
			trace.emitConnFailure("silent", "silent_timeout", diagMs(time.Since(trace.start)))
		}
	}
}

func (c *smartPacketConn) failureElapsed() time.Duration {
	if first := c.firstWriteNano.Load(); first > 0 {
		if d := time.Since(time.Unix(0, first)); d > 0 {
			return d
		}
	}
	return 0
}

func (c *smartPacketConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, addr, err := c.PacketConn.ReadFrom(b)
	if n > 0 {
		if !c.gotData.Load() {
			c.markFirstRead()
		}
	} else if err != nil && !errors.Is(err, io.EOF) {
		c.readErr.Store(true)
	}
	return n, addr, err
}

func (c *smartPacketConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	data, put, addr, err := c.PacketConn.WaitReadFrom()
	if len(data) > 0 {
		if !c.gotData.Load() {
			c.markFirstRead()
		}
	} else if err != nil && !errors.Is(err, io.EOF) {
		c.readErr.Store(true)
	}
	return data, put, addr, err
}

func (c *smartPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if c.wroteData.Load() {
		return c.PacketConn.WriteTo(b, addr)
	}
	startNano := time.Now().UnixNano()
	n, err := c.PacketConn.WriteTo(b, addr)
	if err != nil && c.diag != nil {
		out := "fail"
		cls := diagErrClass(err)
		if cls == "cancelled" {
			out = "cancel"
		}
		c.diag.emitConnFailure(out, cls, diagMs(time.Since(c.diag.start)))
	}
	if n > 0 {
		c.firstWriteNano.CompareAndSwap(0, startNano)
		if c.wroteData.CompareAndSwap(false, true) {
			c.startSilentTimer()
		}
	}
	return n, err
}

func (c *smartPacketConn) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.stopSilentTimer()
		if c.wroteData.Load() && !c.gotData.Load() && !c.silentReported.Load() {
			if c.shouldReportUnanswered() {
				c.smart.reportFailureTracked(c.proxyName, c.metadata, c.failureElapsed(), c.smart.failureCorroborated(c.successBefore, nil), true)
			}
		}
		if c.diag != nil && !c.gotData.Load() {
			out, errClass := "cancel", "client_closed"
			switch {
			case c.readErr.Load():
				out, errClass = "read_error", "read_error"
			case c.silentReported.Load():
				out, errClass = "silent", "silent_timeout"
			case !c.wroteData.Load():
				out, errClass = "cancel", "no_write"
			case c.shouldReportUnanswered():
				out, errClass = "unanswered", "unanswered"
			}
			c.diag.emitConnFailure(out, errClass, diagMs(time.Since(c.diag.start)))
		}
	})
	return c.PacketConn.Close()
}

func (c *smartPacketConn) shouldReportUnanswered() bool {
	if c.readErr.Load() {
		return true
	}
	minWait := smartUnansweredMinWait
	if minWait <= 0 {
		return true
	}
	firstNano := c.firstWriteNano.Load()
	if firstNano <= 0 {
		return false
	}
	return time.Since(time.Unix(0, firstNano)) >= minWait
}

func (c *smartPacketConn) markFirstRead() {
	c.firstReadOnce.Do(func() {
		c.gotData.Store(true)
		c.stopSilentTimer()
		if c.silentReported.Load() {
			c.smart.revertSilentFailure(c.proxyName, c.metadata)
		}
		base := c.listenDone
		if firstNano := c.firstWriteNano.Load(); firstNano > 0 {
			firstWrite := time.Unix(0, firstNano)
			if firstWrite.After(base) {
				base = firstWrite
			}
		}
		now := time.Now()
		delayMs := float64(firstResponseDelay(base, now, c.listenLatency)) / float64(time.Millisecond)
		c.smart.reportLatencyWithGen(c.proxyName, c.metadata, delayMs, c.siteGen, true)
		if trace := c.diag; trace != nil {
			waitMs := diagMs(now.Sub(trace.start))
			if c.silentReported.Load() {
				trace.emitConnRevert(c.proxyName, delayMs, waitMs)
			} else {
				trace.emitConnSuccess(c.proxyName, diagMs(c.listenLatency), delayMs, waitMs, false)
			}
		}
	})
}

func (c *smartPacketConn) Upstream() any {
	return c.PacketConn
}

var _ C.PacketConn = (*smartPacketConn)(nil)

// normalizePinMode maps the configured pin value onto its struct form. A
// typo must degrade to the default instead of breaking the config, matching
// how an unknown service behaves.
func normalizePinMode(value string) (pinSite bool, err error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "group":
		return false, nil
	case "site":
		return true, nil
	default:
		return false, fmt.Errorf("unknown pin %q, want \"group\" or \"site\"", value)
	}
}

type periodicBatchProvider interface {
	SetPeriodicBatchSelector(fn func(candidates []C.Proxy, url string) []C.Proxy)
}

func NewSmart(option GroupCommonOption, smartOption SmartOption, emptyFallback C.Proxy, providers []P.ProxyProvider) (*Smart, error) {
	priority, err := parsePolicyPriority(smartOption.PolicyPriority)
	if err != nil {
		return nil, err
	}
	service, err := normalizeServiceName(smartOption.Service)
	if err != nil {
		log.Warnln("[Smart] %s: %v, service ranking disabled", option.Name, err)
		service = ""
	}
	pinSite, err := normalizePinMode(smartOption.Pin)
	if err != nil {
		log.Warnln("[Smart] %s: %v, pin stays on the group", option.Name, err)
		pinSite = false
	}
	interval := time.Duration(option.Interval) * time.Second
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Smart{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:           option.Name,
			Type:           C.Smart,
			Hidden:         option.Hidden,
			Icon:           option.Icon,
			Filter:         option.Filter,
			ExcludeFilter:  option.ExcludeFilter,
			ExcludeType:    option.ExcludeType,
			TestTimeout:    option.TestTimeout,
			MaxFailedTimes: option.MaxFailedTimes,
			EmptyFallback:  emptyFallback,
			Providers:      providers,
		}),
		disableUDP:     option.DisableUDP,
		testUrl:        option.URL,
		expectedStatus: option.ExpectedStatus,
		interval:       interval,
		ctx:            ctx,
		cancel:         cancel,
		states:         make(map[string]*smartPolicyState),
		sites:          make(map[string]*smartSiteRecord),
		sitePending:    make(map[string]smartPendingPick),
		priority:       priority,
		priorityCache:  make(map[string]float64),
		service:        service,
		pinSite:        pinSite,
		verdicts:       make(map[string]serviceVerdict),
		attempts:       make(map[string]serviceProbeAttempt),
	}
	for _, pd := range providers {
		if pd != nil && pd.VehicleType() == P.Compatible {
			if bp, ok := pd.(periodicBatchProvider); ok {
				bp.SetPeriodicBatchSelector(s.selectPeriodicHealthCheckBatch)
			}
		}
	}
	if service != "" {
		s.loadPersistedVerdicts(time.Now())
	}
	return s, nil
}
