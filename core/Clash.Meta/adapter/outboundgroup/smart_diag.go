package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

// SmartDiagHook receives structured diagnostic events for offline analysis.
// The core app installs it once and enables emission via ConfigureSmartDiag.
var SmartDiagHook func(SmartDiagEvent)

var smartDiagEnabled atomic.Bool

// ConfigureSmartDiag toggles diagnostic event emission for all Smart groups.
func ConfigureSmartDiag(enabled bool) {
	smartDiagEnabled.Store(enabled)
}

// SmartDiagIsEnabled reports whether diagnostic event emission is on.
func SmartDiagIsEnabled() bool {
	return smartDiagEnabled.Load()
}

// SmartDiagCandidate is one ranked member snapshot captured at pick time.
type SmartDiagCandidate struct {
	Name     string  `json:"n"`
	Score    float64 `json:"s,omitempty"`
	Alive    bool    `json:"alive,omitempty"`
	Verified bool    `json:"verified,omitempty"`
	Blocked  bool    `json:"blocked,omitempty"`
	Avoided  bool    `json:"avoided,omitempty"`
	SiteHit  bool    `json:"hit,omitempty"`
	SiteMiss bool    `json:"miss,omitempty"`
	Cooling  bool    `json:"cool,omitempty"`
	Sampled  bool    `json:"sampled,omitempty"`
}

// SmartDiagAttempt records one member dial attempt of a connection.
type SmartDiagAttempt struct {
	Name string  `json:"n"`
	Ms   float64 `json:"ms,omitempty"`
	OK   bool    `json:"ok,omitempty"`
	Err  string  `json:"err,omitempty"`
	St   string  `json:"st,omitempty"`
}

// SmartDiagEvent is the flat JSONL record emitted by Smart groups. Fields are
// populated per event kind ("e"): conn, xfer, tcp, probe, user, state.
type SmartDiagEvent struct {
	E         string               `json:"e"`
	TS        int64                `json:"ts,omitempty"`
	V         int                  `json:"v,omitempty"`
	Profile   string               `json:"profile,omitempty"`
	Net       string               `json:"net,omitempty"`
	Group     string               `json:"g,omitempty"`
	Service   string               `json:"svc,omitempty"`
	Site      string               `json:"site,omitempty"`
	Proto     string               `json:"proto,omitempty"`
	Pick      string               `json:"pick,omitempty"`
	PickScore float64              `json:"pick_score,omitempty"`
	SiteHit   bool                 `json:"site_hit,omitempty"`
	SiteMiss  bool                 `json:"site_miss,omitempty"`
	SiteKnown bool                 `json:"site_known,omitempty"`
	SitePend  bool                 `json:"site_pending,omitempty"`
	Pinned    bool                 `json:"pinned,omitempty"`
	Explore   bool                 `json:"explore,omitempty"`
	Cands     []SmartDiagCandidate `json:"cands,omitempty"`
	Att       []SmartDiagAttempt   `json:"att,omitempty"`
	Hedged    bool                 `json:"hedged,omitempty"`
	HedgeMs   float64              `json:"hedge_ms,omitempty"`
	Win       string               `json:"win,omitempty"`
	Out       string               `json:"out,omitempty"`
	DialMs    float64              `json:"dial_ms,omitempty"`
	TTFBMs    float64              `json:"ttfb_ms,omitempty"`
	WaitMs    float64              `json:"wait_ms,omitempty"`
	Err       string               `json:"err,omitempty"`
	Reverted  bool                 `json:"reverted,omitempty"`
	XferMs    float64              `json:"xfer_ms,omitempty"`
	BestMs    float64              `json:"best_ms,omitempty"`
	Slow      bool                 `json:"slow,omitempty"`
	Streak    int                  `json:"streak,omitempty"`
	Demoted   bool                 `json:"demoted,omitempty"`
	Loss      bool                 `json:"loss,omitempty"`
	Ratio     float64              `json:"ratio,omitempty"`
	RTTMs     float64              `json:"rtt_ms,omitempty"`
	RTTVarMs  float64              `json:"rttvar_ms,omitempty"`
	Kind      string               `json:"kind,omitempty"`
	Name      string               `json:"name,omitempty"`
	URL       string               `json:"url,omitempty"`
	DelayMs   int                  `json:"delay_ms,omitempty"`
	Ms        float64              `json:"ms,omitempty"`
	Known     bool                 `json:"known,omitempty"`
	Blocked   bool                 `json:"blocked,omitempty"`
	Region    string               `json:"region,omitempty"`
	Action    string               `json:"action,omitempty"`
	Avoided   bool                 `json:"avoided,omitempty"`
	Changed   bool                 `json:"changed,omitempty"`
	Count     int                  `json:"count,omitempty"`
}

func emitSmartDiag(ev SmartDiagEvent) {
	if !smartDiagEnabled.Load() {
		return
	}
	ev.Site = sanitizeDiagSite(ev.Site)
	if hook := SmartDiagHook; hook != nil {
		hook(ev)
	}
}

// sanitizeDiagSite keeps eTLD+1 domain sites readable but replaces raw IP
// destinations with a stable short hash so logs never store host IPs.
func sanitizeDiagSite(site string) string {
	site = strings.TrimSpace(site)
	if site == "" {
		return ""
	}
	if ip := net.ParseIP(strings.Trim(site, "[]")); ip != nil {
		h := fnv.New32a()
		_, _ = h.Write([]byte(site))
		return fmt.Sprintf("ip:%08x", h.Sum32())
	}
	return site
}

func diagMs(d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return math.Round(float64(d)/float64(time.Millisecond)*10) / 10
}

func diagRound(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*10) / 10
}

func diagErrClass(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	}
	s := strings.ToLower(err.Error())
	switch {
	case strings.Contains(s, "context canceled"):
		return "cancelled"
	case strings.Contains(s, "deadline exceeded"):
		return "timeout"
	case strings.Contains(s, "refused"):
		return "refused"
	case strings.Contains(s, "timeout") || strings.Contains(s, "timed out"):
		return "timeout"
	case strings.Contains(s, "reset"):
		return "reset"
	case strings.Contains(s, "broken pipe"):
		return "broken_pipe"
	case strings.Contains(s, "no such host"):
		return "dns"
	case strings.Contains(s, "network is unreachable") || strings.Contains(s, "no route"):
		return "unreachable"
	case strings.Contains(s, "tls") || strings.Contains(s, "handshake"):
		return "tls"
	case strings.Contains(s, "not supported"):
		return "unsupported"
	default:
		return "other"
	}
}

// smartDiagDial carries one connection's decision snapshot and dial attempts
// until its first response or terminal close.
type smartDiagDial struct {
	mu        sync.Mutex
	emitted   atomic.Bool
	start     time.Time
	proto     string
	group     string
	service   string
	siteKey   string
	pick      string
	pickScore float64
	siteHit   bool
	siteMiss  bool
	siteKnown bool
	sitePend  bool
	pinned    bool
	explore   bool
	cands     []SmartDiagCandidate
	attempts  []SmartDiagAttempt
	hedged    bool
	hedgeMs   float64
	win       string
}

func (s *Smart) newSmartDiagDial(metadata *C.Metadata, proto string) *smartDiagDial {
	if !smartDiagEnabled.Load() {
		return nil
	}
	return &smartDiagDial{
		start:   time.Now(),
		proto:   proto,
		group:   s.Name(),
		service: s.service,
		siteKey: s.memoryKey(metadata),
	}
}

func (t *smartDiagDial) setDecision(pick string, score float64, hit, miss, known, pending, pinned, explore bool, cands []SmartDiagCandidate) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.pick = pick
	t.pickScore = score
	t.siteHit = hit
	t.siteMiss = miss
	t.siteKnown = known
	t.sitePend = pending
	t.pinned = pinned
	t.explore = explore
	t.cands = cands
	t.mu.Unlock()
}

func (t *smartDiagDial) markHedged(delay time.Duration) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.hedged = true
	t.hedgeMs = diagMs(delay)
	t.mu.Unlock()
}

func (t *smartDiagDial) beginAttempt(name string) int {
	if t == nil {
		return -1
	}
	t.mu.Lock()
	idx := len(t.attempts)
	t.attempts = append(t.attempts, SmartDiagAttempt{Name: name, St: "pending"})
	t.mu.Unlock()
	return idx
}

func (t *smartDiagDial) finishAttempt(idx int, elapsed time.Duration, err error) {
	if t == nil || idx < 0 {
		return
	}
	t.mu.Lock()
	if idx < len(t.attempts) {
		a := &t.attempts[idx]
		a.Ms = diagMs(elapsed)
		a.St = ""
		if err == nil {
			a.OK = true
			a.Err = ""
		} else {
			a.OK = false
			a.Err = diagErrClass(err)
		}
	}
	t.mu.Unlock()
}

func (t *smartDiagDial) baseEvent() SmartDiagEvent {
	ev := SmartDiagEvent{
		E:         "conn",
		Group:     t.group,
		Service:   t.service,
		Site:      t.siteKey,
		Proto:     t.proto,
		Pick:      t.pick,
		PickScore: diagRound(t.pickScore),
		SiteHit:   t.siteHit,
		SiteMiss:  t.siteMiss,
		SiteKnown: t.siteKnown,
		SitePend:  t.sitePend,
		Pinned:    t.pinned,
		Explore:   t.explore,
		Hedged:    t.hedged,
		HedgeMs:   t.hedgeMs,
		Win:       t.win,
	}
	if len(t.cands) > 0 {
		ev.Cands = append([]SmartDiagCandidate(nil), t.cands...)
	}
	if len(t.attempts) > 0 {
		ev.Att = append([]SmartDiagAttempt(nil), t.attempts...)
	}
	return ev
}

// emitConnSuccess emits the single conn record for a connection that got its
// first response. waitMs is measured from dial start to that first byte.
func (t *smartDiagDial) emitConnSuccess(win string, dialMs, ttfbMs, waitMs float64, reverted bool) {
	if t == nil || t.emitted.Swap(true) {
		return
	}
	if win != "" {
		t.mu.Lock()
		t.win = win
		t.mu.Unlock()
	}
	t.mu.Lock()
	ev := t.baseEvent()
	t.mu.Unlock()
	ev.Out = "ok"
	ev.DialMs = diagRound(dialMs)
	ev.TTFBMs = diagRound(ttfbMs)
	ev.WaitMs = diagRound(waitMs)
	ev.Reverted = reverted
	emitSmartDiag(ev)
}

// emitConnFailure emits the single conn record for a dial or connection that
// ended without ever receiving response data.
func (t *smartDiagDial) emitConnFailure(out, errClass string, waitMs float64) {
	if t == nil || t.emitted.Swap(true) {
		return
	}
	t.mu.Lock()
	ev := t.baseEvent()
	t.mu.Unlock()
	ev.Out = out
	ev.Err = errClass
	ev.WaitMs = diagRound(waitMs)
	emitSmartDiag(ev)
}

// emitConnRevert records a silent-timeout verdict that was later withdrawn
// because response data eventually arrived on the same connection.
func (t *smartDiagDial) emitConnRevert(win string, ttfbMs, waitMs float64) {
	if t == nil {
		return
	}
	t.mu.Lock()
	ev := t.baseEvent()
	t.mu.Unlock()
	ev.E = "revert"
	ev.Out = "ok"
	ev.Win = win
	ev.TTFBMs = diagRound(ttfbMs)
	ev.WaitMs = diagRound(waitMs)
	emitSmartDiag(ev)
}

// fillSmartDiagDecision captures the chosen pick, site memory state, and top
// ranked members for the trace. Caller must not hold s.mu.
func (s *Smart) fillSmartDiagDecision(trace *smartDiagDial, ranked []smartCandidate, siteKey string, firstPick int, hit, miss, known, pending, pinned, explore bool, now time.Time) {
	if trace == nil || len(ranked) == 0 || firstPick < 0 || firstPick >= len(ranked) {
		return
	}
	const maxCands = 5
	pick := ranked[firstPick]
	limit := len(ranked)
	if limit > maxCands {
		limit = maxCands
	}
	cands := make([]SmartDiagCandidate, 0, limit)
	s.mu.RLock()
	siteProxies := map[string]*smartSiteEntry(nil)
	if siteKey != "" {
		if record := s.sites[siteKey]; record != nil {
			siteProxies = record.proxies
		}
	}
	for i, item := range ranked {
		if i >= maxCands {
			break
		}
		name := item.proxy.Name()
		c := SmartDiagCandidate{
			Name:     name,
			Score:    diagRound(item.score),
			Alive:    item.alive,
			Verified: item.verified,
			Blocked:  item.blocked,
			Avoided:  item.avoided,
			Sampled:  item.hasRealSample,
		}
		if siteProxies != nil {
			h, m := siteStatusRaw(siteProxies, name, now)
			c.SiteHit, c.SiteMiss = h, m
		}
		if st := s.states[name]; st != nil {
			c.Cooling = st.penalized(now)
		}
		cands = append(cands, c)
	}
	s.mu.RUnlock()
	trace.setDecision(pick.proxy.Name(), pick.score, hit, miss, known, pending, pinned, explore, cands)
}

// emitURLTestProbe logs one URL-test probe result. The core app calls this
// from the global URLTest hook.
func EmitURLTestProbe(url, name string, delay uint16) {
	if !smartDiagEnabled.Load() {
		return
	}
	ev := SmartDiagEvent{
		E:       "probe",
		Kind:    "urltest",
		Name:    name,
		URL:     sanitizeProbeURL(url),
		DelayMs: int(delay),
		Out:     "ok",
	}
	if delay == 0 || delay == 0xffff {
		ev.Out = "fail"
		ev.DelayMs = 0
	}
	emitSmartDiag(ev)
}

func sanitizeProbeURL(raw string) string {
	// Test URLs are probe config, not user traffic, but custom URLs can carry
	// tokens in query/fragment; keep only scheme, host and path.
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if i := strings.IndexAny(raw, "?#"); i >= 0 {
		raw = raw[:i]
	}
	return raw
}
