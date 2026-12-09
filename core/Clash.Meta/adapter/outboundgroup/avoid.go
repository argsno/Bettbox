package outboundgroup

import (
	"sort"
	"strings"
	"sync"

	"github.com/metacubex/mihomo/common/atomic"
)

var (
	avoidMu      sync.RWMutex
	avoidSet     = make(map[string]struct{})
	avoidVersion atomic.Uint64

	// AvoidChangedHook is invoked asynchronously whenever the global avoided
	// proxy set changes so UI and caches can refresh without polling.
	AvoidChangedHook func()
)

func notifyAvoidChanged() {
	avoidVersion.Add(1)
	if hook := AvoidChangedHook; hook != nil {
		go hook()
	}
	notifySmartSelectionChanged()
}

// AvoidVersion returns a monotonic counter that advances on every change to the
// avoided-proxy set so group caches can invalidate lock-free.
func AvoidVersion() uint64 {
	return avoidVersion.Load()
}

// IsProxyAvoided reports whether name is temporarily marked to be skipped by
// automatic policy groups while any other healthy candidate exists.
func IsProxyAvoided(name string) bool {
	if name == "" {
		return false
	}
	avoidMu.RLock()
	_, ok := avoidSet[name]
	avoidMu.RUnlock()
	return ok
}

// AvoidedProxies returns a sorted snapshot of all currently avoided proxy names.
func AvoidedProxies() []string {
	avoidMu.RLock()
	out := make([]string, 0, len(avoidSet))
	for name := range avoidSet {
		out = append(out, name)
	}
	avoidMu.RUnlock()
	sort.Strings(out)
	return out
}

// SetProxyAvoided toggles avoidance for a single proxy and reports whether the
// set actually changed.
func SetProxyAvoided(name string, avoided bool) bool {
	name = strings.TrimSpace(name)
	if name == "" {
		return false
	}
	avoidMu.Lock()
	_, exists := avoidSet[name]
	changed := false
	if avoided && !exists {
		avoidSet[name] = struct{}{}
		changed = true
	} else if !avoided && exists {
		delete(avoidSet, name)
		changed = true
	}
	avoidMu.Unlock()
	if changed {
		notifyAvoidChanged()
	}
	return changed
}

// AvoidProxy marks name as avoided in automatic groups.
func AvoidProxy(name string) bool {
	return SetProxyAvoided(name, true)
}

// UnavoidProxy removes name from the avoided set.
func UnavoidProxy(name string) bool {
	return SetProxyAvoided(name, false)
}

// SetAvoidedProxies replaces the entire avoided set with names (empty clears it).
func SetAvoidedProxies(names []string) {
	next := make(map[string]struct{}, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name != "" {
			next[name] = struct{}{}
		}
	}
	avoidMu.Lock()
	changed := len(next) != len(avoidSet)
	if !changed {
		for name := range next {
			if _, ok := avoidSet[name]; !ok {
				changed = true
				break
			}
		}
	}
	if changed {
		avoidSet = next
	}
	avoidMu.Unlock()
	if changed {
		notifyAvoidChanged()
	}
}

// ClearAvoidedProxies removes all temporary avoidance marks.
func ClearAvoidedProxies() {
	SetAvoidedProxies(nil)
}
