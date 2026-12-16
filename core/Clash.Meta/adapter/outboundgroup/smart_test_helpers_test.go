package outboundgroup

import (
	"context"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

// settleArbitrations waits until no arbitration or held failure remains, so
// tests that let fakeProxy.URLTest answer arbitration can assert booked state.
func settleArbitrations(t *testing.T, s *Smart) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		s.mu.RLock()
		idle := s.arb == nil && len(s.pending) == 0
		arb := s.arb
		pending := len(s.pending)
		s.mu.RUnlock()
		if idle {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("arbitration did not settle: pending=%d arb=%+v", pending, arb)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// blockSmartProbes makes arbitration probes wait for their timeout so tests
// can inspect held failures and finish arbitration deterministically.
func blockSmartProbes(t *testing.T) {
	t.Helper()
	old := smartProbeMemberFunc
	smartProbeMemberFunc = func(ctx context.Context, proxy C.Proxy, url string, expectedStatus utils.IntRanges[uint16]) (uint16, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	t.Cleanup(func() { smartProbeMemberFunc = old })
}
