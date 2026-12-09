package outboundgroup

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
)

// A live probe needs a proxy that really dials; this one speaks HTTP CONNECT to
// a local mixed-port so the test runs through the same code path the app uses.
// Set BETTBOX_LIVE_PROXY=127.0.0.1:7890 to enable the tests below.
type liveHTTPProxy struct {
	fakeProxy
	address string
	mu      sync.Mutex
	targets []string
}

func (p *liveHTTPProxy) record(target string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.targets = append(p.targets, target)
}

// calls returns the dialed targets so a test can tell one request from two.
func (p *liveHTTPProxy) calls() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.targets...)
}

func (p *liveHTTPProxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	target := metadata.RemoteAddress()
	p.record(target)
	dialer := net.Dialer{Timeout: 10 * time.Second}
	raw, err := dialer.DialContext(ctx, "tcp", p.address)
	if err != nil {
		return nil, err
	}
	if _, err := fmt.Fprintf(raw, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, target); err != nil {
		_ = raw.Close()
		return nil, err
	}
	// The proxy cannot send application bytes before our side starts TLS, so the
	// header reader is dropped once the blank line is seen.
	reader := bufio.NewReader(raw)
	line, err := reader.ReadString('\n')
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	if !strings.Contains(line, " 200 ") {
		_ = raw.Close()
		return nil, fmt.Errorf("proxy refused CONNECT: %s", strings.TrimSpace(line))
	}
	for {
		header, err := reader.ReadString('\n')
		if err != nil {
			_ = raw.Close()
			return nil, err
		}
		if header == "\r\n" {
			break
		}
	}
	return &liveConn{ExtendedConn: N.NewDeadlineConn(raw), destination: target}, nil
}

type liveConn struct {
	N.ExtendedConn
	destination string
}

func (c *liveConn) Chains() C.Chain               { return nil }
func (c *liveConn) ProviderChains() C.Chain       { return nil }
func (c *liveConn) AppendToChains(C.ProxyAdapter) {}
func (c *liveConn) RemoteDestination() string     { return c.destination }

func liveProxyFromEnv(t *testing.T) *liveHTTPProxy {
	t.Helper()
	address := os.Getenv("BETTBOX_LIVE_PROXY")
	if address == "" {
		t.Skip("BETTBOX_LIVE_PROXY is not set, skipping the live probe test")
	}
	return &liveHTTPProxy{address: address}
}

func TestProbeYouTubeMusicLive(t *testing.T) {
	proxy := liveProxyFromEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	started := time.Now()
	verdict, err := probeServiceViaProxy(ctx, proxy, "youtube-music")
	if err != nil {
		t.Fatalf("probe failed: %v", err)
	}
	if !verdict.known {
		t.Fatalf("the live endpoint answered without a decidable verdict: %+v", verdict)
	}
	// A decidable JSON answer must cost exactly one request; a second dial would
	// mean the POST produced nothing and the page fallback answered instead.
	calls := proxy.calls()
	if len(calls) != 1 || !strings.HasPrefix(calls[0], "music.youtube.com:") {
		t.Fatalf("expected one dial to the JSON endpoint, got %v", calls)
	}
	t.Logf("blocked=%t in %s via %v", verdict.blocked, time.Since(started), calls)
}

// The page fallback must decide on its own when the JSON client version is
// retired: a preset whose markers can never match forces that branch.
func TestProbeYouTubeMusicLivePageFallback(t *testing.T) {
	proxy := liveProxyFromEnv(t)

	broken := servicePresets["youtube-music"]
	broken.post = &servicePOST{
		body:           broken.post.body,
		blockedMarkers: []string{"THIS_MARKER_NEVER_MATCHES"},
		usableMarkers:  []string{"THIS_MARKER_NEVER_MATCHES"},
		maxBody:        broken.post.maxBody,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	verdict, err := probePresetViaProxy(ctx, proxy, broken)
	if err != nil {
		var netErr net.Error
		if errors.As(err, &netErr) {
			t.Skipf("network refused the fallback request: %v", err)
		}
		t.Fatalf("fallback probe failed: %v", err)
	}
	if !verdict.known {
		t.Fatalf("the page fallback produced no verdict: %+v", verdict)
	}
	// Junk markers make the JSON answer undecidable, so the preset must fall back
	// to the page: two dials, both to the service host.
	calls := proxy.calls()
	if len(calls) != 2 {
		t.Fatalf("expected the JSON attempt plus the page fallback, got %v", calls)
	}
	t.Logf("fallback blocked=%t via %v", verdict.blocked, calls)
}
