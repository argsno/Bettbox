package route

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/metacubex/http"
	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/adapter/outboundgroup"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel"
)

type testRecorder struct {
	code   int
	header http.Header
	body   bytes.Buffer
}

func newTestRecorder() *testRecorder {
	return &testRecorder{code: http.StatusOK, header: make(http.Header)}
}

func (r *testRecorder) Header() http.Header         { return r.header }
func (r *testRecorder) WriteHeader(statusCode int)  { r.code = statusCode }
func (r *testRecorder) Write(p []byte) (int, error) { return r.body.Write(p) }

func TestProxyAvoidRoutes(t *testing.T) {
	outboundgroup.ClearAvoidedProxies()
	defer outboundgroup.ClearAvoidedProxies()

	prevProxies := tunnel.Proxies()
	proxyA := adapter.NewProxy(&namedDirectAdapter{ProxyAdapter: outbound.NewDirect(), name: "NodeA"})
	tunnel.UpdateProxies(map[string]C.Proxy{"NodeA": proxyA}, nil)
	defer tunnel.UpdateProxies(prevProxies, nil)

	h := proxyRouter()

	// POST /NodeA/avoid
	req, _ := http.NewRequest("POST", "/NodeA/avoid", nil)
	rec := newTestRecorder()
	h.ServeHTTP(rec, req)
	if rec.code != 204 {
		t.Fatalf("POST /NodeA/avoid status = %d, want 204", rec.code)
	}

	// GET /avoided must NOT be captured by /{name}
	req, _ = http.NewRequest("GET", "/avoided", nil)
	rec = newTestRecorder()
	h.ServeHTTP(rec, req)
	if rec.code != 200 {
		t.Fatalf("GET /avoided status = %d, want 200", rec.code)
	}
	var body struct {
		Avoided []string `json:"avoided"`
	}
	if err := json.Unmarshal(rec.body.Bytes(), &body); err != nil {
		t.Fatalf("decode GET /avoided: %v", err)
	}
	if len(body.Avoided) != 1 || body.Avoided[0] != "NodeA" {
		t.Fatalf("GET /avoided = %v, want [NodeA]", body.Avoided)
	}

	// DELETE /NodeA/avoid
	req, _ = http.NewRequest("DELETE", "/NodeA/avoid", nil)
	rec = newTestRecorder()
	h.ServeHTTP(rec, req)
	if rec.code != 204 {
		t.Fatalf("DELETE /NodeA/avoid status = %d, want 204", rec.code)
	}
	if outboundgroup.IsProxyAvoided("NodeA") {
		t.Fatalf("NodeA should no longer be avoided")
	}

	// PUT /avoided
	req, _ = http.NewRequest("PUT", "/avoided", bytes.NewBufferString(`{"proxies":["NodeA","NodeB"]}`))
	rec = newTestRecorder()
	h.ServeHTTP(rec, req)
	if rec.code != 200 {
		t.Fatalf("PUT /avoided status = %d, want 200", rec.code)
	}
	if !outboundgroup.IsProxyAvoided("NodeA") || !outboundgroup.IsProxyAvoided("NodeB") {
		t.Fatalf("PUT /avoided did not update avoided set")
	}
}

type namedDirectAdapter struct {
	C.ProxyAdapter
	name string
}

func (n *namedDirectAdapter) Name() string { return n.name }
