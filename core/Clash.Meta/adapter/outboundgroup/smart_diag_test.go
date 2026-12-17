package outboundgroup

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

type smartDiagCapture struct {
	mu     sync.Mutex
	events []SmartDiagEvent
}

func (c *smartDiagCapture) append(ev SmartDiagEvent) {
	c.mu.Lock()
	c.events = append(c.events, ev)
	c.mu.Unlock()
}

func (c *smartDiagCapture) snapshot() []SmartDiagEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]SmartDiagEvent(nil), c.events...)
}

func (c *smartDiagCapture) wait(t *testing.T, kind string) SmartDiagEvent {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		events := c.snapshot()
		for _, ev := range events {
			if ev.E == kind {
				return ev
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no %q event emitted, got %+v", kind, c.snapshot())
	return SmartDiagEvent{}
}

func captureSmartDiag(t *testing.T) (*smartDiagCapture, func()) {
	t.Helper()
	c := &smartDiagCapture{}
	oldHook := SmartDiagHook
	SmartDiagHook = c.append
	ConfigureSmartDiag(true)
	return c, func() {
		ConfigureSmartDiag(false)
		SmartDiagHook = oldHook
	}
}

func TestSmartDiagConnSuccessEvent(t *testing.T) {
	events, cleanup := captureSmartDiag(t)
	defer cleanup()

	a := newFakeProxy("A", 100)
	a.dialConn = &fakeConn{readData: []byte("ok")}
	b := newFakeProxy("B", 120)
	b.dialConn = &fakeConn{readData: []byte("ok")}
	s := newTestSmartWithProxies(a, b)
	meta := &C.Metadata{Host: "www.example.com"}

	conn, err := s.DialContext(context.Background(), meta)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := conn.Write([]byte("hi")); err != nil {
		t.Fatalf("write: %v", err)
	}
	time.Sleep(2 * time.Millisecond)
	buf := make([]byte, 2)
	if _, err := conn.Read(buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	_ = conn.Close()

	ev := events.wait(t, "conn")
	if ev.Out != "ok" || ev.Pick != "A" || ev.Win != "A" {
		t.Fatalf("unexpected conn event: %+v", ev)
	}
	if ev.Site != "example.com" || ev.Group != "smart" {
		t.Fatalf("site/group mismatch: %+v", ev)
	}
	if len(ev.Cands) != 2 || ev.Cands[0].Name != "A" || ev.Cands[1].Name != "B" {
		t.Fatalf("candidates missing: %+v", ev.Cands)
	}
	if len(ev.Att) != 1 || ev.Att[0].Name != "A" || !ev.Att[0].OK {
		t.Fatalf("attempts missing: %+v", ev.Att)
	}
	if ev.WaitMs <= 0 {
		t.Fatalf("wait_ms = %v, want > 0", ev.WaitMs)
	}
	if ev.Err != "" {
		t.Fatalf("success event carried error %q", ev.Err)
	}
}

func TestSmartDiagConnFailureEvent(t *testing.T) {
	events, cleanup := captureSmartDiag(t)
	defer cleanup()

	a := newFakeProxy("A", 100)
	a.dialErr = errors.New("dial tcp: connection refused")
	b := newFakeProxy("B", 120)
	b.dialErr = errors.New("dial tcp: connection refused")
	s := newTestSmartWithProxies(a, b)
	meta := &C.Metadata{Host: "example.com"}

	if _, err := s.DialContext(context.Background(), meta); err == nil {
		t.Fatal("dial succeeded, want error")
	}
	ev := events.wait(t, "conn")
	if ev.Out != "fail" || ev.Err != "refused" {
		t.Fatalf("unexpected failure event: %+v", ev)
	}
	if len(ev.Att) != 2 {
		t.Fatalf("attempts = %d, want 2: %+v", len(ev.Att), ev.Att)
	}
	for _, att := range ev.Att {
		if att.OK || att.Err != "refused" || att.Ms < 0 {
			t.Fatalf("unexpected attempt: %+v", att)
		}
	}
}

func TestSmartDiagDisabledEmitsNothing(t *testing.T) {
	var mu sync.Mutex
	var got []SmartDiagEvent
	oldHook := SmartDiagHook
	SmartDiagHook = func(ev SmartDiagEvent) {
		mu.Lock()
		got = append(got, ev)
		mu.Unlock()
	}
	defer func() {
		ConfigureSmartDiag(false)
		SmartDiagHook = oldHook
	}()
	ConfigureSmartDiag(false)

	a := newFakeProxy("A", 100)
	a.dialConn = &fakeConn{readData: []byte("ok")}
	s := newTestSmartWithProxies(a)
	conn, err := s.DialContext(context.Background(), &C.Metadata{Host: "example.com"})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_, _ = conn.Read(make([]byte, 2))
	_ = conn.Close()
	mu.Lock()
	n := len(got)
	mu.Unlock()
	if n != 0 {
		t.Fatalf("disabled diagnostics emitted %d events", n)
	}
}
