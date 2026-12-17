package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"core/state"

	"github.com/metacubex/mihomo/adapter/outboundgroup"
)

func fixedNow(t time.Time) func() time.Time {
	return func() time.Time { return t }
}

func TestSmartDiagWriterWritesJSONL(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.Local)
	w := &smartDiagFileWriter{
		dir:           dir,
		retentionDays: 14,
		maxBytes:      1 << 20,
		now:           fixedNow(now),
	}
	defer w.close()
	w.write(outboundgroup.SmartDiagEvent{
		E:       "conn",
		TS:      now.UnixMilli(),
		V:       42,
		Profile: "main",
		Net:     "aabbccdd",
		Group:   "smart",
		Site:    "example.com",
		Pick:    "HK-01",
		Out:     "ok",
		TTFBMs:  123.4,
		Win:     "HK-01",
	})
	w.flush(true)
	path := filepath.Join(dir, "smart-2026-12-16.jsonl")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 1 {
		t.Fatalf("line count = %d, want 1, data=%q", len(lines), data)
	}
	var got outboundgroup.SmartDiagEvent
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatalf("unmarshal line: %v", err)
	}
	if got.E != "conn" || got.Group != "smart" || got.Pick != "HK-01" || got.TTFBMs != 123.4 || got.V != 42 || got.Profile != "main" || got.Net != "aabbccdd" {
		t.Fatalf("unexpected record: %+v", got)
	}
}

func TestSmartDiagWriterRotatesAndPurges(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.Local)
	// Older than retention (14 days): cutoff is 2026-12-02.
	oldPath := filepath.Join(dir, "smart-2026-12-01.jsonl")
	if err := os.WriteFile(oldPath, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	keepPath := filepath.Join(dir, "smart-2026-12-15.jsonl")
	if err := os.WriteFile(keepPath, []byte("1234567890\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	w := &smartDiagFileWriter{
		dir:           dir,
		retentionDays: 14,
		maxBytes:      8,
		now:           fixedNow(now),
	}
	w.write(outboundgroup.SmartDiagEvent{E: "conn", TS: now.UnixMilli(), Group: "g"})
	w.close()

	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("expired file still exists: %v", err)
	}
	if _, err := os.Stat(keepPath); !os.IsNotExist(err) {
		t.Fatalf("oldest file over maxBytes still exists: %v", err)
	}
	cur := filepath.Join(dir, "smart-2026-12-16.jsonl")
	if _, err := os.Stat(cur); err != nil {
		t.Fatalf("current file missing: %v", err)
	}
	// Rotation: a line for the next day opens a new file and closes the old one.
	next := now.AddDate(0, 0, 1)
	w2 := &smartDiagFileWriter{
		dir:           dir,
		retentionDays: 14,
		maxBytes:      1 << 20,
		now:           fixedNow(next),
	}
	w2.write(outboundgroup.SmartDiagEvent{E: "conn", TS: next.UnixMilli()})
	w2.write(outboundgroup.SmartDiagEvent{E: "conn", TS: now.UnixMilli()})
	w2.close()
	for _, path := range []string{cur, filepath.Join(dir, "smart-2026-12-17.jsonl")} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("rotated file %s missing: %v", path, err)
		}
	}
}

func TestSmartDiagServiceToggleFlushClear(t *testing.T) {
	home := t.TempDir()
	oldMeta := smartDiagSvc.meta.Load()
	oldVersion := version
	oldProfile := state.CurrentState.CurrentProfileName
	defer func() {
		configureSmartDiag(false)
		outboundgroup.ConfigureSmartDiag(false)
		smartDiagSvc.mu.Lock()
		smartDiagSvc.homeDir = ""
		smartDiagSvc.enabled = false
		smartDiagSvc.running = false
		smartDiagSvc.ops = nil
		smartDiagSvc.mu.Unlock()
		smartDiagSvc.meta.Store(oldMeta)
		smartDiagSvc.dropped.Store(0)
		version = oldVersion
		state.CurrentState.CurrentProfileName = oldProfile
	}()

	version = 7
	state.CurrentState.CurrentProfileName = "test-profile"
	setSmartDiagHome(home)
	updateSmartDiagMeta()
	configureSmartDiag(true)
	if !outboundgroup.SmartDiagIsEnabled() {
		t.Fatal("SmartDiagIsEnabled() = false after configure(true)")
	}

	smartDiagHook(outboundgroup.SmartDiagEvent{
		E: "conn", Group: "smart", Site: "example.com", Pick: "A", Out: "ok", TTFBMs: 55.5,
	})
	if !smartDiagFlush() {
		t.Fatal("smartDiagFlush() = false")
	}
	cur := filepath.Join(home, "smart-log", "smart-"+time.Now().Format("2006-01-02")+".jsonl")
	data, err := os.ReadFile(cur)
	if err != nil {
		t.Fatalf("read current log %s: %v", cur, err)
	}
	if !strings.Contains(string(data), `"pick":"A"`) || !strings.Contains(string(data), `"profile":"test-profile"`) {
		t.Fatalf("log missing expected fields: %s", data)
	}
	status := handleGetSmartDiagStatus()
	if !strings.Contains(status, `"enabled":true`) || !strings.Contains(status, `"files":1`) {
		t.Fatalf("unexpected status: %s", status)
	}

	configureSmartDiag(false)
	if outboundgroup.SmartDiagIsEnabled() {
		t.Fatal("SmartDiagIsEnabled() = true after configure(false)")
	}
	if !handleClearSmartDiagLog() {
		t.Fatal("handleClearSmartDiagLog() = false")
	}
	if _, err := os.Stat(cur); !os.IsNotExist(err) {
		t.Fatalf("log file survived clear: %v", err)
	}
	// Writes while disabled must not create files.
	smartDiagHook(outboundgroup.SmartDiagEvent{E: "conn", Group: "smart"})
	smartDiagFlush()
	if _, err := os.Stat(cur); !os.IsNotExist(err) {
		t.Fatalf("disabled hook wrote a file: %v", err)
	}
}
