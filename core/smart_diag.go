package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"core/state"
	"github.com/metacubex/mihomo/adapter/outboundgroup"
)

const (
	smartDiagDirName       = "smart-log"
	smartDiagFilePrefix    = "smart-"
	smartDiagFileSuffix    = ".jsonl"
	smartDiagRetentionDays = 14
	smartDiagMaxBytes      = 32 << 20
	smartDiagQueueSize     = 2048
)

type smartDiagMeta struct {
	V       int
	Profile string
	Net     string
}

type smartDiagOp struct {
	event *outboundgroup.SmartDiagEvent
	kind  string // "", "flush", "clear", "stop"
	done  chan struct{}
}

type smartDiagService struct {
	mu      sync.Mutex
	enabled bool
	homeDir string
	running bool
	ops     chan smartDiagOp
	dropped atomic.Uint64
	meta    atomic.Pointer[smartDiagMeta]
}

var smartDiagSvc smartDiagService

func init() {
	outboundgroup.SmartDiagHook = smartDiagHook
}

func smartDiagNetHash(key string) string {
	if key == "" {
		return ""
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return fmt.Sprintf("%08x", h.Sum32())
}

// updateSmartDiagMeta snapshots the fields every event carries and returns the
// previous snapshot so state changes can be logged explicitly.
func updateSmartDiagMeta() (prev, cur *smartDiagMeta) {
	prev = smartDiagSvc.meta.Load()
	cur = &smartDiagMeta{
		V:       version,
		Profile: state.CurrentState.CurrentProfileName,
		Net:     smartDiagNetHash(state.CurrentState.NetworkKey),
	}
	smartDiagSvc.meta.Store(cur)
	return prev, cur
}

func smartDiagHook(ev outboundgroup.SmartDiagEvent) {
	s := &smartDiagSvc
	s.mu.Lock()
	if !s.enabled || s.ops == nil {
		s.mu.Unlock()
		return
	}
	ops := s.ops
	s.mu.Unlock()

	if ev.TS == 0 {
		ev.TS = time.Now().UnixMilli()
	}
	if m := s.meta.Load(); m != nil {
		ev.V = m.V
		ev.Profile = m.Profile
		ev.Net = m.Net
	}
	select {
	case ops <- smartDiagOp{event: &ev}:
	default:
		s.dropped.Add(1)
	}
}

func setSmartDiagHome(homeDir string) {
	s := &smartDiagSvc
	s.mu.Lock()
	s.homeDir = homeDir
	if s.enabled && !s.running && homeDir != "" {
		s.startLocked()
	}
	s.mu.Unlock()
}

func (s *smartDiagService) startLocked() {
	ops := make(chan smartDiagOp, smartDiagQueueSize)
	s.ops = ops
	s.running = true
	home := s.homeDir
	go s.run(ops, home)
}

func configureSmartDiag(enabled bool) {
	s := &smartDiagSvc
	s.mu.Lock()
	was := s.enabled
	s.enabled = enabled
	if enabled && !s.running && s.homeDir != "" {
		s.startLocked()
	}
	var ops chan smartDiagOp
	stop := false
	if !enabled && was {
		ops = s.ops
		s.ops = nil
		s.running = false
		stop = ops != nil
	}
	s.mu.Unlock()

	outboundgroup.ConfigureSmartDiag(enabled)
	if stop {
		done := make(chan struct{}, 1)
		select {
		case ops <- smartDiagOp{kind: "stop", done: done}:
			select {
			case <-done:
			case <-time.After(5 * time.Second):
			}
		case <-time.After(2 * time.Second):
		}
	}
}

func shutdownSmartDiag() {
	configureSmartDiag(false)
}

func (s *smartDiagService) run(ops chan smartDiagOp, homeDir string) {
	w := &smartDiagFileWriter{
		dir:           filepath.Join(homeDir, smartDiagDirName),
		retentionDays: smartDiagRetentionDays,
		maxBytes:      smartDiagMaxBytes,
		now:           time.Now,
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	defer w.close()
	for {
		select {
		case op := <-ops:
			switch op.kind {
			case "stop":
				w.close()
				if op.done != nil {
					close(op.done)
				}
				return
			case "flush":
				w.flush(true)
				if op.done != nil {
					close(op.done)
				}
			case "clear":
				w.flush(true)
				w.close()
				_ = removeSmartDiagFiles(w.dir)
				if op.done != nil {
					close(op.done)
				}
			default:
				if op.event != nil {
					w.write(*op.event)
				}
				if op.done != nil {
					w.flush(true)
					close(op.done)
				}
			}
		case <-ticker.C:
			if w.dirty {
				w.flush(false)
			}
		}
	}
}

func smartDiagControl(kind string) bool {
	s := &smartDiagSvc
	s.mu.Lock()
	running := s.running && s.ops != nil
	var ops chan smartDiagOp
	home := s.homeDir
	if running {
		ops = s.ops
	}
	s.mu.Unlock()
	if !running {
		if kind == "clear" && home != "" {
			_ = removeSmartDiagFiles(filepath.Join(home, smartDiagDirName))
			return true
		}
		return false
	}
	done := make(chan struct{}, 1)
	select {
	case ops <- smartDiagOp{kind: kind, done: done}:
	case <-time.After(2 * time.Second):
		return false
	}
	select {
	case <-done:
		return true
	case <-time.After(5 * time.Second):
		return false
	}
}

func smartDiagFlush() bool {
	return smartDiagControl("flush")
}

func smartDiagClear() bool {
	ok := smartDiagControl("clear")
	if ok {
		smartDiagSvc.dropped.Store(0)
	}
	return ok
}

func removeSmartDiagFiles(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, smartDiagFilePrefix) && strings.HasSuffix(name, smartDiagFileSuffix) {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
	return nil
}

func smartDiagDirStats(dir string) (files int, bytes int64) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, 0
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, smartDiagFilePrefix) || !strings.HasSuffix(name, smartDiagFileSuffix) {
			continue
		}
		if info, err := entry.Info(); err == nil {
			files++
			bytes += info.Size()
		}
	}
	return files, bytes
}

type smartDiagFileWriter struct {
	dir           string
	retentionDays int
	maxBytes      int64
	now           func() time.Time

	file  *os.File
	buf   *bufio.Writer
	day   string
	dirty bool
}

func (w *smartDiagFileWriter) nowTime() time.Time {
	if w.now != nil {
		return w.now()
	}
	return time.Now()
}

func (w *smartDiagFileWriter) write(ev outboundgroup.SmartDiagEvent) {
	if w.dir == "" {
		return
	}
	ts := ev.TS
	if ts == 0 {
		ts = w.nowTime().UnixMilli()
	}
	day := time.UnixMilli(ts).Format("2006-01-02")
	if w.day != day || w.file == nil {
		w.close()
		if err := w.open(day); err != nil {
			return
		}
		w.purge()
	}
	if w.buf == nil {
		return
	}
	data, err := json.Marshal(ev)
	if err != nil {
		return
	}
	if _, err := w.buf.Write(data); err != nil {
		return
	}
	if err := w.buf.WriteByte('\n'); err != nil {
		return
	}
	w.dirty = true
}

func (w *smartDiagFileWriter) open(day string) error {
	if err := os.MkdirAll(w.dir, 0o700); err != nil {
		return err
	}
	path := filepath.Join(w.dir, smartDiagFilePrefix+day+smartDiagFileSuffix)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	w.file = file
	w.buf = bufio.NewWriterSize(file, 64<<10)
	w.day = day
	w.dirty = false
	return nil
}

func (w *smartDiagFileWriter) flush(sync bool) {
	if w.buf != nil && w.dirty {
		if err := w.buf.Flush(); err == nil {
			w.dirty = false
		}
	}
	if sync && w.file != nil {
		_ = w.file.Sync()
	}
}

func (w *smartDiagFileWriter) close() {
	if w.file == nil {
		return
	}
	w.flush(true)
	_ = w.file.Close()
	w.file = nil
	w.buf = nil
	w.day = ""
	w.dirty = false
}

// purge removes day files older than retentionDays and then the oldest files
// until the directory fits maxBytes. The current day file is never removed.
func (w *smartDiagFileWriter) purge() {
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return
	}
	now := w.nowTime()
	cutoff := now.AddDate(0, 0, -w.retentionDays).Format("2006-01-02")
	type fileInfo struct {
		name string
		day  string
		size int64
	}
	files := make([]fileInfo, 0, len(entries))
	var total int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, smartDiagFilePrefix) || !strings.HasSuffix(name, smartDiagFileSuffix) {
			continue
		}
		day := strings.TrimSuffix(strings.TrimPrefix(name, smartDiagFilePrefix), smartDiagFileSuffix)
		info, err := entry.Info()
		if err != nil {
			continue
		}
		if day < cutoff && day != w.day {
			_ = os.Remove(filepath.Join(w.dir, name))
			continue
		}
		files = append(files, fileInfo{name: name, day: day, size: info.Size()})
		total += info.Size()
	}
	if w.maxBytes <= 0 || total <= w.maxBytes {
		return
	}
	sort.Slice(files, func(i, j int) bool { return files[i].day < files[j].day })
	for _, f := range files {
		if total <= w.maxBytes {
			break
		}
		if f.day == w.day {
			continue
		}
		if err := os.Remove(filepath.Join(w.dir, f.name)); err == nil {
			total -= f.size
		}
	}
}

func handleGetSmartDiagStatus() string {
	s := &smartDiagSvc
	s.mu.Lock()
	enabled := s.enabled
	home := s.homeDir
	s.mu.Unlock()
	files, bytes := smartDiagDirStats(filepath.Join(home, smartDiagDirName))
	status := map[string]any{
		"enabled":       enabled,
		"files":         files,
		"bytes":         bytes,
		"dropped":       s.dropped.Load(),
		"retentionDays": smartDiagRetentionDays,
	}
	data, err := json.Marshal(status)
	if err != nil {
		return "{}"
	}
	return string(data)
}

func handleFlushSmartDiagLog() bool {
	return smartDiagFlush()
}

func handleClearSmartDiagLog() bool {
	return smartDiagClear()
}

// emitSmartDiagStateChanges logs profile/network transitions when diagnostics
// are on, so later analysis can segment sessions by network and profile.
func emitSmartDiagStateChanges(prev, cur *smartDiagMeta) {
	if prev == nil || cur == nil || !outboundgroup.SmartDiagIsEnabled() {
		return
	}
	if prev.Net != cur.Net && prev.Net != "" {
		smartDiagHook(outboundgroup.SmartDiagEvent{E: "state", Action: "network"})
	}
	if prev.Profile != cur.Profile && prev.Profile != "" {
		smartDiagHook(outboundgroup.SmartDiagEvent{E: "state", Action: "profile"})
	}
}
