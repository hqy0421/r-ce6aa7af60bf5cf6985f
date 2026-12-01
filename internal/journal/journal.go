// Package journal provides a durable append-only event log with framed JSON,
// sequence validation, CRC checking, tail truncation recovery, and explicit
// refusal to skip corruption in the middle of the log.
package journal

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"leasecanvas/internal/handoff"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
)

var frameMagic = [4]byte{'L', 'C', 'J', '2'}

type EventKind string

const (
	LeaseApplied   EventKind = "lease-applied"
	PoolSnapshot   EventKind = "pool-snapshot"
	Checkpoint     EventKind = "checkpoint"
	HandoffApplied EventKind = "handoff-applied"
)

type Event struct {
	Sequence uint64          `json:"sequence"`
	Kind     EventKind       `json:"kind"`
	At       time.Time       `json:"at"`
	Lease    *leases.Lease   `json:"lease,omitempty"`
	Pools    *pools.Snapshot `json:"pools,omitempty"`
	Handoff  *handoff.Plan   `json:"handoff,omitempty"`
	Note     string          `json:"note,omitempty"`
}

func (e Event) Validate() error {
	if e.Sequence == 0 {
		return errors.New("journal: event sequence must be positive")
	}
	if e.At.IsZero() {
		return errors.New("journal: event time is required")
	}
	switch e.Kind {
	case LeaseApplied:
		if e.Lease == nil {
			return errors.New("journal: lease event has no lease")
		}
		if err := e.Lease.Validate(); err != nil {
			return err
		}
	case HandoffApplied:
		if e.Handoff == nil {
			return errors.New("journal: handoff event has no plan")
		}
		if err := e.Handoff.Validate(); err != nil {
			return err
		}
	case PoolSnapshot:
		if e.Pools == nil {
			return errors.New("journal: pool snapshot event has no snapshot")
		}
	case Checkpoint:
	default:
		return fmt.Errorf("journal: unknown event kind %q", e.Kind)
	}
	return nil
}

type ScanResult struct {
	Events         []Event
	LastGoodOffset int64
	TailTruncated  bool
	Bytes          int64
}

type FaultPoint string

const (
	FaultNone        FaultPoint = ""
	FaultAfterHeader FaultPoint = "after-header"
	FaultMidPayload  FaultPoint = "mid-payload"
	FaultBeforeSync  FaultPoint = "before-sync"
)

type Log struct {
	mu    sync.Mutex
	path  string
	file  *os.File
	next  uint64
	fault FaultPoint
}

func Open(path string) (*Log, ScanResult, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, ScanResult{}, err
	}
	result, err := Scan(path)
	if err != nil {
		return nil, result, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, result, err
	}
	if result.TailTruncated {
		if err := f.Truncate(result.LastGoodOffset); err != nil {
			f.Close()
			return nil, result, err
		}
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, result, err
	}
	return &Log{path: path, file: f, next: uint64(len(result.Events)) + 1}, result, nil
}

func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}
func (l *Log) SetFault(point FaultPoint) { l.mu.Lock(); defer l.mu.Unlock(); l.fault = point }
func (l *Log) NextSequence() uint64      { l.mu.Lock(); defer l.mu.Unlock(); return l.next }

func encodeFrame(e Event) ([]byte, error) {
	payload, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	if len(payload) > 16*1024*1024 {
		return nil, errors.New("journal: event exceeds 16 MiB")
	}
	var b bytes.Buffer
	b.Write(frameMagic[:])
	_ = binary.Write(&b, binary.BigEndian, uint32(len(payload)))
	_ = binary.Write(&b, binary.BigEndian, crc32.ChecksumIEEE(payload))
	b.Write(payload)
	return b.Bytes(), nil
}

func (l *Log) Append(e Event) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return errors.New("journal: log is closed")
	}
	e.Sequence = l.next
	if e.At.IsZero() {
		e.At = time.Now().UTC()
	}
	if err := e.Validate(); err != nil {
		return err
	}
	frame, err := encodeFrame(e)
	if err != nil {
		return err
	}
	start, err := l.file.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	write := func(part []byte) error { _, err := l.file.Write(part); return err }
	if l.fault == FaultAfterHeader {
		if err := write(frame[:12]); err != nil {
			return err
		}
		l.fault = FaultNone
		return errors.New("journal: injected failure after header")
	}
	if l.fault == FaultMidPayload {
		cut := 12 + (len(frame)-12)/2
		if err := write(frame[:cut]); err != nil {
			return err
		}
		l.fault = FaultNone
		return errors.New("journal: injected failure mid-payload")
	}
	if err := write(frame); err != nil {
		_ = l.file.Truncate(start)
		return err
	}
	if l.fault == FaultBeforeSync {
		l.fault = FaultNone
		return errors.New("journal: injected failure before sync")
	}
	if err := l.file.Sync(); err != nil {
		_ = l.file.Truncate(start)
		_, _ = l.file.Seek(0, io.SeekEnd)
		return err
	}
	l.next++
	return nil
}

func Scan(path string) (ScanResult, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return ScanResult{}, nil
	}
	if err != nil {
		return ScanResult{}, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return ScanResult{}, err
	}
	r := bufio.NewReader(f)
	result := ScanResult{Bytes: stat.Size()}
	var offset int64
	var expected uint64 = 1
	for offset < stat.Size() {
		start := offset
		header := make([]byte, 12)
		n, err := io.ReadFull(r, header)
		offset += int64(n)
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			result.TailTruncated = true
			result.LastGoodOffset = start
			return result, nil
		}
		if err != nil {
			return result, err
		}
		if !bytes.Equal(header[:4], frameMagic[:]) {
			return result, fmt.Errorf("journal: invalid magic at offset %d", start)
		}
		length := int(binary.BigEndian.Uint32(header[4:8]))
		wantCRC := binary.BigEndian.Uint32(header[8:12])
		if length <= 0 || length > 16*1024*1024 {
			return result, fmt.Errorf("journal: invalid frame length %d at offset %d", length, start)
		}
		payload := make([]byte, length)
		n, err = io.ReadFull(r, payload)
		offset += int64(n)
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			result.TailTruncated = true
			result.LastGoodOffset = start
			return result, nil
		}
		if err != nil {
			return result, err
		}
		if got := crc32.ChecksumIEEE(payload); got != wantCRC {
			return result, fmt.Errorf("journal: crc mismatch at offset %d", start)
		}
		var e Event
		if err := json.Unmarshal(payload, &e); err != nil {
			return result, fmt.Errorf("journal: event at offset %d: %w", start, err)
		}
		if e.Sequence != expected {
			return result, fmt.Errorf("journal: sequence %d at offset %d, expected %d", e.Sequence, start, expected)
		}
		if err := e.Validate(); err != nil {
			return result, fmt.Errorf("journal: invalid event %d: %w", e.Sequence, err)
		}
		result.Events = append(result.Events, e)
		expected++
		result.LastGoodOffset = offset
	}
	return result, nil
}

type LegacyLease struct {
	ClientID     string `json:"client_id"`
	BindingID    string `json:"binding_id"`
	Family       string `json:"family"`
	PoolID       string `json:"pool_id"`
	Resource     string `json:"resource"`
	AcquiredUnix int64  `json:"acquired_unix"`
	T1Seconds    int64  `json:"t1_seconds"`
	T2Seconds    int64  `json:"t2_seconds"`
	LeaseSeconds int64  `json:"lease_seconds"`
	RelayLink    string `json:"relay_link,omitempty"`
}

func ReadLegacyV1(path string) ([]LegacyLease, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 64*1024), 1024*1024)
	var out []LegacyLease
	line := 0
	for scan.Scan() {
		line++
		raw := bytes.TrimSpace(scan.Bytes())
		if len(raw) == 0 {
			continue
		}
		var l LegacyLease
		if err := json.Unmarshal(raw, &l); err != nil {
			return nil, fmt.Errorf("journal: legacy line %d: %w", line, err)
		}
		if l.ClientID == "" || l.PoolID == "" || l.Resource == "" || l.LeaseSeconds <= 0 {
			return nil, fmt.Errorf("journal: legacy line %d is incomplete", line)
		}
		out = append(out, l)
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
