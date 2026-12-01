package journal

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"leasecanvas/internal/handoff"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
)

var snapshotMagic = [4]byte{'L', 'C', 'S', '2'}

type Snapshot struct {
	Version      int             `json:"version"`
	CreatedAt    time.Time       `json:"created_at"`
	LastSequence uint64          `json:"last_sequence"`
	Leases       leases.Snapshot `json:"leases"`
	Handoffs     []handoff.Plan  `json:"handoffs,omitempty"`
	Pools        pools.Snapshot  `json:"pools"`
}

func (s Snapshot) Validate() error {
	if s.Version != 2 {
		return fmt.Errorf("journal: unsupported snapshot version %d", s.Version)
	}
	if s.CreatedAt.IsZero() {
		return errors.New("journal: snapshot has no creation time")
	}
	seen := map[string]struct{}{}
	for _, l := range s.Leases.Leases {
		if err := l.Validate(); err != nil {
			return fmt.Errorf("journal: snapshot lease %s: %w", l.ID, err)
		}
		if _, ok := seen[l.ID]; ok {
			return fmt.Errorf("journal: snapshot repeats lease %s", l.ID)
		}
		seen[l.ID] = struct{}{}
	}
	plans := handoff.NewRegistry()
	for _, p := range s.Handoffs {
		if err := p.Validate(); err != nil {
			return fmt.Errorf("journal: snapshot handoff %s: %w", p.ID, err)
		}
		if err := plans.Apply(p); err != nil {
			return fmt.Errorf("journal: snapshot handoff %s: %w", p.ID, err)
		}
	}
	return nil
}

func encodeSnapshot(snapshot Snapshot) ([]byte, error) {
	if err := snapshot.Validate(); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(snapshot)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	out.Write(snapshotMagic[:])
	_ = binary.Write(&out, binary.BigEndian, uint64(len(payload)))
	_ = binary.Write(&out, binary.BigEndian, crc32.ChecksumIEEE(payload))
	out.Write(payload)
	return out.Bytes(), nil
}

// WriteSnapshot uses write-sync-rename-directory-sync so a crash leaves either
// the prior complete snapshot or the new complete snapshot. The temporary file
// is unique to the destination and never treated as authoritative on reopen.
func WriteSnapshot(path string, snapshot Snapshot) error {
	encoded, err := encodeSnapshot(snapshot)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".leasecanvas-snapshot-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	ok = true
	return nil
}

func ReadSnapshot(path string) (Snapshot, error) {
	f, err := os.Open(path)
	if err != nil {
		return Snapshot{}, err
	}
	defer f.Close()
	header := make([]byte, 16)
	if _, err := io.ReadFull(f, header); err != nil {
		return Snapshot{}, fmt.Errorf("journal: snapshot header: %w", err)
	}
	if !bytes.Equal(header[:4], snapshotMagic[:]) {
		return Snapshot{}, errors.New("journal: invalid snapshot magic")
	}
	length := binary.BigEndian.Uint64(header[4:12])
	if length == 0 || length > 256*1024*1024 {
		return Snapshot{}, fmt.Errorf("journal: invalid snapshot length %d", length)
	}
	want := binary.BigEndian.Uint32(header[12:16])
	payload := make([]byte, int(length))
	if _, err := io.ReadFull(f, payload); err != nil {
		return Snapshot{}, fmt.Errorf("journal: snapshot payload: %w", err)
	}
	var extra [1]byte
	if n, _ := f.Read(extra[:]); n != 0 {
		return Snapshot{}, errors.New("journal: trailing snapshot bytes")
	}
	if got := crc32.ChecksumIEEE(payload); got != want {
		return Snapshot{}, fmt.Errorf("journal: snapshot checksum %08x, expected %08x", got, want)
	}
	var snapshot Snapshot
	if err := json.Unmarshal(payload, &snapshot); err != nil {
		return Snapshot{}, err
	}
	if err := snapshot.Validate(); err != nil {
		return Snapshot{}, err
	}
	return snapshot, nil
}

type Verification struct {
	LeaseCount    int      `json:"lease_count"`
	ClaimCount    int      `json:"claim_count"`
	MissingClaims []string `json:"missing_claims,omitempty"`
	StaleClaims   []string `json:"stale_claims,omitempty"`
}

func VerifySnapshot(snapshot Snapshot, at time.Time) (Verification, error) {
	if err := snapshot.Validate(); err != nil {
		return Verification{}, err
	}
	v := Verification{LeaseCount: len(snapshot.Leases.Leases), ClaimCount: len(snapshot.Pools.Used)}
	want := map[string]string{}
	for _, l := range snapshot.Leases.Leases {
		if l.Occupies(at) {
			want[l.PoolID+"|"+l.Resource] = l.ID
		}
	}
	for resource, id := range want {
		if got, ok := snapshot.Pools.Used[resource]; !ok || got != id {
			v.MissingClaims = append(v.MissingClaims, resource)
		}
	}
	for resource, id := range snapshot.Pools.Used {
		if want[resource] != id {
			v.StaleClaims = append(v.StaleClaims, resource)
		}
	}
	sort.Strings(v.MissingClaims)
	sort.Strings(v.StaleClaims)
	if len(v.MissingClaims) > 0 || len(v.StaleClaims) > 0 {
		return v, errors.New("journal: snapshot lease and pool claims disagree")
	}
	return v, nil
}
