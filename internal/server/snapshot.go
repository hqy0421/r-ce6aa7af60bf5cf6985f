package server

import (
	"fmt"
	"time"

	"leasecanvas/internal/journal"
)

func (s *Service) Snapshot() journal.Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return journal.Snapshot{Version: 2, CreatedAt: s.clock.Now(), LastSequence: s.log.NextSequence() - 1, Leases: s.leases.Snapshot(), Handoffs: s.handoffs.List(), Pools: s.pools.Snapshot()}
}
func (s *Service) SaveSnapshot(path string) (journal.Verification, error) {
	snapshot := s.Snapshot()
	verification, err := journal.VerifySnapshot(snapshot, snapshot.CreatedAt)
	if err != nil {
		return verification, err
	}
	if err := journal.WriteSnapshot(path, snapshot); err != nil {
		return verification, err
	}
	loaded, err := journal.ReadSnapshot(path)
	if err != nil {
		return verification, err
	}
	if loaded.LastSequence != snapshot.LastSequence {
		return verification, fmt.Errorf("server: snapshot sequence changed after write")
	}
	return verification, nil
}

type RestorePreview struct {
	SnapshotSequence  uint64    `json:"snapshot_sequence"`
	JournalEvents     int       `json:"journal_events"`
	ReplayEvents      int       `json:"replay_events"`
	SnapshotCreatedAt time.Time `json:"snapshot_created_at"`
	Compatible        bool      `json:"compatible"`
	Reason            string    `json:"reason,omitempty"`
}

func PreviewRestore(snapshotPath, journalPath string, configGeneration uint64) (RestorePreview, error) {
	snapshot, err := journal.ReadSnapshot(snapshotPath)
	if err != nil {
		return RestorePreview{}, err
	}
	scan, err := journal.Scan(journalPath)
	if err != nil {
		return RestorePreview{}, err
	}
	preview := RestorePreview{SnapshotSequence: snapshot.LastSequence, JournalEvents: len(scan.Events), SnapshotCreatedAt: snapshot.CreatedAt}
	if snapshot.Pools.Generation != configGeneration {
		preview.Reason = fmt.Sprintf("snapshot pool generation %d does not match config %d", snapshot.Pools.Generation, configGeneration)
		return preview, nil
	}
	for _, event := range scan.Events {
		if event.Sequence > snapshot.LastSequence {
			preview.ReplayEvents++
		}
	}
	if snapshot.LastSequence > uint64(len(scan.Events)) {
		preview.Reason = "snapshot is ahead of journal"
		return preview, nil
	}
	preview.Compatible = true
	return preview, nil
}
