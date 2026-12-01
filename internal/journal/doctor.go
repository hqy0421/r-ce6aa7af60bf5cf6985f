package journal

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"
)

type FrameDiagnosis struct {
	Offset    int64     `json:"offset"`
	End       int64     `json:"end"`
	Length    int       `json:"length"`
	Sequence  uint64    `json:"sequence,omitempty"`
	Kind      EventKind `json:"kind,omitempty"`
	CRCValid  bool      `json:"crc_valid"`
	JSONValid bool      `json:"json_valid"`
	Error     string    `json:"error,omitempty"`
}
type Diagnosis struct {
	Path           string           `json:"path"`
	Size           int64            `json:"size"`
	Frames         []FrameDiagnosis `json:"frames"`
	LastGoodOffset int64            `json:"last_good_offset"`
	TailDamage     bool             `json:"tail_damage"`
	MidLogDamage   bool             `json:"mid_log_damage"`
	SequenceIssues []string         `json:"sequence_issues,omitempty"`
}

// Diagnose never mutates the journal. Unlike Scan it keeps frame boundaries
// and continues only when the current length field provides a safe boundary.
// It never claims that events after a corrupt frame are recoverable.
func Diagnose(path string) (Diagnosis, error) {
	f, err := os.Open(path)
	if err != nil {
		return Diagnosis{}, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return Diagnosis{}, err
	}
	result := Diagnosis{Path: path, Size: stat.Size()}
	var offset int64
	expected := uint64(1)
	for offset < stat.Size() {
		start := offset
		header := make([]byte, 12)
		n, readErr := io.ReadFull(f, header)
		offset += int64(n)
		frame := FrameDiagnosis{Offset: start}
		if readErr != nil {
			frame.End = offset
			frame.Error = readErr.Error()
			result.Frames = append(result.Frames, frame)
			result.TailDamage = true
			break
		}
		if !bytes.Equal(header[:4], frameMagic[:]) {
			frame.End = offset
			frame.Error = "invalid magic"
			result.Frames = append(result.Frames, frame)
			result.MidLogDamage = offset < stat.Size()
			result.TailDamage = !result.MidLogDamage
			break
		}
		length := int(binary.BigEndian.Uint32(header[4:8]))
		frame.Length = length
		if length <= 0 || length > 16*1024*1024 {
			frame.End = offset
			frame.Error = fmt.Sprintf("invalid length %d", length)
			result.Frames = append(result.Frames, frame)
			result.MidLogDamage = offset < stat.Size()
			result.TailDamage = !result.MidLogDamage
			break
		}
		payload := make([]byte, length)
		n, readErr = io.ReadFull(f, payload)
		offset += int64(n)
		frame.End = offset
		if readErr != nil {
			frame.Error = readErr.Error()
			result.Frames = append(result.Frames, frame)
			result.TailDamage = true
			break
		}
		want := binary.BigEndian.Uint32(header[8:12])
		frame.CRCValid = crc32.ChecksumIEEE(payload) == want
		if !frame.CRCValid {
			frame.Error = "crc mismatch"
			result.Frames = append(result.Frames, frame)
			result.MidLogDamage = offset < stat.Size()
			result.TailDamage = !result.MidLogDamage
			if result.MidLogDamage {
				continue
			}
			break
		}
		var event Event
		if err := json.Unmarshal(payload, &event); err != nil {
			frame.Error = err.Error()
			result.Frames = append(result.Frames, frame)
			result.MidLogDamage = offset < stat.Size()
			result.TailDamage = !result.MidLogDamage
			continue
		}
		frame.JSONValid = true
		frame.Sequence = event.Sequence
		frame.Kind = event.Kind
		if event.Sequence != expected {
			result.SequenceIssues = append(result.SequenceIssues, fmt.Sprintf("offset %d has sequence %d, expected %d", start, event.Sequence, expected))
		} else {
			expected++
		}
		if err := event.Validate(); err != nil {
			frame.Error = err.Error()
		} else if len(result.SequenceIssues) == 0 && !result.MidLogDamage {
			result.LastGoodOffset = offset
		}
		result.Frames = append(result.Frames, frame)
	}
	return result, nil
}

type SalvagePlan struct {
	Source               string   `json:"source"`
	Destination          string   `json:"destination"`
	CopyBytes            int64    `json:"copy_bytes"`
	RecoverableSequences []uint64 `json:"recoverable_sequences"`
	Refused              bool     `json:"refused"`
	Reason               string   `json:"reason,omitempty"`
}

func PlanTailSalvage(source, destination string) (SalvagePlan, error) {
	diagnosis, err := Diagnose(source)
	if err != nil {
		return SalvagePlan{}, err
	}
	plan := SalvagePlan{Source: source, Destination: destination, CopyBytes: diagnosis.LastGoodOffset}
	for _, frame := range diagnosis.Frames {
		if frame.End <= diagnosis.LastGoodOffset && frame.CRCValid && frame.JSONValid {
			plan.RecoverableSequences = append(plan.RecoverableSequences, frame.Sequence)
		}
	}
	if diagnosis.MidLogDamage {
		plan.Refused = true
		plan.Reason = "damage is not confined to an incomplete final frame"
	}
	if !diagnosis.TailDamage && !diagnosis.MidLogDamage {
		plan.Refused = true
		plan.Reason = "journal is already complete"
	}
	if destination == source {
		plan.Refused = true
		plan.Reason = "salvage destination must differ from source"
	}
	return plan, nil
}
func ExecuteSalvage(plan SalvagePlan) error {
	if plan.Refused {
		return fmt.Errorf("journal: salvage refused: %s", plan.Reason)
	}
	if plan.CopyBytes < 0 {
		return fmt.Errorf("journal: invalid copy length")
	}
	if _, err := os.Stat(plan.Destination); err == nil {
		return fmt.Errorf("journal: destination already exists")
	}
	src, err := os.Open(plan.Source)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := os.OpenFile(plan.Destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		_ = dst.Close()
		if !ok {
			_ = os.Remove(plan.Destination)
		}
	}()
	written, err := io.CopyN(dst, src, plan.CopyBytes)
	if err != nil {
		return err
	}
	if written != plan.CopyBytes {
		return fmt.Errorf("journal: copied %d of %d bytes", written, plan.CopyBytes)
	}
	if err := dst.Sync(); err != nil {
		return err
	}
	if err := dst.Close(); err != nil {
		return err
	}
	scan, err := Scan(plan.Destination)
	if err != nil {
		return err
	}
	got := make([]uint64, 0, len(scan.Events))
	for _, event := range scan.Events {
		got = append(got, event.Sequence)
	}
	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
	want := append([]uint64(nil), plan.RecoverableSequences...)
	sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
	if fmt.Sprint(got) != fmt.Sprint(want) {
		return fmt.Errorf("journal: salvaged sequences %v, planned %v", got, want)
	}
	ok = true
	return nil
}
