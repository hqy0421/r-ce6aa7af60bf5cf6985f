package renew

import (
	"container/heap"
	"errors"
	"sort"
	"sync"
	"time"
)

// DeadlineWheel is an indexed priority queue for lease expiry. It keeps only
// the newest generation of each logical identity, so a renewal does not leave
// an older deadline capable of expiring the new lease.
type DeadlineWheel struct {
	mu    sync.Mutex
	items deadlineHeap
	byKey map[string]*deadlineItem
	seq   uint64
}

type Deadline struct {
	Identity   string    `json:"identity"`
	LeaseID    string    `json:"lease_id"`
	Generation uint64    `json:"generation"`
	At         time.Time `json:"at"`
}

type deadlineItem struct {
	Deadline
	sequence uint64
	index    int
}

type deadlineHeap []*deadlineItem

func (h deadlineHeap) Len() int { return len(h) }
func (h deadlineHeap) Less(i, j int) bool {
	if h[i].At.Equal(h[j].At) {
		return h[i].sequence < h[j].sequence
	}
	return h[i].At.Before(h[j].At)
}
func (h deadlineHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *deadlineHeap) Push(v any) {
	item := v.(*deadlineItem)
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *deadlineHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	item.index = -1
	*h = old[:n-1]
	return item
}

func NewDeadlineWheel() *DeadlineWheel { return &DeadlineWheel{byKey: map[string]*deadlineItem{}} }

func (w *DeadlineWheel) Schedule(d Deadline) error {
	if d.Identity == "" || d.LeaseID == "" || d.Generation == 0 || d.At.IsZero() {
		return errors.New("renew: incomplete deadline")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if current, ok := w.byKey[d.Identity]; ok {
		if d.Generation < current.Generation {
			return errors.New("renew: stale deadline generation")
		}
		current.Deadline = d
		w.seq++
		current.sequence = w.seq
		heap.Fix(&w.items, current.index)
		return nil
	}
	w.seq++
	item := &deadlineItem{Deadline: d, sequence: w.seq}
	w.byKey[d.Identity] = item
	heap.Push(&w.items, item)
	return nil
}

func (w *DeadlineWheel) Cancel(identity, leaseID string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	item, ok := w.byKey[identity]
	if !ok || (leaseID != "" && item.LeaseID != leaseID) {
		return false
	}
	heap.Remove(&w.items, item.index)
	delete(w.byKey, identity)
	return true
}

func (w *DeadlineWheel) Due(now time.Time, limit int) []Deadline {
	w.mu.Lock()
	defer w.mu.Unlock()
	if limit <= 0 {
		limit = len(w.items)
	}
	out := make([]Deadline, 0, min(limit, len(w.items)))
	for len(w.items) > 0 && len(out) < limit {
		item := w.items[0]
		if now.Before(item.At) {
			break
		}
		heap.Pop(&w.items)
		delete(w.byKey, item.Identity)
		out = append(out, item.Deadline)
	}
	return out
}

func (w *DeadlineWheel) Peek() (Deadline, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.items) == 0 {
		return Deadline{}, false
	}
	return w.items[0].Deadline, true
}

func (w *DeadlineWheel) Snapshot() []Deadline {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]Deadline, 0, len(w.items))
	for _, item := range w.items {
		out = append(out, item.Deadline)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].At.Equal(out[j].At) {
			return out[i].Identity < out[j].Identity
		}
		return out[i].At.Before(out[j].At)
	})
	return out
}

func (w *DeadlineWheel) Restore(deadlines []Deadline) error {
	fresh := NewDeadlineWheel()
	for _, d := range deadlines {
		if err := fresh.Schedule(d); err != nil {
			return err
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.items, w.byKey, w.seq = fresh.items, fresh.byKey, fresh.seq
	return nil
}
