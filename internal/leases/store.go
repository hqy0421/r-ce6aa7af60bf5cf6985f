// Package leases implements the authoritative lease state machine and its
// identity/resource indexes. Persistence is supplied by the server so replay
// can use the same Apply path as live commits.
package leases

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

type State string

const (
	Offered  State = "offered"
	Active   State = "active"
	Released State = "released"
	Expired  State = "expired"
	Declined State = "declined"
)

type RelayBinding struct {
	CircuitID string `json:"circuit_id,omitempty"`
	RemoteID  string `json:"remote_id,omitempty"`
	Link      string `json:"link,omitempty"`
	ChainHash string `json:"chain_hash,omitempty"`
}

type Lease struct {
	ID             string       `json:"id"`
	Generation     uint64       `json:"generation"`
	Identity       string       `json:"identity"`
	ClientID       string       `json:"client_id"`
	BindingID      string       `json:"binding_id"`
	Family         string       `json:"family"`
	PoolID         string       `json:"pool_id"`
	PoolGeneration uint64       `json:"pool_generation"`
	Resource       string       `json:"resource"`
	State          State        `json:"state"`
	OfferToken     string       `json:"offer_token,omitempty"`
	TransactionID  uint32       `json:"transaction_id,omitempty"`
	AcquiredAt     time.Time    `json:"acquired_at,omitempty"`
	T1At           time.Time    `json:"t1_at,omitempty"`
	T2At           time.Time    `json:"t2_at,omitempty"`
	ExpiresAt      time.Time    `json:"expires_at,omitempty"`
	UpdatedAt      time.Time    `json:"updated_at"`
	Relay          RelayBinding `json:"relay,omitempty"`
	PreviousID     string       `json:"previous_id,omitempty"`
	Reason         string       `json:"reason,omitempty"`
}

func (l Lease) Clone() Lease { return l }

func (l Lease) Occupies(at time.Time) bool {
	if l.State == Offered {
		return at.Before(l.ExpiresAt)
	}
	return l.State == Active && at.Before(l.ExpiresAt)
}

func (l Lease) Validate() error {
	if l.ID == "" || l.Identity == "" || l.PoolID == "" || l.Resource == "" {
		return errors.New("leases: id, identity, pool and resource are required")
	}
	if l.Generation == 0 {
		return errors.New("leases: generation must be positive")
	}
	switch l.State {
	case Offered:
		if l.OfferToken == "" {
			return errors.New("leases: offered lease has no token")
		}
		if l.ExpiresAt.IsZero() {
			return errors.New("leases: offered lease has no deadline")
		}
	case Active:
		if l.AcquiredAt.IsZero() || l.T1At.IsZero() || l.T2At.IsZero() || l.ExpiresAt.IsZero() {
			return errors.New("leases: active lease has incomplete timing")
		}
		if l.T1At.Before(l.AcquiredAt) || l.T2At.Before(l.T1At) || l.ExpiresAt.Before(l.T2At) {
			return errors.New("leases: active timing is not monotonic")
		}
	case Released, Expired, Declined:
	default:
		return fmt.Errorf("leases: unknown state %q", l.State)
	}
	return nil
}

func LeaseID(identity, poolID, resource string, generation uint64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%d", identity, poolID, resource, generation)))
	return "lease-" + hex.EncodeToString(sum[:10])
}

func OfferToken(identity, poolID, resource string, transaction uint32, now time.Time) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%d\x00%d", identity, poolID, resource, transaction, now.UnixNano())))
	return hex.EncodeToString(sum[:16])
}

type Snapshot struct {
	Leases []Lease `json:"leases"`
}

type Store struct {
	mu         sync.RWMutex
	byID       map[string]Lease
	byIdentity map[string]string
	byResource map[string]string
	byToken    map[string]string
}

func NewStore() *Store {
	return &Store{byID: map[string]Lease{}, byIdentity: map[string]string{}, byResource: map[string]string{}, byToken: map[string]string{}}
}

func resourceKey(pool, resource string) string { return pool + "|" + resource }

func (s *Store) Get(id string) (Lease, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	l, ok := s.byID[id]
	return l.Clone(), ok
}
func (s *Store) ByIdentity(identity string) (Lease, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.byIdentity[strings.ToLower(identity)]
	if !ok {
		return Lease{}, false
	}
	l, ok := s.byID[id]
	return l.Clone(), ok
}
func (s *Store) ByResource(pool, resource string) (Lease, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.byResource[resourceKey(pool, resource)]
	if !ok {
		return Lease{}, false
	}
	l, ok := s.byID[id]
	return l.Clone(), ok
}
func (s *Store) ByOfferToken(token string) (Lease, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.byToken[token]
	if !ok {
		return Lease{}, false
	}
	l, ok := s.byID[id]
	return l.Clone(), ok
}

func (s *Store) NextGeneration(identity string) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if id, ok := s.byIdentity[strings.ToLower(identity)]; ok {
		return s.byID[id].Generation + 1
	}
	var max uint64
	for _, l := range s.byID {
		if strings.EqualFold(l.Identity, identity) && l.Generation > max {
			max = l.Generation
		}
	}
	return max + 1
}

func (s *Store) Apply(next Lease) error {
	if err := next.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if next.PreviousID != "" && next.PreviousID != next.ID {
		if prior, ok := s.byID[next.PreviousID]; ok {
			delete(s.byIdentity, strings.ToLower(prior.Identity))
			delete(s.byResource, resourceKey(prior.PoolID, prior.Resource))
			if prior.OfferToken != "" {
				delete(s.byToken, prior.OfferToken)
			}
			delete(s.byID, next.PreviousID)
		}
	}
	identity := strings.ToLower(next.Identity)
	resKey := resourceKey(next.PoolID, next.Resource)
	if old, ok := s.byID[next.ID]; ok && next.Generation < old.Generation {
		return fmt.Errorf("leases: stale generation %d for %s, current %d", next.Generation, next.ID, old.Generation)
	}
	if next.Occupies(next.UpdatedAt) {
		if otherID, ok := s.byIdentity[identity]; ok && otherID != next.ID {
			if other := s.byID[otherID]; other.Occupies(next.UpdatedAt) {
				return fmt.Errorf("leases: identity %s already owns %s", identity, other.ID)
			}
		}
		if otherID, ok := s.byResource[resKey]; ok && otherID != next.ID {
			if other := s.byID[otherID]; other.Occupies(next.UpdatedAt) {
				return fmt.Errorf("leases: resource %s already owned by %s", resKey, other.ID)
			}
		}
	}
	if old, ok := s.byID[next.ID]; ok {
		if old.OfferToken != "" && old.OfferToken != next.OfferToken {
			delete(s.byToken, old.OfferToken)
		}
		if !next.Occupies(next.UpdatedAt) {
			delete(s.byIdentity, strings.ToLower(old.Identity))
			delete(s.byResource, resourceKey(old.PoolID, old.Resource))
		}
	}
	s.byID[next.ID] = next.Clone()
	if next.Occupies(next.UpdatedAt) {
		s.byIdentity[identity] = next.ID
		s.byResource[resKey] = next.ID
	}
	if next.State == Offered && next.OfferToken != "" {
		s.byToken[next.OfferToken] = next.ID
	} else if next.OfferToken != "" {
		delete(s.byToken, next.OfferToken)
	}
	return nil
}

func (s *Store) BuildOffer(identity, clientID, bindingID, family, poolID, resource string, poolGeneration uint64, transaction uint32, relay RelayBinding, now time.Time, ttl time.Duration) (Lease, error) {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	gen := s.NextGeneration(identity)
	l := Lease{Generation: gen, Identity: strings.ToLower(identity), ClientID: clientID, BindingID: bindingID, Family: family, PoolID: poolID, PoolGeneration: poolGeneration, Resource: resource, State: Offered, TransactionID: transaction, UpdatedAt: now, ExpiresAt: now.Add(ttl), Relay: relay}
	l.ID = LeaseID(l.Identity, poolID, resource, gen)
	l.OfferToken = OfferToken(l.Identity, poolID, resource, transaction, now)
	return l, l.Validate()
}

func Activate(offer Lease, token string, transaction uint32, now time.Time, lease time.Duration) (Lease, error) {
	if offer.State != Offered {
		return Lease{}, fmt.Errorf("leases: %s is not an offer", offer.ID)
	}
	if offer.OfferToken == "" || token != offer.OfferToken {
		return Lease{}, errors.New("leases: offer token mismatch")
	}
	if transaction != offer.TransactionID {
		return Lease{}, errors.New("leases: transaction does not own offer")
	}
	if !now.Before(offer.ExpiresAt) {
		return Lease{}, errors.New("leases: offer expired")
	}
	if lease <= 0 {
		return Lease{}, errors.New("leases: lease duration must be positive")
	}
	next := offer
	next.PreviousID = offer.ID
	next.State = Active
	next.Generation++
	next.AcquiredAt = now
	next.UpdatedAt = now
	next.T1At = now.Add(lease / 2)
	next.T2At = now.Add(lease * 7 / 8)
	next.ExpiresAt = now.Add(lease)
	next.OfferToken = ""
	next.ID = LeaseID(next.Identity, next.PoolID, next.Resource, next.Generation)
	return next, next.Validate()
}

func RenewLease(current Lease, now time.Time, lease time.Duration, reason string) (Lease, error) {
	if current.State != Active {
		return Lease{}, fmt.Errorf("leases: %s is not active", current.ID)
	}
	if !now.Before(current.ExpiresAt) {
		return Lease{}, errors.New("leases: lease is already expired")
	}
	if lease <= 0 {
		return Lease{}, errors.New("leases: lease duration must be positive")
	}
	next := current
	next.PreviousID = current.ID
	next.Generation++
	next.ID = LeaseID(next.Identity, next.PoolID, next.Resource, next.Generation)
	next.AcquiredAt = now
	next.T1At = now.Add(lease / 2)
	next.T2At = now.Add(lease * 7 / 8)
	next.ExpiresAt = now.Add(lease)
	next.UpdatedAt = now
	next.Reason = reason
	return next, next.Validate()
}

func Terminal(current Lease, state State, now time.Time, reason string) (Lease, error) {
	if state != Released && state != Expired && state != Declined {
		return Lease{}, fmt.Errorf("leases: %s is not terminal", state)
	}
	next := current
	next.PreviousID = current.ID
	next.Generation++
	next.ID = LeaseID(next.Identity, next.PoolID, next.Resource, next.Generation)
	next.State = state
	next.UpdatedAt = now
	next.Reason = reason
	next.OfferToken = ""
	return next, next.Validate()
}

func (s *Store) Occupying(now time.Time) []Lease {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []Lease{}
	for _, l := range s.byID {
		if l.Occupies(now) {
			out = append(out, l.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
func (s *Store) Active() []Lease {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []Lease{}
	for _, l := range s.byID {
		if l.State == Active {
			out = append(out, l.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
func (s *Store) List() []Lease {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Lease, 0, len(s.byID))
	for _, l := range s.byID {
		out = append(out, l.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *Store) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := Snapshot{}
	for _, l := range s.byID {
		out.Leases = append(out.Leases, l.Clone())
	}
	sort.Slice(out.Leases, func(i, j int) bool {
		if out.Leases[i].UpdatedAt.Equal(out.Leases[j].UpdatedAt) {
			return out.Leases[i].ID < out.Leases[j].ID
		}
		return out.Leases[i].UpdatedAt.Before(out.Leases[j].UpdatedAt)
	})
	return out
}

func (s *Store) Restore(snapshot Snapshot) error {
	fresh := NewStore()
	sort.SliceStable(snapshot.Leases, func(i, j int) bool { return snapshot.Leases[i].UpdatedAt.Before(snapshot.Leases[j].UpdatedAt) })
	for _, l := range snapshot.Leases {
		if err := fresh.Apply(l); err != nil {
			return fmt.Errorf("leases: restore %s: %w", l.ID, err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byID = fresh.byID
	s.byIdentity = fresh.byIdentity
	s.byResource = fresh.byResource
	s.byToken = fresh.byToken
	return nil
}

func (s *Store) CheckInvariants(at time.Time) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	identities := map[string]string{}
	resources := map[string]string{}
	for id, l := range s.byID {
		if err := l.Validate(); err != nil {
			return fmt.Errorf("leases: %s: %w", id, err)
		}
		if !l.Occupies(at) {
			continue
		}
		ik := strings.ToLower(l.Identity)
		if prior, ok := identities[ik]; ok && prior != id {
			return fmt.Errorf("leases: identity %s occupies %s and %s", ik, prior, id)
		}
		identities[ik] = id
		rk := resourceKey(l.PoolID, l.Resource)
		if prior, ok := resources[rk]; ok && prior != id {
			return fmt.Errorf("leases: resource %s occupies %s and %s", rk, prior, id)
		}
		resources[rk] = id
	}
	return nil
}
