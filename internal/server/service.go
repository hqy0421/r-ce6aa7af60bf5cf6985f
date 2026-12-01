// Package server composes wire parsing, relay selection, pool ownership,
// durable journal commits, and lease timing into the production UDP service.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"time"

	"leasecanvas/internal/handoff"
	"leasecanvas/internal/journal"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
	"leasecanvas/internal/relay"
	"leasecanvas/internal/renew"
	"leasecanvas/internal/wire"
)

type Clock interface{ Now() time.Time }
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now().UTC() }

type Config struct {
	ServerID          string       `json:"server_id"`
	Listen            string       `json:"listen"`
	JournalPath       string       `json:"journal_path"`
	OfferSeconds      int64        `json:"offer_seconds"`
	SweepMilliseconds int64        `json:"sweep_milliseconds"`
	Pools             pools.Config `json:"pools"`
}

func LoadConfig(path string) (Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var c Config
	if err := json.Unmarshal(b, &c); err != nil {
		return Config{}, err
	}
	if c.ServerID == "" {
		return Config{}, errors.New("server: server_id is required")
	}
	if c.Listen == "" {
		c.Listen = "127.0.0.1:6767"
	}
	if c.JournalPath == "" {
		c.JournalPath = "var/leases.lcj"
	}
	if c.OfferSeconds <= 0 {
		c.OfferSeconds = 30
	}
	if c.SweepMilliseconds <= 0 {
		c.SweepMilliseconds = 250
	}
	return c, nil
}

type Audit struct {
	At          time.Time `json:"at"`
	Remote      string    `json:"remote,omitempty"`
	Type        string    `json:"type"`
	Transaction uint32    `json:"transaction,omitempty"`
	Outcome     string    `json:"outcome"`
	LeaseID     string    `json:"lease_id,omitempty"`
	Resource    string    `json:"resource,omitempty"`
	Detail      string    `json:"detail,omitempty"`
}

type Service struct {
	mu       sync.Mutex
	cfg      Config
	clock    Clock
	pools    *pools.Manager
	leases   *leases.Store
	handoffs *handoff.Registry
	log      *journal.Log
	audit    io.Writer
}

func Open(cfg Config, clock Clock, audit io.Writer) (*Service, journal.ScanResult, error) {
	if clock == nil {
		clock = RealClock{}
	}
	if audit == nil {
		audit = io.Discard
	}
	pm, err := pools.NewManager(cfg.Pools)
	if err != nil {
		return nil, journal.ScanResult{}, err
	}
	log, scan, err := journal.Open(cfg.JournalPath)
	if err != nil {
		return nil, scan, err
	}
	s := &Service{cfg: cfg, clock: clock, pools: pm, leases: leases.NewStore(), handoffs: handoff.NewRegistry(), log: log, audit: audit}
	for _, event := range scan.Events {
		switch event.Kind {
		case journal.LeaseApplied:
			if event.Lease != nil {
				if err := s.leases.Apply(*event.Lease); err != nil {
					log.Close()
					return nil, scan, fmt.Errorf("server: replay event %d: %w", event.Sequence, err)
				}
			}
		case journal.HandoffApplied:
			if event.Handoff != nil {
				if err := s.handoffs.Apply(*event.Handoff); err != nil {
					log.Close()
					return nil, scan, fmt.Errorf("server: replay handoff event %d: %w", event.Sequence, err)
				}
			}
		}
	}
	for _, l := range s.leases.Occupying(clock.Now()) {
		if err := pm.Claim(l.PoolID, l.Resource, l.ID); err != nil {
			log.Close()
			return nil, scan, fmt.Errorf("server: rebuild pool claim for %s: %w", l.ID, err)
		}
	}
	if err := s.checkHandoffConsistency(clock.Now()); err != nil {
		log.Close()
		return nil, scan, err
	}
	return s, scan, nil
}

func (s *Service) Close() error                             { return s.log.Close() }
func (s *Service) Store() *leases.Store                     { return s.leases }
func (s *Service) Pools() *pools.Manager                    { return s.pools }
func (s *Service) Handoffs() *handoff.Registry              { return s.handoffs }
func (s *Service) SetJournalFault(point journal.FaultPoint) { s.log.SetFault(point) }

func (s *Service) writeAudit(a Audit) {
	a.At = s.clock.Now()
	b, _ := json.Marshal(a)
	_, _ = fmt.Fprintln(s.audit, string(b))
}

func (s *Service) appendLease(l leases.Lease) error {
	return s.log.Append(journal.Event{Kind: journal.LeaseApplied, At: s.clock.Now(), Lease: &l})
}

func (s *Service) appendHandoff(p handoff.Plan) error {
	return s.log.Append(journal.Event{Kind: journal.HandoffApplied, At: s.clock.Now(), Handoff: &p})
}

// checkHandoffConsistency verifies after replay that every live plan still
// matches the lease reality: a donor lease crossing its own deadline would
// mean the boundary was violated, and a recipient lease may only exist once
// the boundary has been reached.
func (s *Service) checkHandoffConsistency(now time.Time) error {
	for _, p := range s.handoffs.List() {
		if !p.LiveAt(now) {
			continue
		}
		if l, ok := s.leases.ByResource(p.PoolID, p.Resource); ok && l.Occupies(now) {
			switch {
			case strings.EqualFold(l.Identity, p.To):
				if !p.PastDeadline(now) {
					return fmt.Errorf("server: handoff %s recipient occupies %s before the deadline", p.ID, p.Resource)
				}
			case strings.EqualFold(l.Identity, p.From):
				if l.ExpiresAt.After(p.Deadline) {
					return fmt.Errorf("server: handoff %s donor lease expiry %s crosses deadline %s", p.ID, l.ExpiresAt, p.Deadline)
				}
			default:
				return fmt.Errorf("server: handoff %s resource held by third party %s", p.ID, l.Identity)
			}
		}
	}
	return nil
}

func relaySource(addr net.Addr) netip.Addr {
	if u, ok := addr.(*net.UDPAddr); ok {
		if a, ok := netip.AddrFromSlice(u.IP); ok {
			return a.Unmap()
		}
	}
	return netip.Addr{}
}

func (s *Service) Handle(m wire.Message, source netip.Addr) (wire.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	if err := m.ValidateRequest(); err != nil {
		return wire.Message{}, err
	}
	identity, err := m.Identity()
	if err != nil && m.Type != wire.Inform {
		return wire.Message{}, err
	}
	switch m.Type {
	case wire.Discover:
		return s.discover(m, identity, source, now)
	case wire.Request:
		return s.request(m, identity, now)
	case wire.Renew:
		return s.renew(m, identity, renew.Renew, now)
	case wire.Rebind:
		return s.renew(m, identity, renew.Rebind, now)
	case wire.Release:
		return s.terminal(m, identity, leases.Released, "client release", now)
	case wire.Decline:
		return s.terminal(m, identity, leases.Declined, "client decline", now)
	case wire.Inform:
		r := wire.Reply(m, wire.Ack)
		r.ServerID = s.cfg.ServerID
		return r, nil
	default:
		return wire.Message{}, fmt.Errorf("server: request type %s is not accepted", m.Type)
	}
}

func (s *Service) discover(m wire.Message, identity string, source netip.Addr, now time.Time) (wire.Message, error) {
	if current, ok := s.leases.ByIdentity(identity); ok && current.State == leases.Active && now.Before(current.ExpiresAt) {
		if d := s.handoffs.CanOccupy(current.PoolID, current.Resource, identity, now); !d.Allowed {
			return s.nak(m, errors.New(d.Reason)), nil
		}
		r := wire.Reply(m, wire.Offer)
		s.fillReply(&r, current, now)
		return r, nil
	}
	selection, err := relay.Select(s.pools, m, source)
	if err != nil {
		return s.nak(m, err), nil
	}
	// Evaluate the handoff boundary before pool allocation when the client
	// names a resource. Candidate otherwise degrades a blocked explicit
	// request into a different free address, which would silently bypass the
	// transfer guard and hand the client an address it never asked for.
	if m.Requested != "" {
		p, ok := s.pools.Pool(selection.Pool.ID)
		if !ok {
			return s.nak(m, fmt.Errorf("server: unknown pool %s", selection.Pool.ID)), nil
		}
		canonical, err := p.CanonicalResource(m.Requested)
		if err != nil {
			return s.nak(m, err), nil
		}
		if d := s.handoffs.CanOccupy(selection.Pool.ID, canonical, identity, now); !d.Allowed {
			return s.nak(m, errors.New(d.Reason)), nil
		}
	}
	resource, err := s.pools.Candidate(selection.Pool.ID, identity, m.Requested)
	if err != nil {
		return s.nak(m, err), nil
	}
	if d := s.handoffs.CanOccupy(selection.Pool.ID, resource, identity, now); !d.Allowed {
		return s.nak(m, errors.New(d.Reason)), nil
	}
	offer, err := s.leases.BuildOffer(identity, m.ClientID, m.BindingID, m.Family.String(), selection.Pool.ID, resource, s.pools.Generation(), m.TransactionID, selection.Binding, now, time.Duration(s.cfg.OfferSeconds)*time.Second)
	if err != nil {
		return wire.Message{}, err
	}
	if err := s.appendLease(offer); err != nil {
		return s.nak(m, fmt.Errorf("durable offer failed: %w", err)), nil
	}
	if err := s.pools.Claim(offer.PoolID, offer.Resource, offer.ID); err != nil {
		return wire.Message{}, err
	}
	if err := s.leases.Apply(offer); err != nil {
		return wire.Message{}, err
	}
	r := wire.Reply(m, wire.Offer)
	s.fillReply(&r, offer, now)
	s.writeAudit(Audit{Type: m.Type.String(), Transaction: m.TransactionID, Outcome: "offered", LeaseID: offer.ID, Resource: offer.Resource})
	return r, nil
}

func (s *Service) request(m wire.Message, identity string, now time.Time) (wire.Message, error) {
	if m.OfferToken == "" {
		if current, ok := s.leases.ByIdentity(identity); ok && current.State == leases.Active && now.Before(current.ExpiresAt) && (m.Requested == "" || m.Requested == current.Resource) {
			if d := s.handoffs.CanOccupy(current.PoolID, current.Resource, identity, now); !d.Allowed {
				return s.nak(m, errors.New(d.Reason)), nil
			}
			r := wire.Reply(m, wire.Ack)
			s.fillReply(&r, current, now)
			return r, nil
		}
		return s.nak(m, errors.New("request has no valid offer token")), nil
	}
	offer, ok := s.leases.ByOfferToken(m.OfferToken)
	if !ok {
		return s.nak(m, errors.New("unknown offer token")), nil
	}
	if offer.Identity != identity {
		return s.nak(m, errors.New("offer belongs to another identity")), nil
	}
	if m.Requested != "" && m.Requested != offer.Resource {
		return s.nak(m, errors.New("requested resource differs from offer")), nil
	}
	if d := s.handoffs.CanOccupy(offer.PoolID, offer.Resource, identity, now); !d.Allowed {
		return s.nak(m, errors.New(d.Reason)), nil
	}
	p, _ := s.pools.Pool(offer.PoolID)
	duration := time.Duration(p.ClampLease(int64(m.LeaseSeconds))) * time.Second
	active, err := leases.Activate(offer, m.OfferToken, m.TransactionID, now, duration)
	if err != nil {
		return s.nak(m, err), nil
	}
	if err := s.appendLease(active); err != nil {
		return s.nak(m, fmt.Errorf("durable activation failed: %w", err)), nil
	}
	if err := s.pools.Transfer(active.PoolID, active.Resource, offer.ID, active.ID); err != nil {
		return wire.Message{}, err
	}
	if err := s.leases.Apply(active); err != nil {
		return wire.Message{}, err
	}
	if plan, ok := s.handoffs.LiveForResource(active.PoolID, active.Resource); ok && strings.EqualFold(identity, plan.To) {
		done, err := handoff.MarkCompleted(plan, now, "recipient activated lease")
		if err != nil {
			return wire.Message{}, err
		}
		if err := s.appendHandoff(done); err != nil {
			return s.nak(m, fmt.Errorf("durable handoff completion failed: %w", err)), nil
		}
		if err := s.handoffs.Apply(done); err != nil {
			return wire.Message{}, err
		}
		s.writeAudit(Audit{Type: "HANDOFF", Outcome: "completed", LeaseID: active.ID, Resource: active.Resource, Detail: done.ID})
	}
	r := wire.Reply(m, wire.Ack)
	s.fillReply(&r, active, now)
	s.writeAudit(Audit{Type: m.Type.String(), Transaction: m.TransactionID, Outcome: "active", LeaseID: active.ID, Resource: active.Resource})
	return r, nil
}

func (s *Service) renew(m wire.Message, identity string, intent renew.Intent, now time.Time) (wire.Message, error) {
	current, ok := s.leases.ByIdentity(identity)
	if !ok {
		return s.nak(m, errors.New("identity has no lease")), nil
	}
	if m.Requested != "" && m.Requested != current.Resource {
		return s.nak(m, errors.New("renewal resource differs from active lease")), nil
	}
	decision := renew.Decide(current, intent, s.cfg.ServerID, m.ServerID, len(m.Relay) > 0, now)
	if !decision.Allowed {
		return s.nak(m, errors.New(decision.Reason)), nil
	}
	p, ok := s.pools.Pool(current.PoolID)
	if !ok {
		return wire.Message{}, fmt.Errorf("server: lease references missing pool %s", current.PoolID)
	}
	duration := time.Duration(p.ClampLease(int64(m.LeaseSeconds))) * time.Second
	// A live handoff on this resource pins the donor's renewal to the
	// cutover deadline and arms the plan on first contact. The deadline can
	// never shorten an expiry the donor has already been promised.
	if plan, live := s.handoffs.LiveForResource(current.PoolID, current.Resource); live {
		capped, _, shouldArm, capErr := s.handoffs.CapRenewal(current.PoolID, current.Resource, identity, now, duration, current.ExpiresAt)
		if capErr != nil {
			return s.nak(m, capErr), nil
		}
		if shouldArm {
			armed, armErr := handoff.MarkArmed(plan, now)
			if armErr != nil {
				return wire.Message{}, armErr
			}
			if err := s.appendHandoff(armed); err != nil {
				return s.nak(m, fmt.Errorf("durable handoff arming failed: %w", err)), nil
			}
			if err := s.handoffs.Apply(armed); err != nil {
				return wire.Message{}, err
			}
			s.writeAudit(Audit{Type: "HANDOFF", Outcome: "armed", LeaseID: current.ID, Resource: current.Resource, Detail: armed.ID})
		}
		duration = capped
	}
	next, err := leases.RenewLease(current, now, duration, string(intent))
	if err != nil {
		return s.nak(m, err), nil
	}
	if err := s.appendLease(next); err != nil {
		return s.nak(m, fmt.Errorf("durable renewal failed: %w", err)), nil
	}
	if err := s.pools.Transfer(next.PoolID, next.Resource, current.ID, next.ID); err != nil {
		return wire.Message{}, err
	}
	if err := s.leases.Apply(next); err != nil {
		return wire.Message{}, err
	}
	r := wire.Reply(m, wire.Ack)
	s.fillReply(&r, next, now)
	s.writeAudit(Audit{Type: m.Type.String(), Transaction: m.TransactionID, Outcome: "renewed", LeaseID: next.ID, Resource: next.Resource, Detail: string(decision.Phase)})
	return r, nil
}

func (s *Service) terminal(m wire.Message, identity string, state leases.State, reason string, now time.Time) (wire.Message, error) {
	current, ok := s.leases.ByIdentity(identity)
	if !ok {
		return s.nak(m, errors.New("identity has no lease")), nil
	}
	if m.Requested != "" && m.Requested != current.Resource {
		return s.nak(m, errors.New("resource differs from active lease")), nil
	}
	next, err := leases.Terminal(current, state, now, reason)
	if err != nil {
		return wire.Message{}, err
	}
	if err := s.appendLease(next); err != nil {
		return s.nak(m, fmt.Errorf("durable terminal transition failed: %w", err)), nil
	}
	if err := s.pools.Release(current.PoolID, current.Resource, current.ID); err != nil {
		return wire.Message{}, err
	}
	if err := s.leases.Apply(next); err != nil {
		return wire.Message{}, err
	}
	// A lawful donor release before the boundary leaves the plan live: only
	// the recipient may now claim. A late release cannot reach this point for
	// a recipient-owned resource because identities differ and the lease
	// store indexes one occupying lease per resource.
	if plan, live := s.handoffs.LiveForResource(current.PoolID, current.Resource); live && strings.EqualFold(identity, plan.From) {
		s.writeAudit(Audit{Type: "HANDOFF", Outcome: "donor-released", LeaseID: next.ID, Resource: current.Resource, Detail: plan.ID})
	}
	r := wire.Reply(m, wire.Ack)
	r.ServerID = s.cfg.ServerID
	r.Assigned = current.Resource
	r.PoolID = current.PoolID
	s.writeAudit(Audit{Type: m.Type.String(), Transaction: m.TransactionID, Outcome: string(state), LeaseID: next.ID, Resource: next.Resource})
	return r, nil
}

func (s *Service) nak(m wire.Message, err error) wire.Message {
	r := wire.Reply(m, wire.Nak)
	r.ServerID = s.cfg.ServerID
	r.Error = err.Error()
	s.writeAudit(Audit{Type: m.Type.String(), Transaction: m.TransactionID, Outcome: "rejected", Detail: err.Error()})
	return r
}

func (s *Service) fillReply(r *wire.Message, l leases.Lease, now time.Time) {
	r.ServerID = s.cfg.ServerID
	r.Assigned = l.Resource
	r.PoolID = l.PoolID
	r.OfferToken = l.OfferToken
	if l.ExpiresAt.After(now) {
		r.LeaseSeconds = uint32(l.ExpiresAt.Sub(now) / time.Second)
	}
	if l.T1At.After(now) {
		r.T1Seconds = uint32(l.T1At.Sub(now) / time.Second)
	}
	if l.T2At.After(now) {
		r.T2Seconds = uint32(l.T2At.Sub(now) / time.Second)
	}
}

func (s *Service) Sweep() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	for _, current := range s.leases.List() {
		if (current.State == leases.Active || current.State == leases.Offered) && !now.Before(current.ExpiresAt) {
			next, err := leases.Terminal(current, leases.Expired, now, "deadline elapsed")
			if err != nil {
				return err
			}
			if err := s.appendLease(next); err != nil {
				return err
			}
			if err := s.pools.Release(current.PoolID, current.Resource, current.ID); err != nil {
				return err
			}
			if err := s.leases.Apply(next); err != nil {
				return err
			}
			s.writeAudit(Audit{Type: "SWEEP", Outcome: "expired", LeaseID: next.ID, Resource: next.Resource})
		}
	}
	return nil
}

type UDPServer struct {
	Service *Service
	Conn    net.PacketConn
	Errors  chan error
}

func Listen(ctx context.Context, cfg Config, service *Service) (*UDPServer, error) {
	conn, err := net.ListenPacket("udp", cfg.Listen)
	if err != nil {
		return nil, err
	}
	u := &UDPServer{Service: service, Conn: conn, Errors: make(chan error, 16)}
	go u.serve(ctx, time.Duration(cfg.SweepMilliseconds)*time.Millisecond)
	return u, nil
}
func (u *UDPServer) Addr() net.Addr { return u.Conn.LocalAddr() }
func (u *UDPServer) Close() error   { return u.Conn.Close() }
func (u *UDPServer) serve(ctx context.Context, sweepEvery time.Duration) {
	defer close(u.Errors)
	ticker := time.NewTicker(sweepEvery)
	defer ticker.Stop()
	go func() {
		for {
			select {
			case <-ctx.Done():
				_ = u.Conn.Close()
				return
			case <-ticker.C:
				if err := u.Service.Sweep(); err != nil {
					select {
					case u.Errors <- err:
					default:
					}
				}
			}
		}
	}()
	buf := make([]byte, wire.MaxDatagram)
	for {
		n, addr, err := u.Conn.ReadFrom(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			select {
			case u.Errors <- err:
			default:
				{
				}
			}
			continue
		}
		data := append([]byte(nil), buf[:n]...)
		go u.handle(data, addr)
	}
}
func (u *UDPServer) handle(data []byte, addr net.Addr) {
	m, err := wire.Unmarshal(data)
	if err != nil {
		select {
		case u.Errors <- err:
		default:
			{
			}
		}
		return
	}
	reply, err := u.Service.Handle(m, relaySource(addr))
	if err != nil {
		select {
		case u.Errors <- err:
		default:
			{
			}
		}
		return
	}
	raw, err := reply.MarshalBinary()
	if err != nil {
		select {
		case u.Errors <- err:
		default:
			{
			}
		}
		return
	}
	if _, err := u.Conn.WriteTo(raw, addr); err != nil {
		select {
		case u.Errors <- err:
		default:
			{
			}
		}
	}
}
