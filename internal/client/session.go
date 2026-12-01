// Package client provides a reusable multi-process experiment client. The CLI
// uses the same wire format, while tests and external programs can use Session
// to preserve transaction, server, resource, and renewal state safely.
package client

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"leasecanvas/internal/wire"
)

type Transport interface {
	Exchange(wire.Message) (wire.Message, error)
	Close() error
}
type UDPTransport struct {
	mu      sync.Mutex
	conn    net.Conn
	timeout time.Duration
}

func DialUDP(address string, timeout time.Duration) (*UDPTransport, error) {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	conn, err := net.Dial("udp", address)
	if err != nil {
		return nil, err
	}
	return &UDPTransport{conn: conn, timeout: timeout}, nil
}
func (t *UDPTransport) Close() error { return t.conn.Close() }
func (t *UDPTransport) Exchange(m wire.Message) (wire.Message, error) {
	raw, err := m.MarshalBinary()
	if err != nil {
		return wire.Message{}, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.conn.SetDeadline(time.Now().Add(t.timeout)); err != nil {
		return wire.Message{}, err
	}
	if _, err := t.conn.Write(raw); err != nil {
		return wire.Message{}, err
	}
	buf := make([]byte, wire.MaxDatagram)
	n, err := t.conn.Read(buf)
	if err != nil {
		return wire.Message{}, err
	}
	reply, err := wire.Unmarshal(buf[:n])
	if err != nil {
		return wire.Message{}, err
	}
	if reply.TransactionID != m.TransactionID {
		return wire.Message{}, fmt.Errorf("client: reply transaction %d, expected %d", reply.TransactionID, m.TransactionID)
	}
	if reply.ClientID != m.ClientID || reply.BindingID != m.BindingID {
		return wire.Message{}, errors.New("client: reply identity mismatch")
	}
	return reply, nil
}

type State string

const (
	Idle     State = "idle"
	Offered  State = "offered"
	Bound    State = "bound"
	Released State = "released"
)

type Session struct {
	mu         sync.Mutex
	transport  Transport
	Family     wire.Family
	ClientID   string
	BindingID  string
	Relay      []wire.RelayHop
	state      State
	xid        uint32
	offer      wire.Message
	lease      wire.Message
	receivedAt time.Time
}

func NewSession(transport Transport, family wire.Family, clientID, bindingID string) *Session {
	return &Session{transport: transport, Family: family, ClientID: clientID, BindingID: bindingID, state: Idle, xid: uint32(time.Now().UnixNano())}
}
func (s *Session) nextXID() uint32 {
	s.xid++
	if s.xid == 0 {
		s.xid = 1
	}
	return s.xid
}
func (s *Session) base(typ wire.MessageType) wire.Message {
	return wire.Message{Type: typ, Family: s.Family, TransactionID: s.nextXID(), ClientID: s.ClientID, BindingID: s.BindingID, Relay: append([]wire.RelayHop(nil), s.Relay...)}
}
func (s *Session) Discover(requested string, leaseSeconds uint32) (wire.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.base(wire.Discover)
	m.Requested = requested
	m.LeaseSeconds = leaseSeconds
	reply, err := s.transport.Exchange(m)
	if err != nil {
		return wire.Message{}, err
	}
	if reply.Type == wire.Nak {
		return reply, fmt.Errorf("client: discover rejected: %s", reply.Error)
	}
	if reply.Type != wire.Offer || reply.Assigned == "" {
		return reply, errors.New("client: discover did not return an offer")
	}
	s.offer = reply
	s.state = Offered
	s.receivedAt = time.Now().UTC()
	return reply, nil
}
func (s *Session) Request(leaseSeconds uint32) (wire.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != Offered {
		return wire.Message{}, fmt.Errorf("client: request requires offered state, current %s", s.state)
	}
	m := s.base(wire.Request)
	m.TransactionID = s.offer.TransactionID
	m.Requested = s.offer.Assigned
	m.OfferToken = s.offer.OfferToken
	m.LeaseSeconds = leaseSeconds
	reply, err := s.transport.Exchange(m)
	if err != nil {
		return wire.Message{}, err
	}
	if reply.Type == wire.Nak {
		return reply, fmt.Errorf("client: request rejected: %s", reply.Error)
	}
	if reply.Type != wire.Ack || reply.Assigned != s.offer.Assigned {
		return reply, errors.New("client: request ack changed offered resource")
	}
	s.lease = reply
	s.state = Bound
	s.receivedAt = time.Now().UTC()
	return reply, nil
}
func (s *Session) Renew(leaseSeconds uint32) (wire.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != Bound {
		return wire.Message{}, fmt.Errorf("client: renew requires bound state, current %s", s.state)
	}
	m := s.base(wire.Renew)
	m.Requested = s.lease.Assigned
	m.ServerID = s.lease.ServerID
	m.LeaseSeconds = leaseSeconds
	reply, err := s.transport.Exchange(m)
	if err != nil {
		return wire.Message{}, err
	}
	if reply.Type == wire.Nak {
		return reply, fmt.Errorf("client: renew rejected: %s", reply.Error)
	}
	if reply.Type != wire.Ack || reply.Assigned != s.lease.Assigned {
		return reply, errors.New("client: renewal changed resource")
	}
	s.lease = reply
	s.receivedAt = time.Now().UTC()
	return reply, nil
}
func (s *Session) Rebind(leaseSeconds uint32) (wire.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != Bound {
		return wire.Message{}, fmt.Errorf("client: rebind requires bound state, current %s", s.state)
	}
	m := s.base(wire.Rebind)
	m.Requested = s.lease.Assigned
	m.LeaseSeconds = leaseSeconds
	reply, err := s.transport.Exchange(m)
	if err != nil {
		return wire.Message{}, err
	}
	if reply.Type == wire.Nak {
		return reply, fmt.Errorf("client: rebind rejected: %s", reply.Error)
	}
	s.lease = reply
	s.receivedAt = time.Now().UTC()
	return reply, nil
}
func (s *Session) Release() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != Bound {
		return fmt.Errorf("client: release requires bound state, current %s", s.state)
	}
	m := s.base(wire.Release)
	m.Requested = s.lease.Assigned
	reply, err := s.transport.Exchange(m)
	if err != nil {
		return err
	}
	if reply.Type != wire.Ack {
		return fmt.Errorf("client: release rejected: %s", reply.Error)
	}
	s.state = Released
	return nil
}

type Snapshot struct {
	State        State       `json:"state"`
	Family       wire.Family `json:"family"`
	ClientID     string      `json:"client_id"`
	BindingID    string      `json:"binding_id"`
	Resource     string      `json:"resource,omitempty"`
	PoolID       string      `json:"pool_id,omitempty"`
	ServerID     string      `json:"server_id,omitempty"`
	LeaseSeconds uint32      `json:"lease_seconds,omitempty"`
	T1Seconds    uint32      `json:"t1_seconds,omitempty"`
	T2Seconds    uint32      `json:"t2_seconds,omitempty"`
	ReceivedAt   time.Time   `json:"received_at,omitempty"`
}

func (s *Session) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Snapshot{State: s.state, Family: s.Family, ClientID: s.ClientID, BindingID: s.BindingID, Resource: s.lease.Assigned, PoolID: s.lease.PoolID, ServerID: s.lease.ServerID, LeaseSeconds: s.lease.LeaseSeconds, T1Seconds: s.lease.T1Seconds, T2Seconds: s.lease.T2Seconds, ReceivedAt: s.receivedAt}
}
