// Package wire implements LeaseCanvas' compact DHCP-inspired datagram format.
// It is intentionally small enough for loopback experiments while preserving
// the identity, relay, timing, and error semantics needed by the server.
package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/netip"
	"sort"
	"strings"
)

const (
	Magic             = "LCV1"
	MaxDatagram       = 64 * 1024
	MaxOptions        = 128
	MaxRelayHops      = 8
	MaxIdentityLength = 255
)

type MessageType uint8

const (
	Discover MessageType = iota + 1
	Offer
	Request
	Ack
	Nak
	Renew
	Rebind
	Release
	Decline
	Inform
)

func (t MessageType) String() string {
	switch t {
	case Discover:
		return "DISCOVER"
	case Offer:
		return "OFFER"
	case Request:
		return "REQUEST"
	case Ack:
		return "ACK"
	case Nak:
		return "NAK"
	case Renew:
		return "RENEW"
	case Rebind:
		return "REBIND"
	case Release:
		return "RELEASE"
	case Decline:
		return "DECLINE"
	case Inform:
		return "INFORM"
	default:
		return fmt.Sprintf("TYPE_%d", t)
	}
}

func ParseMessageType(v string) (MessageType, error) {
	switch strings.ToUpper(strings.TrimSpace(v)) {
	case "DISCOVER":
		return Discover, nil
	case "OFFER":
		return Offer, nil
	case "REQUEST":
		return Request, nil
	case "ACK":
		return Ack, nil
	case "NAK":
		return Nak, nil
	case "RENEW":
		return Renew, nil
	case "REBIND":
		return Rebind, nil
	case "RELEASE":
		return Release, nil
	case "DECLINE":
		return Decline, nil
	case "INFORM":
		return Inform, nil
	default:
		return 0, fmt.Errorf("wire: unknown message type %q", v)
	}
}

type Family uint8

const (
	IPv4 Family = 4
	IPv6 Family = 6
)

func (f Family) String() string {
	if f == IPv4 {
		return "ipv4"
	}
	if f == IPv6 {
		return "ipv6-pd"
	}
	return fmt.Sprintf("family-%d", f)
}

type RelayHop struct {
	LinkAddress netip.Addr `json:"link_address"`
	PeerAddress netip.Addr `json:"peer_address"`
	CircuitID   string     `json:"circuit_id"`
	RemoteID    string     `json:"remote_id"`
}

func (h RelayHop) CanonicalKey() string {
	return strings.Join([]string{h.LinkAddress.String(), h.PeerAddress.String(), strings.TrimSpace(h.CircuitID), strings.TrimSpace(h.RemoteID)}, "|")
}

type Message struct {
	Type          MessageType       `json:"type"`
	Family        Family            `json:"family"`
	TransactionID uint32            `json:"transaction_id"`
	ClientID      string            `json:"client_id,omitempty"`
	BindingID     string            `json:"binding_id,omitempty"`
	ServerID      string            `json:"server_id,omitempty"`
	Requested     string            `json:"requested,omitempty"`
	Assigned      string            `json:"assigned,omitempty"`
	PoolID        string            `json:"pool_id,omitempty"`
	OfferToken    string            `json:"offer_token,omitempty"`
	LeaseSeconds  uint32            `json:"lease_seconds,omitempty"`
	T1Seconds     uint32            `json:"t1_seconds,omitempty"`
	T2Seconds     uint32            `json:"t2_seconds,omitempty"`
	Relay         []RelayHop        `json:"relay,omitempty"`
	Error         string            `json:"error,omitempty"`
	Unknown       map[uint16][]byte `json:"-"`
}

const (
	optClientID uint16 = iota + 1
	optBindingID
	optServerID
	optRequested
	optAssigned
	optPoolID
	optOfferToken
	optLeaseSeconds
	optT1Seconds
	optT2Seconds
	optRelayHop
	optError
)

func CanonicalIdentity(clientID, bindingID string, family Family) (string, error) {
	clientID = strings.TrimSpace(clientID)
	bindingID = strings.TrimSpace(bindingID)
	if clientID == "" {
		return "", errors.New("wire: client id is required")
	}
	if len(clientID) > MaxIdentityLength || len(bindingID) > MaxIdentityLength {
		return "", errors.New("wire: identity exceeds 255 bytes")
	}
	if bindingID == "" {
		bindingID = "default"
	}
	return fmt.Sprintf("%d:%s:%s", family, strings.ToLower(clientID), strings.ToLower(bindingID)), nil
}

func (m Message) Identity() (string, error) {
	return CanonicalIdentity(m.ClientID, m.BindingID, m.Family)
}

func (m Message) ValidateRequest() error {
	if m.Type < Discover || m.Type > Inform {
		return fmt.Errorf("wire: invalid message type %d", m.Type)
	}
	if m.Family != IPv4 && m.Family != IPv6 {
		return fmt.Errorf("wire: unsupported family %d", m.Family)
	}
	if m.Type != Inform {
		if _, err := m.Identity(); err != nil {
			return err
		}
	}
	if len(m.Relay) > MaxRelayHops {
		return fmt.Errorf("wire: relay chain has %d hops, maximum is %d", len(m.Relay), MaxRelayHops)
	}
	for i, hop := range m.Relay {
		if !hop.LinkAddress.IsValid() {
			return fmt.Errorf("wire: relay hop %d has no link address", i)
		}
		if len(hop.CircuitID) > MaxIdentityLength || len(hop.RemoteID) > MaxIdentityLength {
			return fmt.Errorf("wire: relay hop %d identity is too long", i)
		}
	}
	return nil
}

func appendOption(dst *bytes.Buffer, code uint16, value []byte) error {
	if len(value) > 65535 {
		return fmt.Errorf("wire: option %d too large", code)
	}
	_ = binary.Write(dst, binary.BigEndian, code)
	_ = binary.Write(dst, binary.BigEndian, uint16(len(value)))
	_, _ = dst.Write(value)
	return nil
}

func uint32Bytes(v uint32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, v)
	return b
}

func encodeRelay(h RelayHop) ([]byte, error) {
	var out bytes.Buffer
	for _, value := range []string{h.LinkAddress.String(), h.PeerAddress.String(), h.CircuitID, h.RemoteID} {
		if len(value) > 65535 {
			return nil, errors.New("wire: relay component too large")
		}
		_ = binary.Write(&out, binary.BigEndian, uint16(len(value)))
		_, _ = out.WriteString(value)
	}
	return out.Bytes(), nil
}

func decodeRelay(data []byte) (RelayHop, error) {
	r := bytes.NewReader(data)
	parts := make([]string, 4)
	for i := range parts {
		var n uint16
		if err := binary.Read(r, binary.BigEndian, &n); err != nil {
			return RelayHop{}, errors.New("wire: truncated relay component length")
		}
		b := make([]byte, int(n))
		if _, err := io.ReadFull(r, b); err != nil {
			return RelayHop{}, errors.New("wire: truncated relay component")
		}
		parts[i] = string(b)
	}
	if r.Len() != 0 {
		return RelayHop{}, errors.New("wire: trailing relay bytes")
	}
	link, err := netip.ParseAddr(parts[0])
	if err != nil {
		return RelayHop{}, fmt.Errorf("wire: invalid relay link address: %w", err)
	}
	peer := netip.Addr{}
	if parts[1] != "" && parts[1] != "invalid IP" {
		peer, err = netip.ParseAddr(parts[1])
		if err != nil {
			return RelayHop{}, fmt.Errorf("wire: invalid relay peer address: %w", err)
		}
	}
	return RelayHop{LinkAddress: link, PeerAddress: peer, CircuitID: parts[2], RemoteID: parts[3]}, nil
}

func (m Message) MarshalBinary() ([]byte, error) {
	if err := m.ValidateRequest(); err != nil && m.Type != Offer && m.Type != Ack && m.Type != Nak {
		return nil, err
	}
	var body bytes.Buffer
	addString := func(code uint16, value string) error {
		if value == "" {
			return nil
		}
		return appendOption(&body, code, []byte(value))
	}
	for code, value := range map[uint16]string{
		optClientID: m.ClientID, optBindingID: m.BindingID, optServerID: m.ServerID,
		optRequested: m.Requested, optAssigned: m.Assigned, optPoolID: m.PoolID,
		optOfferToken: m.OfferToken, optError: m.Error,
	} {
		if err := addString(code, value); err != nil {
			return nil, err
		}
	}
	for code, value := range map[uint16]uint32{optLeaseSeconds: m.LeaseSeconds, optT1Seconds: m.T1Seconds, optT2Seconds: m.T2Seconds} {
		if value != 0 {
			if err := appendOption(&body, code, uint32Bytes(value)); err != nil {
				return nil, err
			}
		}
	}
	for _, hop := range m.Relay {
		value, err := encodeRelay(hop)
		if err != nil {
			return nil, err
		}
		if err := appendOption(&body, optRelayHop, value); err != nil {
			return nil, err
		}
	}
	unknownCodes := make([]int, 0, len(m.Unknown))
	for code := range m.Unknown {
		if code > optError {
			unknownCodes = append(unknownCodes, int(code))
		}
	}
	sort.Ints(unknownCodes)
	for _, raw := range unknownCodes {
		code := uint16(raw)
		if err := appendOption(&body, code, m.Unknown[code]); err != nil {
			return nil, err
		}
	}
	if body.Len()+16 > MaxDatagram {
		return nil, errors.New("wire: encoded datagram exceeds maximum")
	}
	var out bytes.Buffer
	_, _ = out.WriteString(Magic)
	_ = out.WriteByte(byte(m.Type))
	_ = out.WriteByte(byte(m.Family))
	_ = binary.Write(&out, binary.BigEndian, uint16(0))
	_ = binary.Write(&out, binary.BigEndian, m.TransactionID)
	_ = binary.Write(&out, binary.BigEndian, uint32(body.Len()))
	_, _ = out.Write(body.Bytes())
	_ = binary.Write(&out, binary.BigEndian, crc32.ChecksumIEEE(out.Bytes()))
	return out.Bytes(), nil
}

func Unmarshal(data []byte) (Message, error) {
	if len(data) < 20 {
		return Message{}, errors.New("wire: datagram is too short")
	}
	if len(data) > MaxDatagram {
		return Message{}, errors.New("wire: datagram exceeds maximum")
	}
	if string(data[:4]) != Magic {
		return Message{}, errors.New("wire: invalid magic")
	}
	wantCRC := binary.BigEndian.Uint32(data[len(data)-4:])
	if got := crc32.ChecksumIEEE(data[:len(data)-4]); got != wantCRC {
		return Message{}, fmt.Errorf("wire: checksum mismatch: got %08x want %08x", got, wantCRC)
	}
	bodyLen := int(binary.BigEndian.Uint32(data[12:16]))
	if bodyLen != len(data)-20 {
		return Message{}, fmt.Errorf("wire: body length %d does not match datagram", bodyLen)
	}
	m := Message{Type: MessageType(data[4]), Family: Family(data[5]), TransactionID: binary.BigEndian.Uint32(data[8:12]), Unknown: map[uint16][]byte{}}
	r := bytes.NewReader(data[16 : len(data)-4])
	count := 0
	for r.Len() > 0 {
		count++
		if count > MaxOptions {
			return Message{}, errors.New("wire: too many options")
		}
		var code, n uint16
		if err := binary.Read(r, binary.BigEndian, &code); err != nil {
			return Message{}, errors.New("wire: truncated option code")
		}
		if err := binary.Read(r, binary.BigEndian, &n); err != nil {
			return Message{}, errors.New("wire: truncated option length")
		}
		value := make([]byte, int(n))
		if _, err := io.ReadFull(r, value); err != nil {
			return Message{}, fmt.Errorf("wire: option %d is truncated", code)
		}
		setU32 := func(dst *uint32) error {
			if len(value) != 4 {
				return fmt.Errorf("wire: option %d must be four bytes", code)
			}
			*dst = binary.BigEndian.Uint32(value)
			return nil
		}
		switch code {
		case optClientID:
			m.ClientID = string(value)
		case optBindingID:
			m.BindingID = string(value)
		case optServerID:
			m.ServerID = string(value)
		case optRequested:
			m.Requested = string(value)
		case optAssigned:
			m.Assigned = string(value)
		case optPoolID:
			m.PoolID = string(value)
		case optOfferToken:
			m.OfferToken = string(value)
		case optLeaseSeconds:
			if err := setU32(&m.LeaseSeconds); err != nil {
				return Message{}, err
			}
		case optT1Seconds:
			if err := setU32(&m.T1Seconds); err != nil {
				return Message{}, err
			}
		case optT2Seconds:
			if err := setU32(&m.T2Seconds); err != nil {
				return Message{}, err
			}
		case optRelayHop:
			hop, err := decodeRelay(value)
			if err != nil {
				return Message{}, err
			}
			m.Relay = append(m.Relay, hop)
		case optError:
			m.Error = string(value)
		default:
			m.Unknown[code] = append([]byte(nil), value...)
		}
	}
	if err := m.ValidateRequest(); err != nil && m.Type != Offer && m.Type != Ack && m.Type != Nak {
		return Message{}, err
	}
	return m, nil
}

func Reply(request Message, typ MessageType) Message {
	return Message{Type: typ, Family: request.Family, TransactionID: request.TransactionID, ClientID: request.ClientID, BindingID: request.BindingID, Relay: append([]RelayHop(nil), request.Relay...)}
}
