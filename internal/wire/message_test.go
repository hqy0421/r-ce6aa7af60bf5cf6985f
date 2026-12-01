package wire

import (
	"bytes"
	"net/netip"
	"testing"
	"time"
)

func TestRoundTripPreservesRelayAndUnknown(t *testing.T) {
	m := Message{Type: Discover, Family: IPv4, TransactionID: 42, ClientID: "Client-A", BindingID: "eth0", Requested: "10.0.0.8", Relay: []RelayHop{{LinkAddress: netip.MustParseAddr("10.0.0.1"), PeerAddress: netip.MustParseAddr("127.0.0.1"), CircuitID: "rack-a", RemoteID: "relay-1"}}, Unknown: map[uint16][]byte{500: []byte("future")}}
	raw, err := m.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Unmarshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.TransactionID != 42 || got.Relay[0].CircuitID != "rack-a" || string(got.Unknown[500]) != "future" {
		t.Fatalf("unexpected decode: %#v", got)
	}
}
func TestChecksumRejectsMutation(t *testing.T) {
	m := Message{Type: Discover, Family: IPv4, TransactionID: 1, ClientID: "a"}
	raw, err := m.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-5] ^= 0xff
	if _, err := Unmarshal(raw); err == nil {
		t.Fatal("expected checksum error")
	}
}
func TestIdentityIncludesFamilyAndBinding(t *testing.T) {
	a, _ := CanonicalIdentity("Client", "WAN", IPv4)
	b, _ := CanonicalIdentity("client", "wan", IPv6)
	if a == b {
		t.Fatal("families collided")
	}
	if a != "4:client:wan" {
		t.Fatalf("got %s", a)
	}
}
func TestRelayLimit(t *testing.T) {
	m := Message{Type: Discover, Family: IPv4, ClientID: "a"}
	for i := 0; i < MaxRelayHops+1; i++ {
		m.Relay = append(m.Relay, RelayHop{LinkAddress: netip.MustParseAddr("10.0.0.1")})
	}
	if _, err := m.MarshalBinary(); err == nil {
		t.Fatal("expected relay limit error")
	}
}
func TestTruncatedOptionRejected(t *testing.T) {
	m := Message{Type: Discover, Family: IPv4, TransactionID: 1, ClientID: "a"}
	raw, _ := m.MarshalBinary()
	raw = raw[:len(raw)-5]
	if _, err := Unmarshal(raw); err == nil {
		t.Fatal("expected truncation error")
	}
}

func TestCaptureAndDiagnostics(t *testing.T) {
	m := Message{Type: Discover, Family: IPv4, TransactionID: 4, ClientID: "a"}
	raw, _ := m.MarshalBinary()
	var b bytes.Buffer
	if err := WriteCapture(&b, CaptureRecord{At: time.Unix(1, 0).UTC(), Direction: Inbound, Peer: "127.0.0.1", Datagram: raw}); err != nil {
		t.Fatal(err)
	}
	records, err := ReadCapture(&b)
	if err != nil || len(records) != 1 {
		t.Fatalf("records=%v err=%v", records, err)
	}
	summary := SummarizeCapture(records)
	if summary.Requests != 1 || summary.Invalid != 0 {
		t.Fatalf("summary=%#v", summary)
	}
	diagnostic := DiagnoseDatagram(raw)
	if !diagnostic.CRCValid || diagnostic.Fatal != "" {
		t.Fatalf("diagnostic=%#v", diagnostic)
	}
}

func TestCompareMessagesFindsBusinessFields(t *testing.T) {
	a := Message{Type: Offer, Family: IPv4, Assigned: "10.0.0.1"}
	b := a
	b.Assigned = "10.0.0.2"
	diff := CompareMessages(a, b)
	if len(diff) != 1 || diff[0].Field != "assigned" {
		t.Fatalf("diff=%#v", diff)
	}
}
