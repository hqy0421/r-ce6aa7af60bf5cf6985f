package wire

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"sort"
)

type OptionDiagnostic struct {
	Code   uint16 `json:"code"`
	Length int    `json:"length"`
	Offset int    `json:"offset"`
	Known  bool   `json:"known"`
	Name   string `json:"name"`
	Error  string `json:"error,omitempty"`
}
type DatagramDiagnostic struct {
	Size          int                `json:"size"`
	Magic         string             `json:"magic,omitempty"`
	Type          string             `json:"type,omitempty"`
	Family        string             `json:"family,omitempty"`
	TransactionID uint32             `json:"transaction_id,omitempty"`
	DeclaredBody  int                `json:"declared_body,omitempty"`
	ActualBody    int                `json:"actual_body,omitempty"`
	StoredCRC     uint32             `json:"stored_crc,omitempty"`
	ComputedCRC   uint32             `json:"computed_crc,omitempty"`
	CRCValid      bool               `json:"crc_valid"`
	Options       []OptionDiagnostic `json:"options,omitempty"`
	Fatal         string             `json:"fatal,omitempty"`
}

func optionName(code uint16) string {
	switch code {
	case optClientID:
		return "client-id"
	case optBindingID:
		return "binding-id"
	case optServerID:
		return "server-id"
	case optRequested:
		return "requested"
	case optAssigned:
		return "assigned"
	case optPoolID:
		return "pool-id"
	case optOfferToken:
		return "offer-token"
	case optLeaseSeconds:
		return "lease-seconds"
	case optT1Seconds:
		return "t1-seconds"
	case optT2Seconds:
		return "t2-seconds"
	case optRelayHop:
		return "relay-hop"
	case optError:
		return "error"
	default:
		return fmt.Sprintf("unknown-%d", code)
	}
}
func isKnownOption(code uint16) bool { return code >= optClientID && code <= optError }

// DiagnoseDatagram reports structural facts without accepting the datagram as
// valid. It is useful for fault reports because it distinguishes header,
// option-boundary, body-length, and checksum failures.
func DiagnoseDatagram(data []byte) DatagramDiagnostic {
	d := DatagramDiagnostic{Size: len(data)}
	if len(data) >= 4 {
		d.Magic = string(data[:4])
	}
	if len(data) < 16 {
		d.Fatal = "header is shorter than 16 bytes"
		return d
	}
	d.Type = MessageType(data[4]).String()
	d.Family = Family(data[5]).String()
	d.TransactionID = binary.BigEndian.Uint32(data[8:12])
	d.DeclaredBody = int(binary.BigEndian.Uint32(data[12:16]))
	if len(data) >= 20 {
		d.ActualBody = len(data) - 20
		d.StoredCRC = binary.BigEndian.Uint32(data[len(data)-4:])
		d.ComputedCRC = crc32.ChecksumIEEE(data[:len(data)-4])
		d.CRCValid = d.StoredCRC == d.ComputedCRC
	} else {
		d.Fatal = "datagram has no checksum trailer"
		return d
	}
	bodyEnd := len(data) - 4
	if bodyEnd < 16 {
		d.Fatal = "body boundary precedes header"
		return d
	}
	offset := 16
	for offset < bodyEnd {
		option := OptionDiagnostic{Offset: offset}
		if bodyEnd-offset < 4 {
			option.Error = "truncated option header"
			d.Options = append(d.Options, option)
			break
		}
		option.Code = binary.BigEndian.Uint16(data[offset : offset+2])
		option.Length = int(binary.BigEndian.Uint16(data[offset+2 : offset+4]))
		option.Known = isKnownOption(option.Code)
		option.Name = optionName(option.Code)
		offset += 4
		if option.Length > bodyEnd-offset {
			option.Error = fmt.Sprintf("declares %d bytes but only %d remain", option.Length, bodyEnd-offset)
			d.Options = append(d.Options, option)
			break
		}
		if (option.Code == optLeaseSeconds || option.Code == optT1Seconds || option.Code == optT2Seconds) && option.Length != 4 {
			option.Error = "numeric option is not four bytes"
		}
		d.Options = append(d.Options, option)
		offset += option.Length
	}
	if d.Magic != Magic {
		d.Fatal = "invalid magic"
	} else if d.DeclaredBody != d.ActualBody {
		d.Fatal = "declared body length does not match datagram"
	} else if !d.CRCValid {
		d.Fatal = "checksum mismatch"
	}
	return d
}

type MessageDifference struct {
	Field string `json:"field"`
	Left  string `json:"left"`
	Right string `json:"right"`
}

func CompareMessages(left, right Message) []MessageDifference {
	var out []MessageDifference
	add := func(field string, a, b any) {
		if fmt.Sprint(a) != fmt.Sprint(b) {
			out = append(out, MessageDifference{Field: field, Left: fmt.Sprint(a), Right: fmt.Sprint(b)})
		}
	}
	add("type", left.Type, right.Type)
	add("family", left.Family, right.Family)
	add("transaction_id", left.TransactionID, right.TransactionID)
	add("client_id", left.ClientID, right.ClientID)
	add("binding_id", left.BindingID, right.BindingID)
	add("server_id", left.ServerID, right.ServerID)
	add("requested", left.Requested, right.Requested)
	add("assigned", left.Assigned, right.Assigned)
	add("pool_id", left.PoolID, right.PoolID)
	add("offer_token", left.OfferToken, right.OfferToken)
	add("lease_seconds", left.LeaseSeconds, right.LeaseSeconds)
	add("t1_seconds", left.T1Seconds, right.T1Seconds)
	add("t2_seconds", left.T2Seconds, right.T2Seconds)
	add("relay", left.Relay, right.Relay)
	add("error", left.Error, right.Error)
	keys := map[uint16]struct{}{}
	for k := range left.Unknown {
		keys[k] = struct{}{}
	}
	for k := range right.Unknown {
		keys[k] = struct{}{}
	}
	ordered := make([]int, 0, len(keys))
	for k := range keys {
		ordered = append(ordered, int(k))
	}
	sort.Ints(ordered)
	for _, raw := range ordered {
		k := uint16(raw)
		add(fmt.Sprintf("unknown[%d]", k), left.Unknown[k], right.Unknown[k])
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Field < out[j].Field })
	return out
}

type IdentityDiagnostic struct {
	Canonical     string `json:"canonical,omitempty"`
	ClientLength  int    `json:"client_length"`
	BindingLength int    `json:"binding_length"`
	Family        Family `json:"family"`
	Valid         bool   `json:"valid"`
	Error         string `json:"error,omitempty"`
}

func DiagnoseIdentity(clientID, bindingID string, family Family) IdentityDiagnostic {
	d := IdentityDiagnostic{ClientLength: len(clientID), BindingLength: len(bindingID), Family: family}
	canonical, err := CanonicalIdentity(clientID, bindingID, family)
	if err != nil {
		d.Error = err.Error()
		return d
	}
	d.Canonical = canonical
	d.Valid = true
	return d
}
