package wire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"
)

var captureMagic = [4]byte{'L', 'C', 'P', '1'}

type Direction uint8

const (
	Inbound  Direction = 1
	Outbound Direction = 2
)

type CaptureRecord struct {
	At        time.Time `json:"at"`
	Direction Direction `json:"direction"`
	Peer      string    `json:"peer"`
	Datagram  []byte    `json:"-"`
}
type CaptureSummary struct {
	Records      int                 `json:"records"`
	Requests     int                 `json:"requests"`
	Replies      int                 `json:"replies"`
	Invalid      int                 `json:"invalid"`
	Transactions map[uint32][]string `json:"transactions"`
	Errors       []string            `json:"errors,omitempty"`
}

func WriteCapture(w io.Writer, record CaptureRecord) error {
	if record.At.IsZero() {
		return errors.New("wire: capture time is required")
	}
	if record.Direction != Inbound && record.Direction != Outbound {
		return errors.New("wire: invalid capture direction")
	}
	if len(record.Datagram) == 0 || len(record.Datagram) > MaxDatagram {
		return errors.New("wire: invalid captured datagram size")
	}
	if len(record.Peer) > 65535 {
		return errors.New("wire: capture peer too long")
	}
	var header bytes.Buffer
	header.Write(captureMagic[:])
	_ = binary.Write(&header, binary.BigEndian, record.At.UnixNano())
	_ = header.WriteByte(byte(record.Direction))
	_ = binary.Write(&header, binary.BigEndian, uint16(len(record.Peer)))
	_ = binary.Write(&header, binary.BigEndian, uint32(len(record.Datagram)))
	header.WriteString(record.Peer)
	header.Write(record.Datagram)
	_, err := w.Write(header.Bytes())
	return err
}

func ReadCapture(r io.Reader) ([]CaptureRecord, error) {
	reader := bufio.NewReader(r)
	var out []CaptureRecord
	offset := int64(0)
	for {
		header := make([]byte, 19)
		n, err := io.ReadFull(reader, header)
		offset += int64(n)
		if errors.Is(err, io.EOF) && n == 0 {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("wire: capture header at %d: %w", offset-int64(n), err)
		}
		if !bytes.Equal(header[:4], captureMagic[:]) {
			return nil, fmt.Errorf("wire: capture magic at %d", offset-int64(n))
		}
		peerLen := int(binary.BigEndian.Uint16(header[13:15]))
		dataLen := int(binary.BigEndian.Uint32(header[15:19]))
		if dataLen <= 0 || dataLen > MaxDatagram {
			return nil, fmt.Errorf("wire: capture datagram length %d", dataLen)
		}
		payload := make([]byte, peerLen+dataLen)
		n, err = io.ReadFull(reader, payload)
		offset += int64(n)
		if err != nil {
			return nil, fmt.Errorf("wire: capture payload: %w", err)
		}
		direction := Direction(header[12])
		if direction != Inbound && direction != Outbound {
			return nil, fmt.Errorf("wire: capture direction %d", direction)
		}
		out = append(out, CaptureRecord{At: time.Unix(0, int64(binary.BigEndian.Uint64(header[4:12]))).UTC(), Direction: direction, Peer: string(payload[:peerLen]), Datagram: append([]byte(nil), payload[peerLen:]...)})
	}
}

func SummarizeCapture(records []CaptureRecord) CaptureSummary {
	summary := CaptureSummary{Transactions: map[uint32][]string{}}
	for i, record := range records {
		summary.Records++
		m, err := Unmarshal(record.Datagram)
		if err != nil {
			summary.Invalid++
			summary.Errors = append(summary.Errors, fmt.Sprintf("record %d: %v", i, err))
			continue
		}
		if m.Type == Discover || m.Type == Request || m.Type == Renew || m.Type == Rebind || m.Type == Release || m.Type == Decline || m.Type == Inform {
			summary.Requests++
		} else {
			summary.Replies++
		}
		entry := fmt.Sprintf("%s:%s:%s", directionName(record.Direction), m.Type, m.Assigned)
		summary.Transactions[m.TransactionID] = append(summary.Transactions[m.TransactionID], entry)
	}
	sort.Strings(summary.Errors)
	return summary
}
func directionName(d Direction) string {
	if d == Inbound {
		return "in"
	}
	if d == Outbound {
		return "out"
	}
	return "unknown"
}

type ConversationIssue struct {
	Transaction uint32 `json:"transaction"`
	Kind        string `json:"kind"`
	Detail      string `json:"detail"`
}

func ValidateConversations(records []CaptureRecord) []ConversationIssue {
	byTransaction := map[uint32][]Message{}
	for _, record := range records {
		m, err := Unmarshal(record.Datagram)
		if err == nil {
			byTransaction[m.TransactionID] = append(byTransaction[m.TransactionID], m)
		}
	}
	var issues []ConversationIssue
	for xid, messages := range byTransaction {
		offers := map[string]Message{}
		for _, m := range messages {
			switch m.Type {
			case Offer:
				if m.OfferToken == "" {
					issues = append(issues, ConversationIssue{Transaction: xid, Kind: "offer-without-token", Detail: m.Assigned})
				} else {
					offers[m.OfferToken] = m
				}
			case Request:
				if m.OfferToken != "" {
					if offer, ok := offers[m.OfferToken]; !ok {
						issues = append(issues, ConversationIssue{Transaction: xid, Kind: "request-without-offer", Detail: m.OfferToken})
					} else if offer.Assigned != m.Requested {
						issues = append(issues, ConversationIssue{Transaction: xid, Kind: "request-resource-mismatch", Detail: m.Requested})
					}
				}
			case Ack:
				if m.Assigned == "" && m.Error == "" {
					issues = append(issues, ConversationIssue{Transaction: xid, Kind: "empty-ack", Detail: "ack has neither resource nor diagnostic"})
				}
			}
		}
	}
	sort.Slice(issues, func(i, j int) bool {
		if issues[i].Transaction == issues[j].Transaction {
			return issues[i].Kind < issues[j].Kind
		}
		return issues[i].Transaction < issues[j].Transaction
	})
	return issues
}
