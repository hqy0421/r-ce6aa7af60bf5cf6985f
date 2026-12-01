// Package relay validates relay chains and selects the authoritative pool.
package relay

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"strings"

	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
	"leasecanvas/internal/wire"
)

type Selection struct {
	Pool    *pools.Pool
	Binding leases.RelayBinding
}

func familyOf(f wire.Family) (pools.Family, error) {
	if f == wire.IPv4 {
		return pools.IPv4, nil
	}
	if f == wire.IPv6 {
		return pools.IPv6Prefix, nil
	}
	return "", fmt.Errorf("relay: unsupported family %d", f)
}

func Select(manager *pools.Manager, message wire.Message, source netip.Addr) (Selection, error) {
	family, err := familyOf(message.Family)
	if err != nil {
		return Selection{}, err
	}
	if len(message.Relay) == 0 {
		p, err := manager.Default(family)
		if err != nil {
			return Selection{}, err
		}
		return Selection{Pool: p}, nil
	}
	if len(message.Relay) > wire.MaxRelayHops {
		return Selection{}, errors.New("relay: hop limit exceeded")
	}
	seen := map[string]struct{}{}
	canonical := make([]string, 0, len(message.Relay))
	for i, hop := range message.Relay {
		if !hop.LinkAddress.IsValid() {
			return Selection{}, fmt.Errorf("relay: hop %d has invalid link", i)
		}
		key := hop.CanonicalKey()
		if _, ok := seen[key]; ok {
			return Selection{}, fmt.Errorf("relay: hop %d repeats an earlier relay", i)
		}
		seen[key] = struct{}{}
		canonical = append(canonical, key)
	}
	outer := message.Relay[0]
	inner := message.Relay[len(message.Relay)-1]
	if outer.PeerAddress.IsValid() && source.IsValid() && outer.PeerAddress != source {
		return Selection{}, fmt.Errorf("relay: outer peer %s does not match source %s", outer.PeerAddress, source)
	}
	p, err := manager.SelectByLink(inner.LinkAddress, inner.CircuitID, inner.RemoteID, family)
	if err != nil {
		return Selection{}, err
	}
	sum := sha256.Sum256([]byte(strings.Join(canonical, "\n")))
	return Selection{Pool: p, Binding: leases.RelayBinding{CircuitID: inner.CircuitID, RemoteID: inner.RemoteID, Link: inner.LinkAddress.String(), ChainHash: hex.EncodeToString(sum[:12])}}, nil
}
