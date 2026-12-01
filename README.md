# LeaseCanvas

LeaseCanvas is a loopback-safe DHCP-style lease laboratory written in Go. It allocates IPv4 addresses and IPv6 delegated prefixes over a real UDP binary protocol, binds relayed requests to a pool, persists absolute lease deadlines in a CRC-framed journal, and recovers without extending offline leases.

## What is authoritative

- `(client-id, binding-id, family)` is the lease identity.
- A resource is unique within its pool while an offer or active lease occupies it.
- Relay affinity, pool generation, T1, T2, and expiry are persisted with the lease.
- A reply is emitted only after the corresponding journal frame has been synced.
- A truncated final frame is removed on reopen; corruption before the tail stops recovery.

The project is not a privileged DHCP daemon and never configures host interfaces. Its binary protocol is deliberately private (`LCV1`) and intended for closed loopback experiments.

## Run

Go 1.23 or newer is sufficient; the module has no third-party dependencies.

```bash
go test ./...
go run ./cmd/leasecanvas demo
go run ./cmd/leasecanvas fault-demo
go run ./cmd/leasecanvas serve -config config/example.json
```

In another process:

```bash
go run ./cmd/leasecanvas client -type discover -client lab-client -binding eth0
go run ./cmd/leasecanvas inspect -journal var/leases.lcj
go run ./cmd/leasecanvas state -config config/example.json
```

The first response contains `assigned` and `offer_token`. Send both back with `-type request -requested ... -offer-token ...` and the same `-xid`. A relayed experiment adds a repeatable `-relay '10.55.7.1,,rack-7,relay-a'` flag.

## Legacy inventory

`fixtures/legacy-v1.jsonl` is a genuine v1 line-oriented sample containing direct IPv4, relayed IPv4, and IPv6-PD leases. Migration preserves each absolute acquisition time and derives T1/T2/expiry from the stored offsets:

```bash
go run ./cmd/leasecanvas migrate-v1 -input fixtures/legacy-v1.jsonl -output var/migrated.lcj
go run ./cmd/leasecanvas inspect -journal var/migrated.lcj
```

The destination must not already exist, which prevents an accidental second migration from duplicating live bindings.

## Production packages

- `internal/wire`: bounded binary codec, identities, relay hops, CRC.
- `internal/pools`: IPv4 ranges, IPv6 prefix delegation, reservations, exclusions, ownership.
- `internal/relay`: hop validation, longest-prefix and circuit-aware pool selection.
- `internal/leases`: lease generations, uniqueness indexes, offers and terminal transitions.
- `internal/renew`: T1/T2/rebind decisions and absolute-expiry selection.
- `internal/journal`: durable framed events, recovery, legacy reader and fault injection.
- `internal/server`: journal-before-reply orchestration, UDP concurrency and sweeper.

`demo` exercises discover → request → renew → release using multiple UDP exchanges. `fault-demo` tears the final journal frame mid-payload, then reopens the service and reports the exact tail recovery boundary. Those commands are stable validation entry points, not hidden author probes.
