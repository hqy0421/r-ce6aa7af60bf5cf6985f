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
go run ./cmd/leasecanvas handoff-demo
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

## Scheduled address handoff

A fixed resource can be reassigned from one client (the donor, A) to another
(the recipient, B) behind an absolute cutover deadline. The boundary is a
durable plan, not an in-memory flag, so reopen replays the exact same rules:

- The deadline may never precede an expiry the donor has already been promised.
- Until the deadline the donor keeps renewing, but every renewal is capped so
  the new expiry never crosses the boundary; the first capped renewal arms the
  plan (`scheduled -> armed`).
- Neither the recipient nor any other device can occupy the resource while the
  plan is live. An explicit request for the protected resource is NAKed rather
  than silently redirected to another address.
- After a lawful donor release, or once the deadline is reached, only the
  recipient may claim the resource; activating the recipient lease completes
  the plan (`armed -> completed`).
- A stale donor confirmation or late release cannot revoke the recipient's
  lease, and a plan can be cancelled by the operator before completion.

Plans persist as `handoff-applied` journal frames alongside lease frames and
are included in snapshots. Operator tooling works against a stopped server's
journal:

```bash
go run ./cmd/leasecanvas handoff schedule -config config/example.json \
  -pool lab-v4 -resource 10.44.0.15 -to 4:client-b:eth0 -deadline 2030-01-01T00:00:00Z
go run ./cmd/leasecanvas handoff list -config config/example.json
go run ./cmd/leasecanvas handoff cancel -config config/example.json -id handoff-xxxxxxxxxxxx
go run ./cmd/leasecanvas handoff-demo
```

`handoff-demo` scripts the entire lifecycle with a deterministic clock,
including the refused early boundary, renewal caps, pre-deadline NAKs,
post-deadline recipient takeover, the rejected stale donor release, and a
reopen proving the boundary survived journal replay.

## Production packages

- `internal/wire`: bounded binary codec, identities, relay hops, CRC.
- `internal/pools`: IPv4 ranges, IPv6 prefix delegation, reservations, exclusions, ownership.
- `internal/relay`: hop validation, longest-prefix and circuit-aware pool selection.
- `internal/leases`: lease generations, uniqueness indexes, offers and terminal transitions.
- `internal/handoff`: scheduled-transfer plan state machine and allocation/renewal boundary rules.
- `internal/renew`: T1/T2/rebind decisions and absolute-expiry selection.
- `internal/journal`: durable framed events, recovery, legacy reader and fault injection.
- `internal/server`: journal-before-reply orchestration, UDP concurrency and sweeper.

`demo` exercises discover → request → renew → release using multiple UDP exchanges. `fault-demo` tears the final journal frame mid-payload, then reopens the service and reports the exact tail recovery boundary. Those commands are stable validation entry points, not hidden author probes.
