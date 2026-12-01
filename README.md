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

## Pool occupancy snapshots (v1 → v2)

Pool occupancy snapshots are versioned. The legacy **v1** file is a
`"pool|resource" → lease-id` map plus a cursor per pool; it cannot say which
pool definition a claim was taken under, whether the resource is an address or
a delegated prefix, or which of two records for one resource is newer. **v2**
adds a definition digest per pool, a resource type, a per-resource claim
generation and per-pool cursor generation, and a backfill watermark.

During the migration window only new claims are written to v2. Reads merge the
frozen v1 file with the live v2 overlay, and for the same resource the
committed v2 generation wins — so a v1 entry can never shadow a newer v2 claim,
release, or renewal. Releases are kept as higher-generation tombstones so a
backfill cannot resurrect them.

The backfill copies v1 claims into v2 in batches. Each batch writes the copied
claims **and** the new watermark to one atomically renamed file, then reads it
back before applying it to the live manager, so a failed batch leaves the prior
watermark intact and a retry never re-occupies a resource it already copied.

```bash
# Freeze the current journal occupancy as the v1 source (also the rollback copy).
go run ./cmd/leasecanvas seal-v1 -config config/example.json -output var/occupancy-v1.lcs
# Copy one batch of legacy claims into the durable v2 store.
go run ./cmd/leasecanvas backfill -config config/example.json -v1 var/occupancy-v1.lcs -v2 var/occupancy-v2.lco -batch 256
# Repeat until "complete": true, then seal the switch.
go run ./cmd/leasecanvas finalize -config config/example.json -v1 var/occupancy-v1.lcs -v2 var/occupancy-v2.lco
go run ./cmd/leasecanvas occupancy -v2 var/occupancy-v2.lco
```

`finalize` refuses while the watermark is behind the v1 claim count or while a
live claim was taken under a changed pool definition. The v1 file stays
readable after the switch, so the final step can still be rolled back.

## Production packages

- `internal/wire`: bounded binary codec, identities, relay hops, CRC.
- `internal/pools`: IPv4 ranges, IPv6 prefix delegation, reservations, exclusions, ownership.
- `internal/relay`: hop validation, longest-prefix and circuit-aware pool selection.
- `internal/leases`: lease generations, uniqueness indexes, offers and terminal transitions.
- `internal/renew`: T1/T2/rebind decisions and absolute-expiry selection.
- `internal/journal`: durable framed events, recovery, legacy reader and fault injection.
- `internal/server`: journal-before-reply orchestration, UDP concurrency and sweeper.

`demo` exercises discover → request → renew → release using multiple UDP exchanges. `fault-demo` tears the final journal frame mid-payload, then reopens the service and reports the exact tail recovery boundary. Those commands are stable validation entry points, not hidden author probes.
