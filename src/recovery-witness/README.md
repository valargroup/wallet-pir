# Ironwood recovery witnesses

A wallet gets the Merkle paths of its Ironwood notes through private information
retrieval (PIR). The wallet checks each path against a trusted recovery root.
The privacy model assumes an honest server. The server can observe the client
address, request count and timing. A request just after a new group fills can
reveal that a note belongs to that group. Avoid request logging at the edge
and in the hosts.

## Publishing

Build [pir-publisher](../../docs/publisher.md) with the `recovery-witness`
feature. Add this product beside the root `chain` and `management_listen`
settings, using a dedicated writable directory and a private listener.

```json
{
  "recovery_witness": {
    "enabled": true,
    "settings": {
      "network": "mainnet",
      "data_dir": "/var/lib/pir/recovery",
      "bind": "127.0.0.1:8480"
    }
  }
}
```

The host follows one chain for all enabled products. Recovery uses the shared
live and backfill schedulers and reads the blocks it needs through the root
RPC connection settings. It starts at Ironwood activation on `mainnet` or
`testnet` and targets the latest observed block without a confirmation delay.

For each Ironwood action in block order, including coinbase, the publisher hashes
the note commitment, nullifier and position. It checks parent links, cumulative
note counts and capacity before appending a batch. The network subdirectory
holds `leaves.bin` (32 bytes per note) and `blocks.bin` (44 bytes per block).
A restart trims incomplete writes and rebuilds the tree from the last complete
journal. This does not detect an arbitrary change to an older leaf. A change to
the hash rules requires a fresh journal and a replay from activation.

The publisher builds rows for each complete group of 256 notes. The head covers
the unfinished group, including the period before the first table exists. When
only the head changes, the publisher reuses the rows. Before publishing it checks
the block again and rejects work that crossed a withdrawal. The private HTTPS
origin must route service discovery and `/provider/recovery-witness/v1/` to the
host. Keep these routes off the wallet listener.

The publisher checks readiness at `/provider/recovery-witness/v1/health`.
If a block would exceed the tree's 16,777,216 notes, the probe returns HTTP 503
with `capacity_exceeded`, the rejected height and the note limit. The last
canonical publication remains available. The writer checks the rejected
block's hash on subsequent polls and resumes if a reorganization replaces it.
If the block stays canonical, further growth requires a larger tree layout.

## Serving wallets

Build [pir-query-server](../../docs/query-server.md) with `recovery-witness`.
Set the root `public_listen` and `management_listen` and enable
`recovery_witness` with these settings on each replica.

| Setting | Value |
| --- | --- |
| `publisher` | Publisher HTTPS origin |
| `publisher_ca` | Optional absolute path to a trusted PEM certificate |
| `state_dir` | Absolute writable directory unique to this replica |
| `genesis` | Network genesis hash as 32 JSON bytes in internal block order |
| `activation_height` | Network Ironwood activation height |
| `poll_seconds` | Successful synchronization interval, default 5 seconds |
| `bootstrap_max_bytes` | Download budget, default 64 GiB |

Each replica needs a complete local table. It checks the publication scope,
file lengths and digests, reconstructs the evaluator and verifies its table ID
against the head. If the head advances during setup, a replica can keep the
prepared evaluator when the verified rows and table ID are unchanged and
there has been no withdrawal or publisher restart. It installs the pair
together only after the publisher approves the new block.
Replicas need no node access or shared directory. A running replica can keep
serving its last approved view during an outage, so a disconnected replica
can learn of a reorganization late. A restarted replica waits for fresh
approval. During a normal update older tables stay available for ten minutes.
A withdrawal can end that window early, including for a query in progress.

Wallet routes under `/recovery-witness/v1` are `GET /head`, `GET /public/{table}`
(with a hex table ID), and `POST /query`. A missing head returns 503. A withdrawn
or expired table returns 410, so the wallet must fetch a fresh head. Only the
management listener exposes `GET /recovery-witness/v1/health`, which reports
the served height and note count.

## Local verification

Run `cargo test --locked --profile release-fast -p pir-e2e-tests --features recovery-witness --test recovery_follow --test recovery_paths`.
These tests use a simulated node, host HTTP listeners, a local TLS proxy and a
wallet that verifies paths against an independently computed root. They do not
qualify a real network or establish performance at production scale.
