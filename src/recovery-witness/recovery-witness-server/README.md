# recovery-witness-server

A prototype service that gives a wallet the recovery witnesses of its Ironwood notes
(each note's Merkle path in the recovery tree) without learning which notes they are.
This assumes an honest server, and the number of queries, their time and the wallet's
network address stay visible; asking right after a table change can also show that a
note is in the group that just filled (see `docs/recovery-witness-pir.md` in
wallet-libraries).

The formats, the table and the private queries come from wallet-libraries (the
`recovery_witness` modules of its PIR packages). This package adds one process that
follows a Zakura node, keeps the note tree and answers wallets over HTTP.

## What it does

1. **Reads blocks.** From the height where Ironwood activates, it reads every
   block from the node and takes the note commitment and nullifier of every
   Ironwood Action, coinbase included, in block order. Hashed together with the
   note's position, they are one leaf of the tree. The number of notes must agree
   with the node's own tree after every block.
2. **Stores leaf hashes.** `leaves.bin` holds 32 bytes for each note and
   `blocks.bin` 44 bytes for each block: height, hash and note count. A restart
   continues from there. If the last write was cut short, the files are cut back
   to the last whole block. A byte that changed in the middle of the files is not
   noticed: wallets refuse the wrong heads, and deleting the directory makes the
   service read everything again. If the hash rules of the tree change, the stored
   hashes are wrong and the directory must be deleted too.
3. **Builds a table.** Every 256 notes form a group, and the table has a row for
   each full group. When a group fills, the new table is built in the background
   while the previous head and table stay in service.
4. **Publishes a head.** Each new block gets a small public file, the head, with
   everything that is not in the table, including the newest notes. A head and the
   table it names are published in one step.
5. **Leaves old branches.** After a reorg it goes back to the last common block.
   If a full group changed, it stops serving the tables that contain it, and there is
   no head until the new one is ready. A reorg while a table is being built is noticed
   only after the build, so the head of an abandoned block can be served until the
   node is asked again, 2 seconds later.

A table that a newer one replaced stays available for 10 minutes, so a wallet can
finish what it started.

## Routes

| Route | Answer |
|---|---|
| `GET /recovery-witness/v1/head` | The present head; 503 while there is none |
| `GET /recovery-witness/v1/public/{table}` | What a wallet needs to query this table (ID in hex); 410 if it is not served |
| `POST /recovery-witness/v1/query` | The encrypted answer to an encrypted query; 410 if its table is not served |
| `GET /health` | The served height and note count; 503 while there is no head |

After a 410 a wallet starts over with a new head. A malformed query gets a 400, one
that is too long a 413, and one that takes over 30 seconds to upload a 408. Four
queries are answered at once, and 64 more wait for up to 5 seconds (429). The
service's own messages contain neither queries nor client addresses.

## Run it locally

Against a node with JSON-RPC enabled:

```sh
cargo run --locked --profile release-fast -p recovery-witness-server -- \
  --network testnet \
  --node-url http://127.0.0.1:18232 \
  --node-cookie /path/to/node/.cookie \
  --data-dir /path/to/data
```

| Option | Meaning |
|---|---|
| `--network` | `mainnet` or `testnet`. The node must be on the same network |
| `--node-url` | The node's JSON-RPC endpoint |
| `--node-cookie` | The node's RPC cookie file; leave it out if the node needs none |
| `--data-dir` | Directory for the two files, one subdirectory for each network |
| `--listen` | Address for wallets, by default `127.0.0.1:8480` |
| `--start-height` | First block to read, by default the Ironwood activation. It must be at or after the activation, with no Ironwood notes before it |

`RUST_LOG` sets the log level, by default `info`. At `trace` the web framework and
other libraries log too, and depending on their version that includes client addresses.

## What it does not do yet

- The first start reads every Ironwood block from the node. For 1.7 million notes in
  286,000 blocks this took 66 minutes with a node that was not on the same machine.
  Later starts use the stored data and took about 3 seconds.
- It uses a wallet-libraries revision from a branch that is not merged. That revision
  has to be replaced with a merged one.
- No TLS, metrics, alerts, per-client limits or deployment files.
- One process does everything, so it cannot be spread over several hosts. Like a
  reorg of a full group, a restart pauses the service: the table is rebuilt before
  the first head is served.
- The number of old tables is not limited. If many groups fill within 10 minutes,
  all their tables stay in memory for that time.
- The rows of the current table are in memory twice, which costs 84 MB at 8,192 rows
  and 671 MB at 65,536.
- Every new table is built from scratch.
- A private answer can fail to decrypt with a very small probability. Tables are not
  checked for this; the wallet detects a wrong row and can ask again.
- Only Ironwood notes, not Orchard.

## Tests

`cargo test --profile release-fast -p recovery-witness-server` runs the service against a
node with made-up blocks. A real wallet client asks for paths after every block, and
each path must lead to the root of a tree that the test hashes on its own. The tests in
`tests/paths.rs` build tables, which keeps every core busy, so CI runs them with the full
checks. With every change it only runs `tests/follow.rs`, which has no table.
