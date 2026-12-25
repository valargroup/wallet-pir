# note-paths-server

A prototype service that gives a wallet the Merkle paths of its Ironwood notes
without learning which notes they are.

The formats, the table and the private queries come from wallet-libraries (the
`note_paths` modules of its PIR packages). This package adds one process that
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
   to the last whole block.
3. **Builds a table.** Every 256 notes form a group, and the table has a row for
   each full group. When a group fills, the new table is built in the background
   while the previous head and table stay in service.
4. **Publishes a head.** Each new block gets a small public file, the head, with
   everything that is not in the table, including the newest notes. A head and the
   table it names are published in one step.
5. **Leaves old branches.** After a reorg it goes back to the last common block.
   If a full group changed, the tables that contain it are gone at once, and there
   is no head until the new one is ready.

A table that a newer one replaced stays available for 10 minutes, so a wallet can
finish what it started.

## Routes

| Route | Answer |
|---|---|
| `GET /note-paths/v1/head` | The present head; 503 while there is none |
| `GET /note-paths/v1/public/{table}` | What a wallet needs to query this table (ID in hex); 410 if it is not served |
| `POST /note-paths/v1/query` | The encrypted answer to an encrypted query; 410 if its table is not served |
| `GET /health` | The served height and note count; 503 while there is no head |

After a 410 a wallet starts over with a new head. Queries have a size limit (413),
four are answered at once, and 64 more wait for up to 5 seconds (429). The service
logs neither queries nor client addresses.

## Run it locally

Against a node with JSON-RPC enabled:

```sh
cargo run --locked --profile release-fast -p note-paths-server -- \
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

`RUST_LOG` sets the log level, by default `info`.

## What it does not do yet

- No TLS, metrics, alerts, per-client limits or deployment files.
- One process does everything, so it cannot be spread over several hosts. A restart
  rebuilds the table before the first head is served.
- The number of old tables is not limited. If many groups fill within 10 minutes,
  all their tables stay in memory for that time.
- Every new table is built from scratch.
- A private answer can fail to decrypt with a very small probability. Tables are not
  checked for this; the wallet detects a wrong row and can ask again.
- Only Ironwood notes, not Orchard.

## Tests

`cargo test --profile release-fast -p note-paths-server` runs the service against a
node with made-up blocks. A real wallet client asks for paths after every block, and
each path must lead to the root of a tree that the test hashes on its own.
