# Private lookups on the NU9 devnet

Receiver, Status, Enhance and Transparent for wallets on the shared NU9 devnet, a fork of public Testnet. They run beside [Recovery Witness](../recovery-devnet/README.md) on the same Droplet and answer at the same address, `https://recovery-pir-devnet.valargroup.dev`. They have their own user, folders and units, and they use Recovery Witness's relay access to read blocks. Nothing here touches the production fleet.

## Layout

| Unit | Work | Listens on 127.0.0.1 |
| --- | --- | --- |
| `pir-devnet-node` | Node calls: blocks from the private relay, transactions by ID and waiting transactions from the devnet's public wallet server | 19450 |
| `pir-devnet-publisher` | Reads the chain for Receiver, Enhance and Status | 19451 management, 19452, 19455, 19456, 19458 |
| `pir-devnet-transparent` | Reads the chain for transparent History and Details | 19462, 19463, 19470 management |
| `pir-devnet-history` | History lookups | 19464 wallets, 19466 management, 19467 |
| `pir-devnet-details` | Transaction detail lookups | 19465 wallets, 19468 management, 19469 |
| `pir-devnet-reset-watch` | Clears what the services remember of the old chain after a reset | |
| `pir-devnet-tls` | TLS between publishers and query servers | 19453 |
| `pir-devnet-query` | Receiver, Enhance and Status lookups | 19454 wallets, 19457 management |

`pir-devnet.target` starts them all, and Recovery Witness with them. To restart every PIR service, run `systemctl restart pir-devnet.target`. Recovery Witness answers 503 after that until it has caught up again. Programs and settings are in `/opt/pir-devnet`, data in `/var/lib/pir-devnet`. Transparent and the publisher with Status get the largest CPU shares. Transparent's work for one block takes 21 to 28 seconds here and the devnet makes a block every 25. A wallet accepts transparent history only once it covers the newest block, so with Private queries on those funds can take a few minutes to show. Mainnet's 75 second blocks leave room. After a reset, Status has to finish one build between two blocks before it can answer. With a share of 90 it never did.

## Devnet resets

A normal reset needs no operator step. Each publisher walks back to the last block that both chains share, drops what came after it and reads the new chain. On the reset of 2026-12-31, from block 4,799,953 back to 4,795,273, Receiver, Enhance and Status answered again within two minutes of the node's return.

A reset also leaves the new chain shorter than the old one, which two checks would wait out. `pir-devnet-reset-watch` sees the drop and clears what they remember:

- History and Details lookups ask whether their old newest block is still valid, and the node has no block at that height to answer with. They start again from the new chain and download it from the publishers on the same server.
- Status keeps its newest 4,096 blocks, about 28 hours at 25 seconds a block. After a deeper reset it has none left to compare, so it reads the newest 4,096 again. It needs about 15 seconds without a new block to come back, so it stays away while someone mines blocks quickly.

Recovery Witness follows a reset on its own. If one of the others doesn't recover, stop `pir-devnet.target`, move `/var/lib/pir-devnet/publisher` and `/var/lib/pir-devnet/query` aside, and start it again. Receiver then needs about 20 minutes and Enhance about 90 to read the chain from Ironwood on.

## Update

Recovery Witness and the lookups here read blocks with the same code but keep their own copies of the programs. Update them together, so a fix can't reach one and miss the other:

1. Build as in the first install step below.
2. Copy the three programs to a folder on the server and run `sudo python3 /opt/pir-devnet/install.py <folder> <commit>`.

It checks the build against every service's settings before it replaces anything, records the commit for the status report and restarts `pir-devnet.target`. The replaced programs stay beside the new ones as `<program>.previous`. To go back, copy those to a folder without that ending and run it again with their commit.

## Install

1. Build from the workspace root. One build serves every PIR service, as in production. Without `native-reinspiring`, Enhance and Status speak older protocols that wallets refuse.

   ```sh
   RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq" cargo build --locked --profile release-fast -p pir-publisher -p pir-query-server -p pir-e2e-tests \
     --features pir-e2e-tests/recovery-witness-probe,pir-publisher/recovery-witness,pir-query-server/recovery-witness,pir-publisher/receiver,pir-publisher/status,pir-publisher/enhance,pir-publisher/transparent-history,pir-publisher/transparent-detail,pir-publisher/rocksdb-reader,pir-publisher/native-reinspiring,pir-query-server/receiver,pir-query-server/status,pir-query-server/enhance,pir-query-server/transparent-history,pir-query-server/transparent-detail,pir-query-server/native-reinspiring \
     --bin pir-publisher --bin pir-query-server --bin recovery-witness-probe
   ```

2. Create the system user `receiver-devnet`. Copy both programs and this folder to `/opt/pir-devnet`, and the units to `/etc/systemd/system`. Create a file `unused-cookie` there that holds `unused:unused`. The publishers need one to start, but the node wrapper handles access itself. Install `grpcio` with `pip install --target /opt/pir-devnet/lib grpcio`, and `python3-aiohttp` from the distribution.
3. Start `pir-devnet-node` and `pir-devnet-tls`, and copy its public root certificate, `/var/lib/pir-devnet/caddy/caddy/pki/authorities/local/root.crt`, to `/var/lib/pir-devnet/ca.crt`.
4. Build transparent's starting data as `receiver-devnet`. `$T` is `/var/lib/pir-devnet/transparent`. Use the installed program for all three, and check that `shards.json` names the network `test`, since wallets refuse anything else.

   ```sh
   pir-publisher ingest-events --zakura-rpc-url http://127.0.0.1:19450/ --zakura-cookie /opt/pir-devnet/unused-cookie \
     --data-dir $T/details --start-height 0 --stop-height 4795153 --txid-display
   pir-publisher publish-history --data-dir $T/details --output $T/bootstrap --through 4795153 \
     --recent-from 4121684 --recent-geometry decoupled-2k-8k --archive-geometry decoupled-32k-32k \
     --range-profile zcash-transparent-range-v2 --directory-choice all --zakura-rpc-url http://127.0.0.1:19450/ \
     --zakura-cookie /opt/pir-devnet/unused-cookie --source-sha <commit> --record $T/history-record.json
   pir-publisher detail bootstrap --root $T/details-root --journal $T/details --start 1 --through 4795153 \
     --geometry txid-4k8 --archive-target 180000 --recent-window 180000 --reorg-margin 28000
   ```

   The reorg margin keeps the sealed transaction details at least 28,000 blocks below the tip. A reset below them would stop that service. They end at block 4,766,633, and the devnet's oldest save is at 4,793,852.

   Copy `recovery-devnet.conf` to `/etc/systemd/system/recovery-devnet.service.d/pir-devnet.conf`, which adds Recovery Witness to the group. Then run `systemctl daemon-reload`, and enable and start `pir-devnet.target`.
5. Copy `routes.caddy` to `/etc/caddy/pir-devnet-routes.caddy` and add `import /etc/caddy/pir-devnet-routes.caddy*` to the site in `/etc/caddy/recovery-public.caddy`, above its last `handle`. Installing Recovery Witness's `wallet.caddy` again removes that line.
6. Copy `pir_status.py` to `/opt/nu9-pir-status/` and `nu9-pir-status.service` to `/etc/systemd/system/`, then restart that unit. They replace the ones that reported Recovery Witness alone. The devnet's admin page reads this report.

Restarting Caddy also restarts Recovery Witness, because its unit requires Caddy. It answers 503 for up to half a minute. To restart only Caddy, use `systemctl restart --job-mode=ignore-dependencies caddy`.
