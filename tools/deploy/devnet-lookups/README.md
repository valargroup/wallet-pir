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
| `pir-devnet-status-window` | Clears Status's saved blocks after a deep reset | |
| `pir-devnet-tls` | TLS between publishers and query servers | 19453 |
| `pir-devnet-query` | Receiver, Enhance and Status lookups | 19454 wallets, 19457 management |

`pir-devnet.target` starts them all. Programs and settings are in `/opt/pir-devnet`, data in `/var/lib/pir-devnet`. Everything runs at low CPU priority so Recovery Witness comes first.

## Devnet resets

A normal reset needs no operator step. Each publisher walks back to the last block that both chains share, drops what came after it and reads the new chain.

Status keeps only its newest 4,096 blocks, about 28 hours at 25 seconds a block. A reset that goes back further leaves it nothing to compare, so it would wait until the new chain reaches the oldest block it kept. `pir-devnet-status-window` watches for that drop, clears those blocks and restarts the publisher, and Status reads the newest 4,096 again.

If one doesn't recover, stop `pir-devnet.target`, move `/var/lib/pir-devnet/publisher` and `/var/lib/pir-devnet/query` aside, and start it again. Receiver then needs about 20 minutes and Enhance about 90 to read the chain from Ironwood on.

## Install

1. Build from the workspace root on the target CPU.

   ```sh
   cargo build --locked --profile release-fast -p pir-publisher -p pir-query-server \
     --features pir-publisher/receiver,pir-publisher/status,pir-publisher/enhance,pir-query-server/receiver,pir-query-server/status,pir-query-server/enhance \
     --bin pir-publisher --bin pir-query-server
   ```

2. Create the system user `receiver-devnet`. Copy both programs and this folder to `/opt/pir-devnet`, and the units to `/etc/systemd/system`. Create an empty file `unused-cookie` there, since the node wrapper handles access itself. Install `grpcio` with `pip install --target /opt/pir-devnet/lib grpcio`, and `python3-aiohttp` from the distribution.
3. Start `pir-devnet-tls` once and copy its public root certificate, `/var/lib/pir-devnet/caddy/caddy/pki/authorities/local/root.crt`, to `/var/lib/pir-devnet/ca.crt`. Then enable and start `pir-devnet.target`.
4. Copy `routes.caddy` to `/etc/caddy/pir-devnet-routes.caddy` and add `import /etc/caddy/pir-devnet-routes.caddy*` to the site in `/etc/caddy/recovery-public.caddy`, above its last `handle`. Installing Recovery Witness's `wallet.caddy` again removes that line.
5. Copy `pir_status.py` to `/opt/nu9-pir-status/` and `nu9-pir-status.service` to `/etc/systemd/system/`, then restart that unit. They replace the ones that reported Recovery Witness alone. The devnet's admin page reads this report.

Restarting Caddy also restarts Recovery Witness, because its unit requires Caddy. It answers 503 for up to half a minute.
