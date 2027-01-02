# Recovery Witness on a custom network

The test endpoint is `https://recovery-pir-devnet.valargroup.dev`. One 8-vCPU
Droplet runs the publisher, a full query replica and a wallet access check.
Mainnet and Testnet profiles serve the recovery trees of Ironwood, Orchard and
Sapling. A custom network serves Ironwood alone.
The validator stays on the selected network. This deployment is separate from
the fleet Terraform state and has no dependency on Receiver.

## Everyday operations

On the PIR Droplet, `sudo recovery-devnet status` reports the source height,
replayed height, served head, last generation check and reason for a pause.
The attempt ID and start time survive a normal service restart. The top level
describes Ironwood; `pools` has the same for Sapling and Orchard.

Each pool opens as soon as its own checks pass, and closes alone when one fails.
The first read of Sapling and Orchard covers millions of blocks, so it takes
hours. Ironwood stays open meanwhile.

* For a normal reset on Evan's devnet, wait for the active generation to
  change. There is no operator step. A failed reset that leaves the existing
  generation active keeps its data.
* To force a full local replay, run **`sudo recovery-devnet rebuild`** once.
  It pauses wallet access immediately, starts both processes with fresh
  directories and keeps the old data until the replacement passes verification.
  It leaves the external node untouched.
* Without a generation feed, run `sudo recovery-devnet pause` **before** the
  node resets. Once the replacement is available, use `rebuild`.
  Use `resume` only when the original chain is still active.
* To change networks, pause, edit `/etc/recovery-devnet/network.json`, then
  run `rebuild`. Use a unique wallet-compatible name of 1–64 ASCII letters,
  digits, underscores or hyphens. Supply the genesis hash in RPC display order
  and the first Ironwood height. Mainnet and Testnet select their fixed
  presets. A fork can use the Testnet preset when it shares those parameters.
  For an independent private RPC adapter, set `relay` to false, use a
  credential-free loopback URL to the authenticated adapter and omit
  `generation_url` if no compatible feed exists.

Wallet requests receive 503 while a replacement is being checked. The feed
format is the devnet status API's `network` object with a generation, synced
flag, UNIX update timestamp, NU6.3 height and a tip hash at the reported
height. The controller checks roughly every five seconds. During a feed
outage a previously verified chain can stay open for at most 30 seconds
from the last fresh observation while RPC still agrees. A new process waits
for a fresh check. A conflicting hash pauses access without erasing state.

The first replay reads every block and the pool's note count starting at the
pool's first block. Check disk space for the current and replacement runs. The
controller compares the wallet head to the validator at the same height.
Up to 255 notes the head suffices. With a complete group the controller
locates the first public note by block height, makes an encrypted lookup
and verifies its path. A run that loses its generation cannot reopen the gate.

## Saved PIR indexes

For the shared Testnet fork, the source relay reports the height and hash
of each saved checkpoint via authenticated `GET /checkpoints`. After a
verified encrypted lookup the controller saves matching publisher journals
in `/var/lib/recovery-devnet/checkpoints/<save>` on the PIR host, and the older
pools' in `checkpoints-sapling` and `checkpoints-orchard` beside it. Each
directory contains just the block and leaf prefixes through the saved tip,
plus an index manifest with the network profile, note count and checksums.

A new generation tries After NU9, Before NU9 and finally the original fork
checkpoint. Only a checkpoint on the active chain with matching note count,
profile and file digests is eligible. The publisher works on its own copy.
The query server rebuilds its tables and the normal wallet checks still run.
`recovery-devnet status` shows the save each pool started from in `attempt.restored`.
A missing or invalid index falls back to an earlier save or full replay.
An explicit `rebuild` ignores all saved indexes. A service restart on the
same generation resumes the run in place.

## Host configuration

Use a separate Ubuntu 24.04 host in the source's VPC. Allow public HTTPS,
ACME validation and operator SSH. The example profile uses the private
relay on Evan's devnet. Keep the DNS record DNS-only. Use systemd, Caddy,
Python 3.12 and the distribution's `python3-aiohttp` package on the PIR host.
Build the programs with [`update.py --build-only`](../README.md#updating-the-programs).

1. On the source host install `source.py` in `/opt/recovery-source` and
   `recovery-source.service` under `/etc/systemd/system`. In the root-only
   `/etc/recovery-source` directory put `source.json` with `bind` (the source
   VPC address) and `peer` (the PIR VPC address), plus `rpc.crt`, `rpc.key`
   and `access`. The relay binds the VPC socket before joining the active
   bridge's network namespace and dropping to `nu9-fork`. It uses the
   existing validator config and cookie in place. In addition to the saved tips, only getblockcount,
   getblockhash and getblock at verbosity 0 or 1 are available.
2. Keep the relay key and access credential in the PIR deployment Infisical
   project, environment `dev`, path `/recovery-devnet`. Install the decoded
   `RPC_TLS_KEY_B64` on the source only. Install `RPC_ACCESS_KEY` as the
   file `access` on both hosts. Use a certificate for the source private IP.
   Copy the public certificate to the PIR host and renew it before expiry.
   The PIR host never needs the node's admin cookie.
3. On the PIR host install the three binaries and `controller.py` in
   `/opt/recovery-devnet`, the operator command in `/usr/local/bin` and the
   unit in `/etc/systemd/system`. Create the unprivileged `recovery` account.
   Use `network.example.json` as `network.json`. Place it, `access` and `rpc.crt` in `/etc/recovery-devnet`
   readable only by root and that service account.
4. Install `Caddyfile` as `/etc/caddy/Caddyfile`, start Caddy, and copy its
   internal public root certificate to `/etc/recovery-devnet/ca.crt`. The
   loopback TLS listener exposes publisher discovery and recovery objects
   to the replica. Enable the source and PIR services on their respective
   hosts. After confirming the private relay and closed wallet gate, install
   `wallet.caddy` as `/etc/caddy/recovery-public.caddy` and restart Caddy.
5. Verify that only the wallet head, public setup and encrypted query are
   routed externally. Check the local command and the wallet HTTPS address.
   Inspect the two units with `journalctl` when progress stops. Do not reset
   the shared node to diagnose a local replay.

Run `python3 -m unittest test_controller` in this directory with aiohttp
installed to exercise resets, outages and wrong-chain responses locally.
