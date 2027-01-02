# NU9 devnet PIR servers

Everything that is specific to the shared NU9 devnet's PIR servers. All services run on `recovery-pir-devnet`, except payment discovery, which has its own Droplet, `nu9-pir`. Delete this folder when that network shuts down. Nothing outside it depends on it.

| Folder | Services | On the server |
| --- | --- | --- |
| [`recovery-devnet/`](recovery-devnet/README.md) | Recovery Witness, which gives wallets the paths they need to spend after NU9 | `/opt/recovery-devnet` |
| [`devnet-lookups/`](devnet-lookups/README.md) | Receiver, Status, Enhance, and transparent History and Details | `/opt/pir-devnet` |
| [`discovery-lookup/`](discovery-lookup/README.md) | The reset watcher of payment discovery | `/opt/nu9-discovery-pir` on `nu9-pir` |

## Restarting

`systemctl restart pir-devnet.target` on `recovery-pir-devnet` restarts every PIR service there, Recovery Witness included. Stopping the target stops them all too. Wallets get errors until each one has caught up.

## Devnet resets

All of them follow a reset on their own and keep their programs. Each folder's README says what happens and what to do if a service doesn't come back.

## Updating the programs

Nothing updates when `main` changes. To move every service on `recovery-pir-devnet` to the newest `main`, or to one commit on it, run this from the repository root:

```sh
python3 tools/nu9-devnet/update.py --builder <ssh host> [commit]
```

The builder is an Ubuntu 24.04 x86-64 machine with rustup, `g++` and libclang. Add `--build-only` to stop before anything reaches the server. The programs are then in `~/nu9-pir-build/wallet-pir/target/release-fast` on the builder.

The command makes one build for `recovery-devnet` and `devnet-lookups`, so they can't end up reading blocks differently. It stops before changing anything if that build refuses a service's settings. It then restarts one service at a time and waits until wallets get a block newer than the restart. If a service doesn't get there within 20 minutes, it puts the previous programs back and restarts what it had touched. At the end it records the commit that the admin page shows. The page stops showing one if any of the five installed programs is later replaced by hand.

- Wallets get errors from each service while it restarts, so tell the team first. Don't run it during a reset.
- The previous programs stay beside the new ones, as `<program>.previous`.
- It installs programs only. Copy changed units, settings and scripts by hand, as each folder's README describes.

Run the tests with `python3 -m unittest test_install` in this folder and `python3 -m unittest test_reset_watch` in `devnet-lookups` and `discovery-lookup`.
