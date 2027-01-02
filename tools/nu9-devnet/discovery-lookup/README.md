# Payment discovery on the NU9 devnet

Wallets find post-quantum payments at `https://nu9-pir.valargroup.org`, which runs on the Droplet `nu9-pir`. Its programs, settings and notes are in `/opt/nu9-discovery-pir`. This folder only holds its reset watcher.

## Devnet resets

`nu9-discovery-pir-reset-watch` asks the node for its height every 5 seconds. When the tables end more than 20 blocks above it, the chain was reset. The watcher then stops both services, moves `/var/lib/nu9-discovery-pir/data` to `data.old`, starts them again and deletes the old tables. If it is interrupted, it goes on from `data.old`. Lookups come back about a minute later.

Without it they stay away. The publisher never changes a span that it has published as final, which the first one is within 4,456 blocks of NU9. After a reset that span holds other payments, so the publisher refuses its own new tables.

If a reset moves the NU9 height, that still needs a hand: stop both services, set the new height as `activation_height` in `publisher.json`, delete the data folder and start them again.

## Install

Copy `reset_watch.py` to `/opt/nu9-discovery-pir` and the unit to `/etc/systemd/system`. Then run:

```sh
systemctl daemon-reload
systemctl enable --now nu9-discovery-pir-reset-watch
```
