# Enhance PIR changelog

## 0.0.1 — Unreleased

- Enhance keeps publishing after NU9 activates. The first block with an Ironwood
  JoinSplit used to stop ingestion. Each JoinSplit output now gets a record, with zeros
  in `cv_net` because it has no value commitment. The record format is unchanged. A
  publisher must be running this when NU9 activates.

- The publisher can follow Testnet with `"network": "test"`. Mainnet is the default.

- A host with enough memory can hold more than seven Enhance shards. `sealed_shards` and
  `max_objects` accept up to 24. The defaults stay at 6.

- A first read of the chain fetches 64 blocks at a time and commits them in batches.
  Failed reads back off from 2 to 60 seconds and retry one block first.
  A reorganization during a read no longer leaves the replaced block's records in the
  journal. Each block must now be the child of the one before it.

- A wallet `init` that waits out a publisher withdrawal no longer counts that
  wait toward `init_latency`. After a reorganization the publisher withdraws
  Enhance for about 15 s, and `init` retries until it can answer. On 2026-11-28
  three such inits out of 288 took 2.5-15 s and fired the 2 s warning, although
  every one returned 200. Enhance and Status `init` and Receiver reads that share
  this retry now record their latency without the time slept between retries.
  Slow attempts still count, and a request whose retries run out within 15 s
  still returns its last refusal and keeps its full duration.

- Enhance ingress no longer falls behind during a burst of fast blocks. When
  the publisher committed again before ingress adopted the publication its
  router had just taken, ingress waited for the newest one, but the router could
  not take it while every view ingress served stayed pinned. The stack was stuck
  until the oldest pinned publication lost authority, so ingress fell up to five
  commits behind and wallet `init` stalled once its own publication lost
  authority too. Ingress now adopts the publication its router has ready.

- A reorganization that replaces only blocks above the current Enhance
  publication's anchor no longer leaves Enhance withdrawn until a replacement is
  built. The publisher still withdraws first, so earlier leases stay void, then
  serves the same publication again once it passes the restart checks, including
  a fresh canonical-anchor check. A build that the withdrawal made unpublishable
  stops at its next step instead of running to the end. Since mainnet blocks sped
  up on 2026-11-06, about ten reorganizations a day each refused wallet `init` for
  a median 35–50 s, while the current publication sat 1–7 blocks below the new
  tip, so a shallow one usually leaves its anchor canonical. A reorganization that
  replaces the anchor block, or rewinds sealed history, still waits for the
  replacement.

- APM has an `assignment` alert family, in shadow until
  `PIR_APM_ASSIGNMENT_ALERT_MODE=active`. It warns as soon as the publication the
  next Enhance domain will create cannot be served by a fresh router and its
  workers, goes critical when fewer than 1,024 rows remain, pages when a
  published domain has no router and worker, and raises a coverage alert when
  the evidence is missing instead of looking healthy.

- The publisher reports the rows left before the next Enhance domain opens
  (`enhance_rows_before_next_carveout`) again, which the October 2026 HTTPS
  cutover had dropped, so APM's `capacity_shard_rollover` has data. Packing
  routers report every configured domain and its workers, and workers report
  their configured domains and whether other routers can use them, including
  domains not yet published. On 2026-11-09 a mainnet burst filled domain 0,
  domain 1 opened with no role configured for it, and every wallet `init`
  failed. The deployment docs and example inventory now assign future domains
  ahead of time, which every role already supports.

- Wallet `init` waits at most its 15 s window for a publisher restart even when an
  authority refresh stalls. The first refresh and every retry are raced against the
  time left in that window, so a refresh stuck behind the shared publisher client
  or a slow publisher answers the last refusal when the window ends instead of
  waiting out the 120 s request timeout.

- A restarted publisher serves its last Enhance publication again after checking it,
  instead of leaving Enhance withdrawn until a new publication is built (up to 45 s
  after a block with new records). The restart still withdraws it first, so leases
  from the previous process stay void. It returns only if no recovery or domain fence
  was raised and none of its sessions was revoked since it was published, its
  inventory matches, every object hashes to its digest and its anchor block is still
  canonical, and never once a start began adopting a rebuilt journal, even if the
  publisher stopped before publishing from it. Otherwise it stays
  withdrawn, as before, until the next publication. A restore counts as the
  publisher's last advancement, so publication monitoring keeps reading its metrics.

- A restarted publisher serves Enhance again sooner. Verification hashes a
  publication's objects on up to four threads instead of one, and preparation
  hashes each unit's rows once instead of twice. On the production host, where
  hashing is about 17 s of one core per publication, this shortens the gap after
  every publisher start. Each committed publication logs how long it took to build
  and verify and how much it hashed.

- A publisher stop ends Enhance publication building and verification at the
  next shard, unit or object, including between the units, hint and packing of a
  changed shard, so a stop mid-preparation no longer waits up to 26 s.

- Wallet `init` and Status `init` requests wait up to 15 s for a restarting
  publisher's authority instead of answering 503 (or, for Status, 410) at once,
  re-checking authority on every attempt. Enhance, Status and Receiver query roles
  treat a publisher that does not answer, or whose proxy answers 502–504, as
  restarting and re-poll it every second, for up to 30 tries, instead of backing
  off for 10–40 s.

- Load autonomous ingress router assignments from host JSON and enforce publisher
  compatibility before opening state or listeners. A confirmed major-version
  mismatch during synchronization stops the host with the discovery error;
  transient failures still retry.

- Read canonical blocks, fees and Status chain data through wallet-libraries'
  server-only chain adapters (`zakura-server-chain`); the server no longer
  depends on the node's crates. Fee rules, spent-output caching and batching, and
  failure behaviour are unchanged.
- Introduce the `enhance-pir` client and protocol crate for schema 11,
  `ironwood-enhance-pir-v7`, with 653-byte Ironwood ciphertext-suffix records
  and the `simplepir-p16-q48-v1` query profile.
- Replace storage loans with fixed shard ownership and composed successor-tail
  domains; seal after 1,000 canonical successor blocks.
- Separate content-addressed session identity from routing and placement; persist
  deep-recovery epochs and revocations and fence admitted responses.
- Add explicit wallet routing refresh and reusable sessions, with optional
  birthday-based cover rounds. v6 framing and clients are incompatible.
- Add packing admission and retain worker resource lifetime pins.
- Serve the manifest, session documents and queries only from query ingress
  backed by packing routers; the coordinator keeps private operator routes.
- Provide the optional `enhance-pir-cli` diagnostic client and the coordinated
  `enhance-pir-server` and `enhance-pir-load-test` binaries.
- Include manifest and session validation, private row queries, and
  routing-, session-, request- and anchor-bound responses. Wallets remain responsible for accepting the
  chain anchor and authenticating reconstructed notes.

- Publish exact whole-transaction fees for every non-coinbase transaction with
  Ironwood actions, including transparent, Sapling and Orchard parts. Spent
  outputs are resolved from the block, a bounded cache and batched
  `getrawtransaction`; an unresolvable output fails the block. Add
  `rebuild-journal` and coordinator startup adoption of a verified staged journal
  to repair historical fee-absent records. The record layout is unchanged.
- Move to ipir-sp rc.6. The experimental `native-reinspiring` build uses
  two-mask output with 29-bit rounded public masks
  (`ironwood-enhance-pir-v9-native-two-mask-m29`, control version 4). This
  halves the native packing-key upload. The same feature adds a native Status
  profile, `status-pir-v3-native-two-mask-m29`. Default q48 protocols are unchanged.
- Production hardening. The query ingress buffers the complete bounded body
  under a separate `--uploads` limit (default 256, four per client) before
  taking a forwarding permit; the packing router and legacy coordinator read
  the body before admission. Coordinator readiness recovers after a successful
  control refresh. Public 5xx/429 messages no longer echo upstream transport
  text. `ENHANCE_INTERNAL_TOKEN` optionally requires a shared bearer token on
  worker, router and ingress control routes. Public manifest and session reads
  are bounded to 64 concurrent requests. Under `native-reinspiring`, parameter
  identities bind the native params encoding, mask/query/response widths and
  column count; default v7 identities are unchanged. The interim
  `ironwood-enhance-pir-v8-native-poc` revision is retired.
- A second external worker on one host gets its own configuration file and
  loopback management port, instead of sharing the first worker's.

This entry describes the source prepared for the first release. Production
promotion requires separate hardware and operational qualification; the
repository's dated evidence does not qualify this source tree automatically.
