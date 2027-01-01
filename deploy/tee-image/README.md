# Measured TEE gateway image (Compute Engine, AMD SEV-SNP)

One file, `\EFI\BOOT\BOOTX64.EFI`, holds the kernel, its command line, the first process (`teeinit`), `nexus`, its
configuration template and the chain nodes it may use. There is no other root file system, no shell, no ssh server, no
package manager and no cloud guest agent. A verifier learns from the attestation whether a gateway runs exactly this file.

## Build

    deploy/tee-image/build.sh deploy/tee-image/networks/<network> <out-dir>

Needs Linux x86_64, Go 1.26.0, curl and dpkg-deb. The same commit and network directory give the same bytes on any machine.
`VERSION`, `COMMIT_ID` and `NAME` from the
environment also go into the image; the build prints them.
`<out-dir>/image.json` is the manifest a verifier needs, `disk.raw` the disk to import. A network directory holds:

- `network.json`: the chain nodes under `nodes`, each with host and TLS key hash, and under `tunnels` the loopback ports that
  lead to them. To replace a node, change its one entry and build a new image. The nodes are measured, because whoever chooses
  the chain node can show the gateway an invented chain. A tunnel leads to one node. For several nodes list several tunnels
  and enter their `listen` addresses in the nexus configuration under `chain.backups`: nexus changes nodes only after comparing
  heights. nexus needs the gRPC and the CometBFT RPC endpoint (transaction indexing on) of each node, both with a pinned TLS key.
- `nexus.yaml.tmpl`: the nexus configuration. The `@...@` values are filled in at start from the instance attributes.
  `TestMeasuredImageConfigurationsStartOnAV1Chain` in `internal/app` starts nexus with every template, with the answer to
  "does the chain run V1" fixed to yes, and fails when one misses something V1 demands.
  For any chain that is not a test chain the build stops unless `ingress.require_sdk_envelope` is `true`.

`networks/testnet` is the configuration of trueopen-testnet-2. The chain id and the nodes are measured: for another chain, or when a
node changes its TLS key, the image must be rebuilt, and the new image makes new keys.
A rebuilt image has other measurements: add it to the signed release list first, then switch the gateway to it.

## Release

The proof rests on two things Google does today and does not promise in writing: it issues vTPM certificates to Confidential
VMs only, and a Confidential VM does not start a disk that has no UEFI boot files. Test both before the first launch and
before every image release:

1. On a Linux machine, as root: `google-check/make-bios-disk.sh <out-dir>`. Upload `disk.tar.gz` and import it with the
   command at the top of that script. The import must name all the listed guest OS features, otherwise Google refuses the
   confidential VMs and the check decides nothing.
2. `google-check/check.sh <project> <zone> <image> --subnet=<subnet>`. It starts nine small VMs, tests SEV-SNP, SEV and TDX,
   and deletes them. Delete the imported image and the uploaded file yourself.
3. Release only on exit 0, and keep the output with the release. Exit 1: one of the two no longer holds, and existing image
   proofs can no longer be trusted either. Exit 2: undecided, or a VM may be left over: read the output and run it again.
4. Build the release network directory on two machines with different accounts and compare `disk.raw` and `image.json`.
5. Add the image to the signed release list and publish it.

### Release list

Verifiers accept the images that a signed list names, and nothing else. The list also sets the oldest AMD platform firmware
(`min_tcb`, per product line) and names Google firmware versions to refuse. `internal/tee/releases.go` defines its fields.

    nexus-tee-verify release keygen --key release.pem                # once, on an offline machine
    nexus-tee-verify release sign --key release.pem --list list.json --out releases.json
    nexus-tee-verify release sign --key second.pem --list releases.json --out releases.json   # a second signature

- Each new list has a higher `sequence`. A verifier that keeps state refuses an older one, so publishing an old list again
  does not bring a revoked image back. A verifier that runs once cannot tell; it sees only the expiry date.
- To revoke an image, set `revoked` to the reason, or remove the entry. During an upgrade keep the old and the new image.
- A list is valid for at most 90 days, so that withholding a new one has an end. Sign a new one in time: after the expiry
  nobody can judge any gateway.
- The signers decide what counts as a genuine image. Anyone can rebuild an image from the commit and network directory in its
  entry and compare the manifest.

Check one gateway with `--release-list <file or URL> --release-key <public key>` in place of `--image-manifest`,
`--product-line` and `--min-tcb`. Check all of them, again and again:

    nexus-tee-verify watch --chain-grpc <node> --chain-id <id> --release-list <file or URL> --release-key <key> \
        --state watch.json --listen 127.0.0.1:9109

It reports a gateway that fails, that stops offering an attestation it offered before, or that is unreachable for longer than
`--grace`. Use a chain node you run: it names the gateways and their keys.

Alert on `tee_watch_round_errors`, on the age of `tee_watch_last_round_timestamp_seconds` and on
`tee_watch_release_list_expiry_timestamp_seconds` as well as on `tee_watch_alerts`: when no gateway could be judged,
`tee_watch_alerts` is 0. `--listen` has no access control; keep it on a private address.

## What the operator controls

Seven instance attributes. They are untrusted and not measured: teeinit checks their form and ignores everything else on the
instance (ssh keys, startup scripts, serial port input).

| attribute | form | a wrong or hostile value can | it cannot |
|---|---|---|---|
| `trueopen-builder-address` | a Builder address | make the gateway useless: verifiers compare it with the chain | register keys, the operator key does that |
| `trueopen-public-endpoint` | `https://host:port` | make the gateway unreachable | redirect clients, they take address and TLS key from the chain |
| `trueopen-audit-storage` | JSON, below | lose, delay or withhold audit material, and show who uploads and downloads how much and when | reveal content, or make the chain judge a Worker's material as bad |
| `trueopen-check-sender` | JSON, [below](#check-orders-test-networks-only), optional | spend what the session holds; send one user's orders to Workers that wait for their check | reach the paying account's key, or stop other orders |
| `trueopen-billing-check` | `on` or `off`, [below](#billing-check), optional | turn the gateway's own check of speech length off, so that every speech order is audited, or on | change the result of a check |
| `trueopen-chain-nodes` | the names of all chain nodes of the image, [below](#order-of-the-chain-nodes), optional | choose which of them the gateway uses first | add a node, or change an address or a key |
| `trueopen-intake` | `open` or `closed` | make the gateway take no orders | change what the gateway does with an order |

    {"endpoint": "https://name[:port]", "region": "...", "bucket": "...",
     "admin": {"access_key": "...", "secret_key": "..."}, "uploader": {...}, "downloader": {...}}

The storage is an S3 service with versioning and Object Lock, with a publicly trusted certificate, reachable by Workers and
Verifiers. Give every gateway a bucket of its own. It only ever holds ciphertext: the Worker encrypts each bundle with a fresh
AES-256-GCM key and sends that key to the gateway over TLS, and the gateway keeps it in memory. nexus compares the bytes it reads
back with the hash the Worker declared and the chain locked, so changed bytes are never judged as the Worker's fault.

**An honest Worker can still lose money to a hostile storage.** The storage can answer the health probe correctly and spoil only
real uploads. The gateway then keeps sending heartbeats, so the chain does not stop the Worker's clock, and the Worker turns to
the next gateway selected for the order. If the storage of every selected gateway is hostile, the upload window ends and the chain
pauses the Worker. With the parameters of the testnet genesis file (the current parameters on the chain decide):

- Material that arrives in the late window (172800 blocks, about 24 hours) costs 5% of the bond per settlement period. The first
  two late periods in the rolling window are free.
- Material that has still not arrived when the late window ends costs 50% of the bond **the first time**. The second time within
  the window (5184000 blocks, about 30 days) the whole bond is slashed and the Worker is removed for good.

**Required before mainnet: the gateways selected for one order must not all belong to one operator or use one storage.** The chain
does not check this today. Copies of the material on several gateways reduce the risk but do not remove it.

### Taking orders

**A new machine takes no orders until `trueopen-intake` is `open`.** The attribute is read every five seconds, so no restart is
needed:

    gcloud compute instances add-metadata <vm> --metadata=trueopen-intake=open

- `closed`: new orders are refused at once with `NEXUS_INGRESS_NO_CAPACITY: Builder is draining`, so clients go to another
  gateway. An order that no GPU node has accepted yet is refused the same way. Accepted orders are finished, audit material is
  still received and served, and heartbeats go on. Close it before maintenance, wait until nothing is open on chain, then stop the machine.
- A session bound to this gateway cannot change gateways at once: another one has to take it over on chain first, and the user's
  order waits for that. A takeover by this gateway that went out on chain before it was closed still gets its order dispatched.
- Without the attribute the gateway is closed. While the metadata server does not answer, or for any other value, the last
  value stays; after a restart of the machine that is closed.
- It is open or closed for everybody. A trial with a few accounts only is not possible.
- See it from outside: `GET /readyz` answers 503 and names `intake`. The serial port shows each change and, once a minute,
  `intake=`.
- The chain has no rule that penalises or removes a gateway for taking no orders. It stays in the Builder set, is still drawn
  as one of the gateways of other orders, and must keep serving those.

### Check orders (test networks only)

With `trueopen-check-sender` this gateway sends the check orders of the chain's admission check by itself (`check_sender` in
`nexus.example.yaml`). Give it to one gateway of the network. It is read at start.

    {"account": "trueopen1...", "session_id": "0x...", "key_armor": "...", "key_password": "...",
     "max_orders_per_node_per_day": 10, "min_balance": 0,
     "orders": [{"model_id": "...", "profile_version": 1, "task_type": "CHAT", "media_type": "application/json",
                 "max_output_tokens": 64, "price_bid": 1000000, "max_fee": 100, "input": "... {{random}} ..."}]}

- **An instance attribute is no secret store.** It is kept as plain text, and everyone who may read the project's metadata can
  read the session key. Use a session of its own for this, with a spend cap and only as much in it as a few days of check orders
  cost. `key_armor` is what `keys export` writes; the key of the paying account never goes here.
- `mkimage` refuses a template with these values for any chain that is not a test chain. **Before mainnet** the key must be
  delivered to the machine after a successful remote attestation, or be sealed to it.
- The session can be opened on chain before the gateway starts. A later change needs a restart, and a restart loses the audit
  keys in memory: wait until the gateway has no open audit material.
- With `account` alone, the orders of that account go to the waiting Workers and somebody else has to send them. No key is needed.
- A mistake in the value costs only the check orders. The serial port says so, without the value.

### Billing check

`trueopen-billing-check` turns the gateway's billing check (`billing_check` in `nexus.example.yaml`) on or off.

- **It is not measured.** An attestation does not show whether the check is on. The operator of the gateway controls it.
- **Off, the default: every speech order is audited.** The receipt then says that nobody checked the billed length, and the chain
  audits each of those orders.
- `on`: the gateway measures the length of the delivered audio itself and compares it with the length the Worker reports. An
  order whose Worker does not report more than that, within the chain's tolerance, is audited at the normal rate. All others are
  still audited every time. The measured file must be the one the receipt commits to, and only a speech order can pass this way.
- Transcription is still audited every time: its length is that of the input audio, not of the output the receipt commits to.
- Speech needs no billing spec for this, and the image holds none. Text needs one: with `on`, text orders are audited as with
  `off`, but their receipts go on chain up to 1.5 seconds later (`v1.receipts.outcome_wait_ms`). Images and video do not change.
- It is read at start. A later change needs a restart, and a restart loses the audit keys in memory: wait until the gateway has
  no open audit material.
- Without the attribute, or with any other value, the check is off and the gateway starts normally. The serial port shows
  `billing check: on` or `billing check: off`, and a line of its own for a refused value, without the value.

### Order of the chain nodes

The chain nodes, with their addresses and TLS keys, are part of the measured image (`network.json`). `trueopen-chain-nodes` only
changes which of them comes first. Give the gateways of one network different first nodes, so that one slow node does not make all
of them switch at once:

    gcloud compute instances add-metadata <vm> '--metadata=^;^trueopen-chain-nodes=backup-1,backup-3,primary,backup-2'

- It must name every node of the image exactly once. Without the attribute, or with any other value, the order of the image stays
  and the gateway starts normally.
- It is read at start. A later change needs a restart, and a restart loses the audit keys in memory: wait until the gateway has
  no open audit material.
- Put the steadiest nodes first, and measure before choosing.
- The serial port shows `chain nodes, first choice first: ...`, and a line of its own for a refused value, without the value.
- It is not measured, so an attestation does not show the order. All nodes it can name are.

Apart from the intake switch, the check orders and the billing check the values never reach dispatch, signatures or keys. The chain
connection comes from the measured configuration, except for the order of its nodes.

Audit material records and keys are in memory: after a restart the gateway cannot serve material it had locked before.

The VM needs `--confidential-compute-type=SEV_SNP`, `--shielded-vtpm`, a GVNIC network interface and an image imported with the
guest OS features `UEFI_COMPATIBLE,SEV_SNP_CAPABLE,GVNIC`.

## What is proven, and by whom

| part | evidence | guaranteed by |
|---|---|---|
| memory encryption, no debugging, the guest firmware | SEV-SNP report, Google's signature over the firmware | AMD hardware |
| keys and gateway identity belong to this VM | hashed into the SEV-SNP report | AMD hardware |
| kernel, command line, teeinit, nexus, configuration, chain nodes | vTPM quote of PCR 0, 2, 3, 4, 11, 12, 13, tied to the report in both directions | Google, whose host software runs the vTPM |

On Compute Engine the SEV-SNP launch measurement covers only the firmware. Trusting this image therefore means trusting Google.

`image.json` lists the accepted values of PCR 0 (firmware version and "this is a SEV-SNP VM") apart from the others, because
they come from Google and not from the image. If Google raises the firmware version, running gateways keep their keys, but
verification fails until the new value is in `firmware_pcr0_sha256`. The quote is evidence only because Google certifies the
vTPM keys of Confidential VMs alone: an ordinary VM can start in BIOS mode, where root may set every PCR to the values of a
genuine image. `BootChainPCRs` in `internal/tee/bootchain.go` has the details.

## Keys

Keys are created inside the VM and stored in the `trueopen-state` partition, encrypted under a vTPM key that exists only for
the same VM instance in the same measured state.

- Restart, stop and start: the same keys.
- A few hard resets in a row put the vTPM into its password lockout. nexus clears it, since these keys have no password.
- If Google's certificate server is unreachable at start, teeinit tries again for about six minutes and then powers off. Keys
  that cannot be opened power it off at once.
- Any other image, including an upgrade, and any new instance: new keys. The operator key, which never enters the VM, registers
  them on chain. `teeinit` prints the public identity on the serial console as `TRUEOPEN_PUBLIC_IDENTITY`.

## Serial console

The only output. Texts that are not on an allow list are replaced by their length, because the operator reads this console.
Error texts are shown in full only until nexus has opened its port: before that no user data has entered the VM.
The port carries about 11 KB/s; under load ordinary lines are dropped, counted in the heartbeat (`log_lines_dropped`), and
boot measurements, key, attestation and configuration events are always written. `listening sockets:` shows every socket that
accepts traffic.

Once a minute the port shows the health of the machine: `heartbeat` (available memory, `mem_cached_kb`, `mem_shmem_kb`,
anonymous memory `mem_anon_kb`, load) and `metrics`, the numbers nexus serves on `127.0.0.1:9464` inside the VM: memory, goroutines,
file descriptors, connection counts, the size and the used bytes of the file system of the data directory, and the 50th, 95th and 99th percentile and the maximum over the last ten minutes of
the age of the newest block and of the blocks not handled yet. That port cannot be reached from outside, and only numbers
with a name on teeinit's own list are printed.

`clock_offset_ms` in the heartbeat is how far the clock was behind Google's time at the last measurement (negative: ahead).
teeinit sets the clock once before nexus starts, asking only the metadata server (`169.254.169.254`, UDP 123), and then measures
every minute and slews it by at most 0.5 ms a second. It never jumps while nexus runs. Without an answer, or when the answer is an
hour or more away, the machine keeps its own time and orders are taken as before. `clock ALERT:` lines report an offset of a second
or more, ten minutes without an answer, and an answer that was not believed.

Close the intake before every restart, and open it again only after comparing the clock with the time of the newest block: they
must be less than five seconds apart. If a running machine is two seconds off, close the intake, wait until no order and no audit
material is open, and restart it. Do not let it get further: Workers refuse audit material requests that are two minutes off, so
open material would never be settled, and a restart loses the material keys, which are only in memory.

`mem_cached_kb` includes the memory file systems, which hold nexus's data directory; `mem_shmem_kb` is that part. The kernel
can take back the rest of the cache but not this part, so a data directory that keeps growing shows as a growing
`mem_shmem_kb`, not in `mem_anon_kb` or `rss_bytes`.
