# Bronze migration R3

One standard Linux runner reads an existing private task and copies eligible binary originals with Drive v3. No upstream data client or package install is required. No push, cron or pull request can start the controller. The fixed Actions concurrency group covers all modes and branches. A previous owner must have a completed GitHub run attempt. The private heartbeat is for observation only.

## Entry and evidence

The dedicated workflow accepts only a mode. The deployed revision must be on the default branch. It verifies checkout and runs offline tests before exposing the three existing Google OAuth secrets to the controller step. The controller locates an owned task by an opaque SHA-256 pin, verifies the ordered scope pin and current specification hashes, and checks private ownership and parent relationships. The pair of pins is specific to the approved configuration. Keep all settings, IDs and raw evidence on Drive.

- **inspect** verifies existing receipts and a synthetic marker round trip in private task storage. It pages through the source and target, stores compressed metadata and cursors, freezes the baseline, and checks capacity. No market files are copied.
- **migrate** picks up the saved state. A bounded first wave with four copy slots covers the earliest available shards across lanes. A second runner replays those receipts read-only before bulk work. Subsequent waves take eligible rows from the common manifest.
- **resume** runs only after a saved continuation with the same code revision and verifiable prior owner. A continuation is requested after the first wave and near the runner deadline if work advanced. The controller checks for competing jobs first. No periodic recovery schedule is installed. A dispatch failure or uncertain response requires checking the run list and private checkpoint before any further dispatch.

Only the publisher writes the three canonical documents. Every chunk has a content digest and is read back before its reference is committed. Each reservation records identity, cumulative attempt, target parent and operation marker. A worker verifies the source before and after copying. An ambiguous response leads to bounded read-only reconciliation and, if necessary, quarantine. Only a definitive retryable rejection is eligible for another request, capped at three reservations. Missing or changed receipts never grant permission for another copy. Every wave saves individual results, lane counts, performance and control decisions. The response rate is shared by this controller's calls. Account-wide quota remaining is unknown unless independently reported.

## Acceptance and limits

The baseline records observation times. Final source arrivals are a separate delta. Discrepancies, unclassified files, duplicates and ambiguous writes block closure. The result is copy integrity only. Source quality, including unknown or held status, remains separate. The migration never updates a source, removes a file, starts a downloader, or approves downstream layers.

The standard-library transport adapts the OAuth refresh shape, child checks, error classification and retry timing from `scripts/r11_backer/drive_pilot.py` and `drive_retry.py` at `ecc9313ad578be9dfbed81a6b8e28d17adae4b74`. The durable receipt protocol adapts the intent/claim and verified acceptance pattern from `cross_run_ledger.py` at the same revision. Legacy leases, fixed roots, dependencies, and four/six-attempt retry wrappers are excluded. The legacy workflow remains unchanged. Historical reference runs cover limited copy/reuse and sandbox replay only.

A legacy controller lost checkpoint listings on broken pipes. This client resets dead transports and retries reads with a bounded budget. An early R3 inspection exposed provider version churn on control documents. Updates now compare the prior digest, modification time, name, location, MIME type and privacy, then read back the new digest and body. Original source validation still checks version. This optimistic check complements the single Actions writer and does not provide a cross-application atomic lock.

Run `python3 -B -m unittest discover` from this directory for isolated fixtures, including two-runner recovery, delayed list visibility, source mutation and conflict tests. Never put private fixtures or provider errors in public logs or artifacts.

A preflight observation can contain older native binaries with the `.raw` suffix. Before the first transfer, eligibility includes existing files whose native naming convention binds a matching provider SHA-256. Adjacent receipt files are tracked separately by ID, revision and content digest. Known quality flags are inherited only from a matching receipt. The inspection counts and observed manifest remain available, and the bound selection is checked on every resume. No format transformation is performed.
