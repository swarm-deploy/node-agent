# Node Agent

Node Agent for Docker Swarm nodes.

## Features

- Clean unused containers and images on a schedule (configure with `NODE_AGENT_CLEANER_INTERVAL`, default `4h`; set to `0` to disable)
- Send filesystem capacity, named volume inventories and background size measurements to Node Journal
- Send container resource usage and node headroom to Node Journal
- Persist important Docker events locally and deliver them to Node Journal

On Docker Engine 28 and later (API `1.48` and later), Node Agent removes an
eligible image only when Docker reports exactly one immutable repository digest
and no mutable tags for it. The digest reference makes Docker apply its
`type=image` mount conflict checks while avoiding a tag that could move to a
different image between discovery and deletion. Dangling, tag-only, and
multiply-referenced images are skipped without disabling cleanup for other safe
candidates.

When the containerd image store also reports that same digest in `RepoTags`,
Node Agent treats it as a duplicate digest reference, not as a mutable tag.

On earlier Docker APIs, which cannot create `type=image` mounts, eligible images
continue to be removed by immutable image ID. Node Agent checks the server's
reported maximum API version on every cleanup pass; pinning the client API does
not change this decision. A failed or invalid version lookup skips image cleanup
for that pass and clears the in-memory grace-period timers.

Image cleanup starts a timer when Node Agent first observes an unused image.
Removal becomes eligible after `NODE_AGENT_CLEANER_IMAGE_UNUSED_GRACE_PERIOD`
(default `24h`). Set it to `0` to allow removal on the first observation.
Negative values are invalid. Build and pull timestamps have no effect on the
timer. The timers are kept in memory and reset on restart.

Node Agent lists all containers before and after pruning stopped containers.
An image referenced in either snapshot starts a fresh grace period when it is
next observed unused. As a defensive check, any `type=image` mount returned in
a snapshot must supply a full digest matching a local image ID; mutable tags
cannot reliably identify the mounted image. This snapshot check does not lift
the daemon API restriction above.

If pruning stopped containers fails, a mount cannot be identified, a container
was pruned before its references were observed, or a container or image listing
fails, Node Agent skips image removal for that run and clears all timers.
Container use that begins and ends between snapshots can go unobserved.

Removal always uses `Force=false` and disables parent pruning. Before API
`1.48`, Node Agent submits the immutable image ID. On API `1.48` and later, it
submits the single stable repository digest selected during discovery. A `404`
or `409` restarts the affected image's timer on its next safe unused
observation.

Docker API connection settings are read from standard Docker environment variables
(e.g. `DOCKER_HOST`, `DOCKER_TLS_VERIFY`, `DOCKER_CERT_PATH`).

## Node Journal

Set `NODE_AGENT_JOURNAL_ENDPOINT` to enable Docker event collection and delivery
to [Node Journal](https://github.com/swarm-deploy/node-journal). An empty endpoint
keeps the integration disabled. The current Node Journal API has no TLS or
authentication, so the endpoint must be reachable only through a trusted internal
network.

Node Agent stores normalized events in a local bbolt spool before sending them.
The spool contains the producer UUID, contiguous sequence, Docker event cursor,
and all events awaiting a durable acknowledgement. Mount the spool path from
persistent node-local storage: deleting it starts a new producer history and
removes any events that have not yet been delivered.

If the Swarm node ID or Docker Engine ID changes between agent starts, the
sender drains pending events with their original identity before sending events
from the new identity. Both batches share the same sequence and producer UUID.

| Environment variable | Default | Description |
| --- | --- | --- |
| `NODE_AGENT_JOURNAL_ENDPOINT` | empty | Node Journal gRPC endpoint; empty disables collection |
| `NODE_AGENT_JOURNAL_SPOOL_PATH` | `/data/journal-spool.db` | Persistent local spool file |
| `NODE_AGENT_JOURNAL_MAX_SPOOL_BYTES` | `268435456` | Maximum serialized bytes awaiting acknowledgement |
| `NODE_AGENT_JOURNAL_BATCH_SIZE` | `100` | Events per request, from 1 through 500 |
| `NODE_AGENT_JOURNAL_HEARTBEAT_INTERVAL` | `30s` | Producer heartbeat interval while idle |
| `NODE_AGENT_JOURNAL_REQUEST_TIMEOUT` | `10s` | Timeout for one gRPC request |

The collector journals selected container lifecycle and health events, network
and volume lifecycle events, selected image events, daemon reloads, Swarm
service creation, update and removal, and Swarm node connectivity and removal. It never
forwards raw Docker event payloads, arbitrary labels, or exec commands. Standard
Swarm labels are used only to populate stack, service, and task fields.

### Local boot and Docker process observations

With a local Unix Docker socket, mount the same host's `/proc` read-only and
point the existing `NODE_AGENT_METRICS_PROC_ROOT` at that mount. These
observations also work with resource metrics disabled. The journal stores a
baseline in the node-local spool at first observation. It compares observations
at startup and on Docker Events reconnect, with bounded retries if procfs or
the process identity is temporarily unavailable. Several visible `dockerd`
processes leave the process identity unknown.

A changed boot emits `procfs/local node/rebooted`. A changed Docker PID or
start time in the same boot emits `procfs/local daemon/restarted`, independently
of Docker configuration reloads and manager-observed connectivity.

For `node/rebooted`, `occurred_at` is the kernel boot time (`btime` in host
`/proc/stat`, in whole seconds). For `daemon/restarted`, it is the estimated
start of the new dockerd process, adding field 22 of `/proc/<pid>/stat` in
clock ticks divided by `CLK_TCK`. Both timestamps use UTC. Missing, invalid
or future source times fall back to detection time with a warning. A delayed
agent or delivery retry does not shift a valid source time.

Several transitions between observations can yield one confirmed change.
Missing events leave the cause of a disconnect unknown. Boot IDs, procfs
contents and command lines stay on the node.

Roll out a Node Journal version that accepts `procfs` first, then swarm-deploy
with the matching UI and tool support, then node-agent. An older receiver can
reject a batch containing the new source.

### Swarm node events

The existing Docker collector processes manager-observed node events through the
same replay, durable spool and sender pipeline as container and service events.
There is no separate node subscription, NodeList polling or persisted node snapshot.

| Docker event | Journal action | Attributes |
| --- | --- | --- |
| `node/update`, `ready` to `unknown`, `down` or `disconnected` | `disconnected` | `previous_status=ready`, `status=<new state>` |
| `node/update`, `unknown`, `down` or `disconnected` to `ready` | `connected` | `previous_status=<old state>`, `status=ready` |
| `node/remove` | `removed` | None |

Other node updates and node creation do not create connectivity records. Removal
is not interpreted as disconnection and does not synthesize a `missing` status.
The normalized envelope uses `scope=swarm`, `object_type=node`, Docker node ID in
`actor_id`, and the Docker `name` attribute in `actor_name`. Connectivity payloads
contain exactly `previous_status` and `status`, taken from `state.old/state.new`.
Raw attributes, labels and manager-local metadata are not forwarded.

Each record retains its own Docker timestamp, including when a disconnect and
recovery are replayed together after a spool overflow or restart. Events outside
Docker's retained history cannot be reconstructed; existing gap/overflow reporting
continues to apply. No current snapshot is presented as historical evidence.

Node source IDs hash length-prefixed `source`, `scope`, `object_type`, normalized
`action` and `actor_id`. Connectivity IDs additionally include the source timestamp
as decimal Unix nanoseconds, `previous_status`, and `status`, in that order. Names,
object versions and unrelated attributes do not affect identity. Removal IDs omit
the timestamp because a Docker node ID is removed only once. The existing full
Docker fingerprint still handles local replay and checkpointing.

Node Journal attributes node records to the affected node in `Event.node_id`, so
node filters find both disconnects and recoveries. `producer_id` and `GetProducer`
identify the observing manager. Deploy a Node Journal version supporting this
contract (node-journal PR #9) before upgrading agents.

### Swarm service events

Deploy a Node Journal server supporting the `v0.2.1` ingestion contract before
upgrading agents that send service events. Each manager spools its own
observations of `service/create`, `service/update` and `service/remove` with
`scope=swarm`. The Docker service ID becomes `actor_id`, and the Docker
`name` attribute supplies both `actor_name` and `service_name`.

Only updates carry diff attributes. Each valid old or new value is optional.

| Docker keys | Journal keys | Accepted values |
| --- | --- | --- |
| `image.old`, `image.new` | `image_old`, `image_new` | Nonempty UTF-8 image references up to 4096 bytes |
| `replicas.old`, `replicas.new` | `replicas_old`, `replicas_new` | Nonnegative decimal integers in the uint64 range |
| `updatestate.old`, `updatestate.new` | `update_state_old`, `update_state_new` | `updating`, `paused`, `completed`, `rollback_started`, `rollback_paused`, `rollback_completed` |

Every newly collected Docker event carries a lowercase hex SHA-256
`source_event_id`. For **service/remove**, the hash inputs in order are
`source` (`docker_events`), `scope`, `object_type`, `action` and the Docker
service ID. Each UTF-8 string is prefixed by its byte length as an eight-byte
big-endian integer. Managers observing different timestamps or attributes for
the same removal produce the same ID. Recreating a service gives it a new Docker ID.

**Service/create, service/update and non-node Docker events** use the existing
Docker fingerprint. It covers type, action, actor ID, scope, both Docker time
fields, and every actor attribute ordered by key. Each manager assigns its own
producer sequence. Node Journal stores the first record for a source ID, counts
later deliveries as deduplicated and acknowledges each producer's sequence.
Retention releases the ID with the journal row. The local spool still uses the
full Docker fingerprint for replay and checkpointing, including for removals.

Collection uses one Docker subscription for retained history and live events.
On initial startup, collection includes Docker's currently retained events.
After a restart or stream failure, the agent replays the retained history and
recognizes duplicates using a durable, bounded fingerprint cache. Events with
older timestamps are retained, including after clock corrections. If a new event
arrives before the saved checkpoint is found in the replay, the agent records
`collector/gap_detected`: continuity cannot be proven, including after a Docker
restart. Docker only retains its latest 256 events, so older missing events
cannot be recovered.

Batches respect Node Journal's default 2 MiB request limit, including protobuf
encoding and producer metadata. If the server returns `ResourceExhausted`, the
agent reduces multi-event batches and retries with backoff; rejected events stay
in the spool. If the local spool reaches its configured limit, collection pauses
until delivery frees space and records `collector/spool_overflow` before resuming.

## Container metrics and node headroom

Set `NODE_AGENT_METRICS_ENABLED=true` and configure `NODE_AGENT_JOURNAL_ENDPOINT`
to send resource metrics under the same Swarm node ID as Docker events. This
requires Linux cgroups v2 and Node Journal with the v0.2.0 metrics API.
The agent reads CPU, memory, and OOM counters directly from cgroups. Docker
supplies container names and Swarm or Compose labels through a running-container
list, lifecycle events, and a reconciliation every five minutes.

| Environment variable | Default | Description |
| --- | --- | --- |
| `NODE_AGENT_METRICS_ENABLED` | `false` | Enable resource collection and delivery |
| `NODE_AGENT_METRICS_INTERVAL` | `15s` | Time between measurements |
| `NODE_AGENT_METRICS_CGROUP_ROOT` | `/sys/fs/cgroup` | Host cgroup v2 mount |
| `NODE_AGENT_METRICS_PROC_ROOT` | `/proc` | Host procfs mount |
| `NODE_AGENT_METRICS_BUFFER_SIZE` | `40` | Maximum pending batches in memory |
| `NODE_AGENT_METRICS_PUSH_TIMEOUT` | `5s` | Deadline for each regular push |

The first reading establishes a CPU baseline. Each batch carries the collection
time for both container samples and node headroom. Delivery adds jitter of up to
the smaller of three seconds and one quarter of the collection interval after
idle periods and before retries. Queued batches drain in order without additional
jitter between them. A full buffer evicts the oldest batch. If Node Journal rejects
a batch as invalid or its five-minute bucket has already closed, the agent logs the rejection and continues with the
next batch. On shutdown the agent attempts one final push of the newest
pending batch with a three-second deadline.

## Storage

Set `NODE_AGENT_STORAGE_ENABLED=true` to send two independent snapshots to
Node Journal with the Storage ingest API. This requires `NODE_AGENT_JOURNAL_ENDPOINT`
and a local Docker Unix socket on the same host as the observed paths. Storage
can run independently of CPU and memory collection.

| Environment variable | Default | Description |
| --- | --- | --- |
| `NODE_AGENT_STORAGE_ENABLED` | `false` | Enable filesystem and volume observations |
| `NODE_AGENT_STORAGE_HOST_ROOT` | `/host/root` | Read-only bind mount of the host root |
| `NODE_AGENT_STORAGE_INTERVAL` | `2m` | Snapshot interval from `1m` to `5m` |
| `NODE_AGENT_STORAGE_ACTIVE_SCAN_INTERVAL` | `20m` | Size scan interval for volumes mounted by a running container |
| `NODE_AGENT_STORAGE_INACTIVE_SCAN_INTERVAL` | `8h` | Size scan interval for unused volumes and volumes mounted only by stopped containers |
| `NODE_AGENT_METRICS_PROC_ROOT` | `/proc` | Host procfs containing `1/mountinfo` |

Mount `/proc:/host/proc:ro` and `/:/host/root:ro,rslave` as shown below. The
root bind must include the host filesystems and Docker's volume directory,
including a custom data-root. Use a Linux host with `openat2` and recursive
read-only bind support. The host root bind exposes host data to the agent.
Enable it only on trusted nodes.

The `ro` flag applies to the initial bind tree. With `rslave`, new host
submounts can propagate into the container as writable, including Docker
overlay and network namespace mounts. Verify in the agent's
`/proc/self/mountinfo` that the mount covering each observed filesystem
and volume path is read-only. The agent checks both mount tables and
requires read-only access to each observed path. A failed filesystem check
prevents that snapshot. Unverified volumes remain in the inventory without
a filesystem binding or a scan. The scanner skips nested mounts, including
same-device bind mounts, regardless of their write permissions.

The filesystem report covers ext2, ext3, ext4, XFS, Btrfs, ZFS and F2FS. It
counts a device once, using the host's mount and superblock flags for read-only
status. The volume inventory includes named local volumes without driver
options and all their container destinations, including stopped containers.
An unused volume has no container attachments on that node. A service scaled
to zero can still reference it.

One background worker starts after 2–5 minutes and measures allocated blocks
and unique inodes. It skips nested mounts and does not follow symlinks.
Set either scan interval to a positive Go duration such as `10m` or `1h30m`.
The worker selects the interval from the latest inventory and counts it from
the end of the last scan. New sizes appear in the next inventory snapshot.

Scans have a 45-second budget, subject to blocking filesystem calls. After a
timeout the worker uses a 3-hour retry interval. In all cases it waits at
least 60 times the previous scan duration before rescanning the same volume.
Size measurements require a verified local path and a valid Docker creation
time. The cache resets on restart. A failed inventory leaves the previous
complete snapshot in the journal. A failed scan reports its status without
a partial size.

## Run

Set `NODE_AGENT_VERSION` to an image tag that includes resource collection.

```yaml
services:
  node-agent:
    image: swarmdeployorg/node-agent:${NODE_AGENT_VERSION}
    environment:
      DOCKER_HOST: "unix:///var/run/docker.sock"
      NODE_AGENT_JOURNAL_ENDPOINT: "node-journal:9090"
      NODE_AGENT_JOURNAL_SPOOL_PATH: "/data/journal-spool.db"
      NODE_AGENT_METRICS_ENABLED: "true"
      NODE_AGENT_METRICS_INTERVAL: "15s"
      NODE_AGENT_METRICS_CGROUP_ROOT: "/host/cgroup"
      NODE_AGENT_METRICS_PROC_ROOT: "/host/proc"
      NODE_AGENT_STORAGE_ENABLED: "true"
      NODE_AGENT_STORAGE_HOST_ROOT: "/host/root"
      NODE_AGENT_STORAGE_INTERVAL: "2m"
      NODE_AGENT_STORAGE_ACTIVE_SCAN_INTERVAL: "20m"
      NODE_AGENT_STORAGE_INACTIVE_SCAN_INTERVAL: "8h"
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock:ro
      - /var/lib/swarm-deploy/node-agent:/data
      - /sys/fs/cgroup:/host/cgroup:ro
      - /proc:/host/proc:ro
      - /:/host/root:ro,rslave
    restart: unless-stopped
    deploy:
      mode: global
      labels:
        - prometheus.port=9000
    networks:
      - node-journal

networks:
  node-journal:
    external: true
```
