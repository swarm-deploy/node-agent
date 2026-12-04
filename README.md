# Node Agent

Node Agent for Docker Swarm nodes.

## Features

- Clean unused containers and images on a schedule (configure with `NODE_AGENT_CLEANER_INTERVAL`, default `4h`; set to `0` to disable)
- Collect volume usage metrics
- Persist important Docker events locally and deliver them to Node Journal

Image cleanup is enabled only when the daemon reports a maximum API version
from `1.25` through `1.47`. On Docker Engine 28 and later (API `1.48` and later),
Node Agent skips all image cleanup, clears its image timers, and reports an
error. Container cleanup continues normally.

This restriction prevents a race with `type=image` mounts: Docker can accept
removal by immutable ID even when a container created after discovery mounts
that image. `Force=false` and additional container snapshots do not prevent
this race. The restriction applies even when no image mounts are currently
listed. Newer API versions are not automatically trusted; image cleanup can
be enabled for them only after daemon-side protection has been verified.

Node Agent checks the server's reported API version on every cleanup pass.
Pinning the client's API version does not bypass this check. A failed version
lookup or an unrecognized version also skips image cleanup and clears timers.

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

Each removal request uses the immutable image ID with force and parent pruning
disabled. Docker can reject removal of an image with multiple tags. Node Agent
leaves those tags in place and continues with the other candidates. A `404` or
`409` restarts the affected image's timer on its next unused observation.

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

| Environment variable | Default | Description |
| --- | --- | --- |
| `NODE_AGENT_JOURNAL_ENDPOINT` | empty | Node Journal gRPC endpoint; empty disables collection |
| `NODE_AGENT_JOURNAL_SPOOL_PATH` | `/data/journal-spool.db` | Persistent local spool file |
| `NODE_AGENT_JOURNAL_MAX_SPOOL_BYTES` | `268435456` | Maximum serialized bytes awaiting acknowledgement |
| `NODE_AGENT_JOURNAL_BATCH_SIZE` | `100` | Events per request, from 1 through 500 |
| `NODE_AGENT_JOURNAL_HEARTBEAT_INTERVAL` | `30s` | Producer heartbeat interval while idle |
| `NODE_AGENT_JOURNAL_REQUEST_TIMEOUT` | `10s` | Timeout for one gRPC request |

The collector journals selected container lifecycle and health events, network
and volume lifecycle events, selected image events, and daemon reloads. It never
forwards raw Docker event payloads, arbitrary labels, or exec commands. Standard
Swarm labels are used only to populate stack, service, and task fields.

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

## Run

```yaml
services:
  node-agent:
    image: swarmdeployorg/node-agent:0.1.0
    environment:
      DOCKER_HOST: "unix:///var/run/docker.sock"
      NODE_AGENT_JOURNAL_ENDPOINT: "node-journal:9090"
      NODE_AGENT_JOURNAL_SPOOL_PATH: "/data/journal-spool.db"
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock:ro
      - /var/lib/swarm-deploy/node-agent:/data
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
