# Node Agent

Node Agent for Docker Swarm nodes.

## Features

- Clean unused containers and images on a schedule (configure with `NODE_AGENT_CLEANER_INTERVAL`, default `4h`; set to `0` to disable)
- Collect volume usage metrics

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

## Run

```yaml
services:
  node-agent:
    image: swarmdeployorg/node-agent:0.1.0
    environment:
      DOCKER_HOST: "unix:///var/run/docker.sock"
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock:ro
    restart: unless-stopped
    deploy:
      mode: global
      labels:
        - prometheus.port=9000
```
