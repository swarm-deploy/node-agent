# Node Agent

Node Agent for Docker Swarm nodes.

## Features

- Clean unused containers and images on a schedule (configure with `NODE_AGENT_CLEANER_INTERVAL`, default `4h`; set to `0` to disable)
- Collect volume usage metrics

Image cleanup waits for an image to remain continuously unused for
`NODE_AGENT_CLEANER_IMAGE_UNUSED_GRACE_PERIOD` (default `24h`). The grace period
starts when Node Agent first observes the image as unused; it is not based on
when the image was created, pulled, or loaded. Tracking is kept only in memory,
so restarting Node Agent resets the grace period for all images. Failure to list
containers or images also resets all timers; the next successful discovery starts
a new grace period. Set the grace period to `0` to allow removal on first
observation. Negative values are invalid.

Images are removed only by their immutable ID, without forcing deletion or
pruning parent images. If Docker rejects removal, for example because the image
has multiple tags or repository references, Node Agent leaves it in place and
continues with other candidates. It never falls back to removing individual tags.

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
