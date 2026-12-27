# Release notes

## Unreleased

- Set `NODE_AGENT_STORAGE_ACTIVE_SCAN_INTERVAL` and
  `NODE_AGENT_STORAGE_INACTIVE_SCAN_INTERVAL` independently to control volume
  size scans. The defaults remain `20m` and `8h`.

## v0.3.0

- Added optional Storage reporting to Node Journal for filesystem capacity,
  named local volumes, container attachments and background size measurements.
  Enable `NODE_AGENT_STORAGE_ENABLED=true` with a local Docker Unix socket,
  a journal endpoint, host procfs and a recursive read-only host root bind.
  See [Storage](README.md#storage) for the deployment settings.
- Removed `swarm_deploy_node_agent_volume_usage_megabytes`. Check dashboards
  and alerts that use this series before upgrading. With Storage disabled,
  volume sizes are no longer collected. Scraping `/metrics` no longer requests
  Docker disk usage. Cleaner and journal metrics remain available.
