# Release notes

## Unreleased

- Added optional Storage reporting to Node Journal for filesystem capacity,
  named local volumes, container attachments and background size measurements.
  Enable `NODE_AGENT_STORAGE_ENABLED=true` with a local Docker Unix socket,
  a journal endpoint, host procfs and a recursive read-only host root bind.
  See [Storage](README.md#storage) for the deployment settings.
- Removed `swarm_deploy_node_agent_volume_usage_megabytes`. Check dashboards
  and alerts that use this series before upgrading. With Storage disabled,
  volume sizes are no longer collected. Scraping `/metrics` no longer requests
  Docker disk usage. Cleaner and journal metrics remain available.
