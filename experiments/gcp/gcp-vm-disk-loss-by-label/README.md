# GCP VM Disk Loss by Label

This experiment selects Compute Engine persistent disks by
`DISK_VOLUME_LABEL`, detaches them from their VM instances for the configured
chaos duration, and reattaches them. Use `GCP_PROJECT_ID` and `ZONES` to
identify the project and zone. The `DISK_AFFECTED_PERC` setting controls how
many matched disks are selected.

The runner entry point is
[`gcp-vm-disk-loss-by-label.go`](experiment/gcp-vm-disk-loss-by-label.go).
See the shared [environment parser](../../../pkg/gcp/gcp-vm-disk-loss/environment/environment.go)
for the complete set of supported environment variables.
