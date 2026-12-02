# GCP VM Instance Stop by Label

This experiment selects Compute Engine VM instances by `INSTANCE_LABEL`, stops
them for the configured chaos duration, and starts them again. Use
`GCP_PROJECT_ID` and `ZONES` to identify the project and zone. The
`INSTANCE_AFFECTED_PERC` setting controls how many matched instances are
selected.

The runner entry point is
[`gcp-vm-instance-stop-by-label.go`](experiment/gcp-vm-instance-stop-by-label.go).
See the shared [environment parser](../../../pkg/gcp/gcp-vm-instance-stop/environment/environment.go)
for the complete set of supported environment variables.
