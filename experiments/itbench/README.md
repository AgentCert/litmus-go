# ACE ITBench fault implementations

Each directory here contains the Go implementation of one ACE ITBench fault.
These faults run through the separate
[`itbench-experiment` dispatcher](../../bin/itbench-experiment/main.go), not the
standard Litmus [`experiment` dispatcher](../../bin/experiment/experiment.go).
The dispatcher is the source of truth for supported `-name` values.

For each fault, the matching directory in
[`chaos-charts/faults/itbench`](../../../chaos-charts/faults/itbench/) contains
the `fault.yaml` ChaosExperiment, `engine.yaml`, `rbac.yaml`, chart metadata,
and `ground_truth.yaml`. The `fault.yaml` selects the
`agentcert/itbench-experiment:latest` image and passes the fault name to the
dispatcher. Keep its name, image, arguments, environment variables, and RBAC
aligned with the Go implementation when changing a fault.

The ACE setup scripts prepare the runner image during deployment. To build it
directly from the monorepo root:

```sh
docker build -f litmus-go/build/Dockerfile.itbench \
  -t agentcert/itbench-experiment:latest litmus-go
```

For implementation details, start with [`pkg/itbench/common`](../../pkg/itbench/common/)
and the relevant `experiment/experiment.go` in this directory. Run the focused
Go tests from the `litmus-go` directory with:

```sh
go test ./pkg/itbench/... ./experiments/itbench/...
```
