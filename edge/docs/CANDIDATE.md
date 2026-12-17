# Andormu Edge Linux CPU Mock candidate

This package contains a host-validation binary, Python service supervisor and four autodrive configuration files. It uses Mock payloads throughout. The package cannot control a vehicle and has no production approval.

Use Linux x86-64 with a compatible C++ runtime, yaml-cpp 0.8 shared library and Python 3.8 or later. The package does not include system libraries. Verify the archive against a SHA-256 obtained independently from a trusted builder. Only use private staging directories. Run these commands from the staged root.

```sh
app=applications/autodrive
bin/edge_dag check "$app/dag.yaml" "$app/deployment.yaml"
bin/edge_dag diagram "$app/dag.yaml" "$app/deployment.yaml"
bin/edge_dag run "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 3
bin/edge_dag deploy "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" "$app/processes.yaml" --windows 3
```

The continuous command uses a steady clock. Omit the window count for graceful stop at a window boundary on SIGINT or SIGTERM. The distributed command runs a bounded plan. A timing or completion failure returns code 3. Preserve the result and investigate missed slots, input loss or overruns. The supervisor supports a fresh stateless Mock launch after worker or Master loss. Use a new private state path per run and keep previous records.

Stop active tests before switching versions. Use the source tree's release tool with the previous trusted archive and its original digest to roll back. Check the staged configuration and start a fresh session. Switching the deployment symlink does not replace a running process.
