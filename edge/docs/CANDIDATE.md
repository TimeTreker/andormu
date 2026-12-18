# Andormu Edge Linux CPU Mock candidate

This package contains a host-validation binary, Python service supervisor and four autodrive configuration files. It uses Mock payloads throughout. The package cannot control a vehicle and has no production approval.

Use Linux x86-64 with a compatible C++ runtime, yaml-cpp 0.8 shared library and Python 3.8 or later. The package does not include system libraries. Verify the archive against a SHA-256 obtained independently from a trusted builder. Only use private staging directories. Run these commands from the staged root.

```sh
app=applications/autodrive
bin/edge_dag --service-probe
bin/edge_dag check "$app/dag.yaml" "$app/deployment.yaml"
bin/edge_dag diagram "$app/dag.yaml" "$app/deployment.yaml"
bin/edge_dag run "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 3
bin/edge_dag deploy "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" "$app/processes.yaml" --windows 3
bin/edge_dag stream "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" "$app/processes.yaml" --windows 8
```

Both run and stream use a steady clock. Omit the window count for graceful stop at a window boundary on SIGINT or SIGTERM. The deploy command runs a bounded plan. The stream command keeps its worker processes and rotates shared slots after each drain. A timing or completion failure returns code 3. Preserve the result and investigate missed slots, input loss or overruns. The supervisor supports a fresh stateless Mock launch after worker or Master loss. Use a new private state path per run and keep previous records.

Use the matching supervisor and binary. The service probe checks dynamic loading and the service protocol before a new state directory is created. A finite service timing failure with timing events includes a sample selected in domain and task order. Keep the logs for diagnosis.

Stop active tests before switching versions. Use the source tree's release tool with the previous trusted archive and its original digest to roll back. Check the staged configuration and start a fresh session. Switching the deployment symlink does not replace a running process.
