#!/usr/bin/env python3
"""Kernel launcher script that creates connection file and starts IPython kernel."""

import json
import os
import sys

# Fixed ports for ZMQ sockets (must match EXPOSE in Dockerfile)
CONNECTION_INFO = {
    "shell_port": 5555,
    "iopub_port": 5556,
    "stdin_port": 5557,
    "control_port": 5558,
    "hb_port": 5559,
    "ip": "0.0.0.0",  # Listen on all interfaces
    "transport": "tcp",
    "signature_scheme": "hmac-sha256",
    "key": "",  # Empty key = no authentication (for simplicity)
    "kernel_name": "python3",
}

# Write connection file
CONNECTION_FILE = "/tmp/kernel.json"
with open(CONNECTION_FILE, "w") as f:
    json.dump(CONNECTION_INFO, f)

print(f"Connection file written to {CONNECTION_FILE}", file=sys.stderr)
print(f"Connection info: {CONNECTION_INFO}", file=sys.stderr)

# Start the kernel
from ipykernel.kernelapp import IPKernelApp

app = IPKernelApp.instance()
app.connection_file = CONNECTION_FILE
app.initialize([])
print("Kernel starting...", file=sys.stderr)
app.start()
