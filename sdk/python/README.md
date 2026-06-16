# Zenith Client — Python SDK

Python SDK for [Zenith Grid OS](https://github.com/chavooosss/zenith).

## Install

```bash
pip install zenith-client
# or from source:
cd sdk/python && pip install -e .
```

## Quick Start

```python
from zenith_client import ZenithClient

client = ZenithClient("http://localhost:9081", token="your-jwt-token")

# Run a task
result = client.run("ping", "8.8.8.8")
print(result)

# KV store
client.kv_put("name", "Velican")
print(client.kv_get("name"))  # "Velican"

# File upload
client.file_upload("data.csv", open("data.csv", "rb").read())
```

## API Reference

### Tasks
```python
client.functions()                    # List available functions
client.run("sha256", "hello")         # Run and wait for result
client.submit("sleep", "5")           # Submit async (returns task_id)
client.get_task(task_id)              # Check task status
```

### KV Store
```python
client.kv_put("key", "value")        # Write
client.kv_get("key")                  # Read (returns None if missing)
client.kv_delete("key")              # Delete
client.kv_list(prefix="config/")     # List by prefix
```

### Files
```python
client.file_upload("path", data)     # Upload file
client.file_get("path")              # Get metadata
client.file_delete("path")           # Delete file
client.file_list(prefix="photos/")   # List files
```

### Cluster
```python
client.health()                       # Node health
client.status()                       # Detailed status
client.cluster()                      # All nodes
client.is_healthy()                   # Quick health check (bool)
```

### Shortcuts
```python
client.ping("8.8.8.8")              # Ping
client.echo("hello")                 # Echo
client.sha256("data")                # SHA-256 hash
client.calc("2+3*4")                 # Calculator
client.sysinfo()                     # System info
```

## Zero Dependencies

This SDK uses only Python standard library (`urllib`, `json`).
No `requests`, no `httpx`, no external packages needed.

## License

Apache 2.0