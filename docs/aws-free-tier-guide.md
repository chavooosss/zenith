# Zenith Grid OS — AWS Free Tier Deployment Guide

Deploy a 3-node Zenith cluster on AWS using EC2 Free Tier instances.

## Prerequisites

- AWS account with Free Tier eligibility
- SSH key pair created in AWS Console
- Basic familiarity with EC2

## Architecture

```
┌─────────────────────────────────────┐
│            VPC (10.0.0.0/16)        │
│                                     │
│  ┌───────────┐ ┌───────────┐        │
│  │  Node 1   │ │  Node 2   │        │
│  │ t2.micro  │ │ t2.micro  │        │
│  │ Leader    │ │ Follower  │        │
│  └───────────┘ └───────────┘        │
│       ┌───────────┐                 │
│       │  Node 3   │                 │
│       │ t2.micro  │                 │
│       │ Follower  │                 │
│       └───────────┘                 │
└─────────────────────────────────────┘
```

## Step 1: Launch EC2 Instances

Launch 3 × **t2.micro** instances (Free Tier eligible):

- **AMI**: Debian 12 (Bookworm) or Ubuntu 24.04
- **Instance type**: t2.micro (1 vCPU, 1GB RAM)
- **Storage**: 8GB gp3 (Free Tier: up to 30GB)
- **Security Group**: Allow ports 7000 (TCP), 5005 (UDP), 8080 (TCP), 22 (SSH)

### Security Group Rules

| Type    | Port  | Source        | Purpose            |
|---------|-------|---------------|---------------------|
| SSH     | 22    | Your IP       | Management          |
| TCP     | 7000  | 10.0.0.0/16   | Raft + peer comm    |
| UDP     | 5005  | 10.0.0.0/16   | Peer discovery      |
| TCP     | 8080  | 0.0.0.0/0     | REST API + Dashboard|

## Step 2: Install Zenith on Each Node

SSH into each instance and run:

```bash
# Install Rust
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source ~/.cargo/env

# Clone and build
git clone https://github.com/chavooosss/zenith.git
cd zenith
cargo build --release -p zenith-node

# Binary is at target/release/zenith-node
sudo cp target/release/zenith-node /usr/local/bin/
```

## Step 3: Configure Nodes

Create config on each node. Replace IPs with your EC2 private IPs.

### Node 1 (`/etc/zenith/node.toml`)
```toml
jwt_secret = "your-secret-key-at-least-32-characters-long"
node_name = "zenith-aws-1"
api_port = 8080
comm_port = 7000
discovery_port = 5005
bind_addr = "0.0.0.0"
drain_timeout_ms = 5000
seed_peers = ["10.0.1.11:7000", "10.0.1.12:7000"]

[tls]
mode = "dev"
```

### Node 2 & 3
Same config, different `node_name`. All nodes share the same `seed_peers`.

## Step 4: Run as systemd Service

Create `/etc/systemd/system/zenith.service`:

```ini
[Unit]
Description=Zenith Grid OS Node
After=network.target

[Service]
Type=simple
User=zenith
ExecStart=/usr/local/bin/zenith-node --config /etc/zenith/node.toml
Restart=on-failure
RestartSec=5
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
```

```bash
# Create user
sudo useradd -r -s /bin/false zenith
sudo mkdir -p /var/lib/zenith/{chunks,raft-state}
sudo chown -R zenith:zenith /var/lib/zenith

# Enable and start
sudo systemctl daemon-reload
sudo systemctl enable zenith
sudo systemctl start zenith

# Check logs
journalctl -u zenith -f
```

## Step 5: Verify Cluster

```bash
# Get JWT token from logs
TOKEN=$(journalctl -u zenith | grep "token=" | awk -F'token=' '{print $2}' | awk '{print $1}' | head -1)

# Health check
curl -k https://localhost:8080/health

# Cluster status
curl -k -H "Authorization: Bearer $TOKEN" https://localhost:8080/v1/cluster

# Open dashboard
# https://<public-ip>:8080/dashboard
```

## Step 6: Smoke Test

```bash
# List functions
curl -k -H "Authorization: Bearer $TOKEN" https://localhost:8080/v1/functions

# Run a task
curl -k -X POST https://localhost:8080/v1/tasks \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"command":"ping","input":"8.8.8.8"}'

# KV store
curl -k -X PUT https://localhost:8080/v1/kv/hello \
  -H "Authorization: Bearer $TOKEN" \
  -d 'world'

curl -k -H "Authorization: Bearer $TOKEN" https://localhost:8080/v1/kv/hello
```

## Cost Estimate

| Resource     | Free Tier       | Monthly Cost |
|-------------|-----------------|--------------|
| 3× t2.micro | 750 hrs/month   | $0           |
| 24GB gp3    | 30GB included   | $0           |
| Data transfer| 100GB/month    | $0           |
| **Total**   |                 | **$0/month** |

*Free Tier covers the first 12 months. After that, ~$25/month for 3× t2.micro.*

## Tips

- Use **spot instances** for 60-90% savings after Free Tier expires
- Enable **CloudWatch** alarms for CPU/memory monitoring
- Set up **ALB** (Application Load Balancer) for production traffic
- Use **EFS** for shared storage across nodes