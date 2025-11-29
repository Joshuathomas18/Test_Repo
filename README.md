# Krop.AI Telemetry Agent

A containerized telemetry agent for NVIDIA Jetson devices that routes sensor data to AWS IoT Core using a **Fast-Path (RAM)** or **Slow-Path (SQLite)** strategy based on network connectivity.

## Architecture Overview

The system implements a hybrid buffering strategy:

- **Fast-Path (Happy Path)**: When network is online, data flows directly from sensors → RAM queue → AWS IoT Core → Delete (immediate PUBACK confirmation)
- **Slow-Path (Sad Path)**: When network is offline, data is persisted to SQLite → Batch flush when network recovers

### Component Hierarchy

```
TelemetryOrchestrator (Controller)
├── SensorManager (2-second polling)
├── NetworkMonitor (connectivity checks)
└── BufferManager
    ├── RAM Queue (collections.deque)
    ├── SQLite Connection
    └── CloudPublisher (AWS IoT Core MQTT)
```

## Features

- **Hard-lock 2-second sensor polling** with no drift
- **Automatic network detection** with cached status for fast reads
- **QoS Level 1 MQTT** with PUBACK confirmation before deletion
- **SQLite WAL mode** to reduce flash wear on Jetson storage
- **Automatic retry logic** when network comes back online (background task)
- **Database size management** with 1GB limit and FIFO eviction
- **Graceful shutdown** with queue flushing and connection cleanup

## Requirements

- NVIDIA Jetson device (AGX Orin / Nano / Xavier)
- JetPack installed
- Docker with NVIDIA runtime
- AWS IoT Core certificates (device certificate, private key, CA certificate)

## Quick Start

### 1. Clone and Build

```bash
# Build Docker image
docker build -t krop-telemetry:latest .
```

### 2. Prepare Certificates

Place your AWS IoT Core certificates in the `certs/` directory:

```
certs/
├── certificate.pem.crt
├── private.pem.key
└── AmazonRootCA1.pem
```

### 3. Configure

Edit `config/config.yaml` with your device and AWS settings:

```yaml
device:
  device_id: "nvidia-jetson-001"
  customer_id: "customer-123"

aws:
  iot_endpoint: "your-endpoint.iot.us-east-1.amazonaws.com"
  cert_path: "/app/certs/certificate.pem.crt"
  key_path: "/app/certs/private.pem.key"
  ca_path: "/app/certs/AmazonRootCA1.pem"
```

### 4. Run

```bash
# Create data directory for SQLite persistence
mkdir -p data

# Run container with hardware access
docker run -it --rm --net host --runtime nvidia \
  -v /dev/i2c-1:/dev/i2c-1 \
  -v $(pwd)/data:/app/data \
  -v $(pwd)/certs:/app/certs:ro \
  -v $(pwd)/config:/app/config:ro \
  --privileged krop-telemetry:latest
```

### Using Docker Compose

```bash
# Ensure certificates are in ./certs/
# Ensure config is in ./config/config.yaml

docker-compose up
```

## Configuration

### Configuration File (`config/config.yaml`)

- **device**: Device and customer identifiers
- **aws**: AWS IoT Core endpoint and certificate paths
- **database**: SQLite database path, size limits, batch sizes
- **network**: Connectivity check intervals and ping targets
- **sensors**: Polling interval (fixed at 2.0 seconds)
- **logging**: Log level and format (JSON or standard)

## Operation

### Normal Operation (Network Online)

1. SensorManager polls sensors every 2 seconds
2. NetworkMonitor reports network status as `ONLINE`
3. BufferManager routes data through **Fast-Path**:
   - Publish to AWS IoT Core via MQTT (QoS 1)
   - Wait for PUBACK confirmation
   - Data is immediately deleted (never persisted to disk)

### Network Offline

1. NetworkMonitor detects network loss
2. BufferManager routes data through **Slow-Path**:
   - Serialize payload to JSON
   - INSERT into SQLite database
   - Commit transaction (data persisted)

### Network Recovery

1. NetworkMonitor detects network restoration (OFF → ON transition)
2. Background task triggers `flush_slow_path()`:
   - Fetches 50 records at a time (FIFO order)
   - Publishes each batch to AWS IoT Core
   - Waits for individual PUBACKs
   - Atomically deletes successfully published records
   - Continues until database is empty

## Data Format

Telemetry payload structure:

```json
{
  "deviceId": "nvidia-jetson-001",
  "timestamp": 1716300000,
  "metrics": {
    "temperature_c": 45.2,
    "gpu_load_pct": 30.5
  },
  "path_type": "fast"
}
```

The `path_type` field indicates:
- `"fast"`: Data was published via Fast-Path (RAM only)
- `"slow"`: Data was published via Slow-Path (recovered from SQLite)

## Database Management

### SQLite Schema

```sql
CREATE TABLE TELEMETRY_BUFFER (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp_utc TEXT NOT NULL,
    payload TEXT NOT NULL,
    retry_count INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### Size Limits

- **Maximum database size**: 1 GB (default)
- **Eviction policy**: When limit exceeded, deletes oldest 1,000 records (FIFO)
- **WAL mode**: Enabled to reduce flash wear on Jetson eMMC/SD card

## Troubleshooting

### Network Issues

- Check NetworkMonitor logs for connectivity check failures
- Verify AWS IoT Core endpoint is reachable: `ping your-endpoint.iot.region.amazonaws.com`
- Check certificate validity and paths in `config.yaml`

### Database Issues

- Check database size: `sqlite3 data/telemetry.db "SELECT COUNT(*) FROM TELEMETRY_BUFFER;"`
- Manual recovery: Stop agent, manually publish records, then delete from DB
- Check disk space: `df -h /app/data`

### Publish Failures

- Verify AWS IoT Core policy allows publish to topic: `krop/telemetry/{customer_id}/{device_id}/sensors`
- Check certificate permissions (should be readable by container)
- Review AWS IoT Core CloudWatch logs for rejected messages

## Development

### Project Structure

```
telemetry_agent/
├── src/
│   ├── __init__.py
│   ├── orchestrator.py          # TelemetryOrchestrator (controller)
│   ├── sensor_manager.py        # SensorManager (2s polling)
│   ├── network_monitor.py       # NetworkMonitor (connectivity)
│   ├── buffer_manager.py        # BufferManager (core routing logic)
│   ├── cloud_publisher.py       # CloudPublisher (AWS IoT MQTT)
│   └── database.py              # SQLite utilities
├── config/
│   └── config.yaml              # Configuration
├── data/                        # SQLite database (mounted)
├── certs/                       # AWS certificates (mounted)
├── Dockerfile
├── requirements.txt
├── docker-compose.yml
└── main.py                      # Entry point
```

### Testing

The agent includes mock mode when AWS IoT SDK is unavailable:

```bash
# Test without AWS credentials (uses mock publisher)
docker run -it --rm --net host \
  -v $(pwd)/data:/app/data \
  -v $(pwd)/config:/app/config:ro \
  krop-telemetry:latest
```

### Extending Sensor Support

To add real hardware sensor support, modify `src/sensor_manager.py`:

```python
def _read_sensor_data(self) -> Dict:
    # Example: I2C temperature sensor
    import smbus
    bus = smbus.SMBus(1)
    # ... read sensor data ...
    return {"temperature_c": temp, ...}
```

Ensure hardware is accessible in Docker:
- I2C: `-v /dev/i2c-1:/dev/i2c-1`
- GPIO: Requires `--privileged` flag

## License

Copyright © 2024 Krop.AI. All rights reserved.
