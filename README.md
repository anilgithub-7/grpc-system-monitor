# gRPC system monitor

A client subscribes over gRPC and receives live CPU and memory readings from a
remote machine until it disconnects.

The point of the project is the **streaming** RPC: `StreamMetrics` is a
server-side stream, so one request yields an open-ended series of updates rather
than a reply per poll. Polling a unary endpoint every second would mean a new
connection, handshake and request each time; a stream pays that cost once.

## The service

```protobuf
service MonitorService {
  rpc Ping (PingRequest) returns (PingResponse);
  rpc StreamMetrics (MetricRequest) returns (stream MetricUpdate);
}

message MetricUpdate {
  float cpu_percent = 1;
  float memory_percent = 2;
  int64 timestamp = 3;
}
```

`Ping` is unary, for liveness. `StreamMetrics` takes an interval and streams
`MetricUpdate` until the client cancels.

## Running it

```bash
pip install -r requirements.txt

# generate the Python stubs from the .proto
python -m grpc_tools.protoc -I./protos \
  --python_out=./generated --grpc_python_out=./generated ./protos/service.proto

python server/main.py     # listens on :50051
python client/main.py     # in another terminal
```

```
Unary Response: Pong from worker-01
Streaming live hardware metrics (Press Ctrl+C to stop)...
[19:52:34] CPU:  32.7% | RAM:  96.2%
[19:52:35] CPU:  38.3% | RAM:  94.6%
[19:52:36] CPU:  58.8% | RAM:  93.7%
```

## Design notes

**The stream ends when the client leaves, not after a fixed count.** The loop is
`while context.is_active()`, which goes false when the peer cancels or
disconnects. That is what makes this a subscription rather than a batch.

**`psutil.cpu_percent(interval=None)` is deliberate.** Passing an interval would
block the handler for that long to measure a fresh window. With `None` each call
reports load since the previous call, so consecutive samples describe the gap
between them and the handler never blocks.

**The interval is clamped to 0.5s minimum.** A client requesting `0` would spin
the CPU it is meant to be measuring.

## Possible extensions

- Bidirectional streaming, so a client can change the interval mid-stream.
- More vitals: disk, network throughput, battery.
- Several servers reporting to one client.
- TLS; the port is currently insecure, which is fine on localhost and not
  anywhere else.
