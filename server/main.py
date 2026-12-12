import argparse
import heapq
import os
import socket
import sys
import time
from concurrent import futures

import grpc
import psutil

sys.path.append("./generated")
import service_pb2
import service_pb2_grpc

HOSTNAME = socket.gethostname()
DISK_PATH = os.environ.get("SystemDrive", "C:") + "\\" if os.name == "nt" else "/"


def local_ip():
    # Picks the LAN IP the OS would use to reach the internet; no packet is actually sent.
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"


CPU_COUNT = psutil.cpu_count() or 1
SKIP_NAMES = {"System Idle Process", "Idle"}


def prime_process_cpu():
    # psutil measures per-process CPU as the delta between two calls; this is the first call.
    for proc in psutil.process_iter():
        try:
            proc.cpu_percent(None)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass


def top_processes(n):
    rows = []
    for proc in psutil.process_iter(["pid", "name", "memory_info"]):
        try:
            name = proc.info["name"] or "?"
            if name in SKIP_NAMES:
                continue
            cpu = proc.cpu_percent(None) / CPU_COUNT  # normalise to 0-100% of the whole machine
            mem = proc.info["memory_info"].rss / 1024 ** 2 if proc.info["memory_info"] else 0.0
            rows.append(service_pb2.ProcessInfo(pid=proc.info["pid"], name=name, cpu_percent=cpu, memory_mb=mem))
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    # Rank by CPU first, then RAM, and keep the top n (heap-based partial sort).
    return heapq.nlargest(n, rows, key=lambda r: (r.cpu_percent, r.memory_mb))


def battery_info():
    battery = psutil.sensors_battery() if hasattr(psutil, "sensors_battery") else None
    if battery is None:
        return -1.0, True
    return float(battery.percent), bool(battery.power_plugged)


class MonitorServicer(service_pb2_grpc.MonitorServiceServicer):
    def Ping(self, request, context):
        return service_pb2.PingResponse(status=f"Pong from {request.client_id}", hostname=HOSTNAME)

    def StreamMetrics(self, request, context):
        interval = max(1, request.interval_seconds)
        print(f"Client {context.peer()} connected to live telemetry stream.")
        last_net = psutil.net_io_counters()
        last_time = time.monotonic()

        top_n = max(0, min(request.top_n, 50))
        while context.is_active():
            if top_n:
                prime_process_cpu()
            # Blocks for `interval` seconds and returns the average CPU load over it.
            cpu = psutil.cpu_percent(interval=interval)
            memory = psutil.virtual_memory().percent
            disk = psutil.disk_usage(DISK_PATH)

            # Network speed = byte-counter difference / elapsed time.
            now_net = psutil.net_io_counters()
            now_time = time.monotonic()
            elapsed = max(now_time - last_time, 1e-6)
            up_kbps = (now_net.bytes_sent - last_net.bytes_sent) / 1024 / elapsed
            down_kbps = (now_net.bytes_recv - last_net.bytes_recv) / 1024 / elapsed
            last_net, last_time = now_net, now_time

            battery_pct, plugged = battery_info()

            yield service_pb2.MetricUpdate(
                cpu_percent=cpu,
                memory_percent=memory,
                timestamp=int(time.time()),
                disk_percent=disk.percent,
                disk_free_gb=disk.free / 1024 ** 3,
                net_upload_kbps=up_kbps,
                net_download_kbps=down_kbps,
                battery_percent=battery_pct,
                battery_plugged=plugged,
                hostname=HOSTNAME,
                top_processes=top_processes(top_n) if top_n else [],
            )
        print(f"Client {context.peer()} disconnected from stream.")


def serve(port):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    service_pb2_grpc.add_MonitorServiceServicer_to_server(MonitorServicer(), server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    print(f"Live Telemetry gRPC Server ({HOSTNAME}) running on port {port}...")
    print(f"Give this address to the person watching:  {local_ip()}:{port}")
    print("Shared: CPU, RAM, disk, network, battery and the names of the busiest running programs.")
    print("Keep this window open. Close it to stop sharing.")
    server.wait_for_termination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="System telemetry gRPC server")
    parser.add_argument("--port", type=int, default=50051)
    serve(parser.parse_args().port)
