import argparse
import logging
import sys
import threading
import time
from collections import deque
from datetime import datetime

import grpc

sys.path.append("./generated")
import service_pb2
import service_pb2_grpc

try:  # Optional: real desktop pop-ups (pip install plyer)
    from plyer import notification
except ImportError:
    notification = None

print_lock = threading.Lock()
log = logging.getLogger("telemetry")


def setup_logging(path):
    log.setLevel(logging.INFO)
    handler = logging.FileHandler(path, encoding="utf-8")
    handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
    log.addHandler(handler)


def notify(title, message):
    if notification is not None:
        try:
            notification.notify(title=title, message=message, timeout=5)
            return
        except Exception:
            pass
    print("\a", end="", flush=True)  # fallback: terminal bell


class SpikeDetector:
    """Alerts when the moving average over `window` samples crosses a threshold.

    Debounced: after firing, the average must drop 5 points below the threshold
    (hysteresis) before it can fire again, and at most once per `cooldown` seconds.
    """

    def __init__(self, threshold, window=5, cooldown=60):
        self.threshold = threshold
        self.samples = deque(maxlen=window)  
        self.cooldown = cooldown
        self.active = False
        self.last_alert = 0.0

    def update(self, value):
        self.samples.append(value)
        if len(self.samples) < self.samples.maxlen:
            return None
        avg = sum(self.samples) / len(self.samples)
        if avg >= self.threshold:
            if not self.active and time.time() - self.last_alert >= self.cooldown:
                self.active = True
                self.last_alert = time.time()
                return avg
        elif avg < self.threshold - 5:
            self.active = False
        return None


def monitor(target, args, stop):
    detectors = {"CPU": SpikeDetector(args.cpu_threshold, args.window, args.cooldown),
                 "RAM": SpikeDetector(args.ram_threshold, args.window, args.cooldown)}
    backoff = 1
    while not stop.is_set():
        try:
            with grpc.insecure_channel(target) as channel:
                stub = service_pb2_grpc.MonitorServiceStub(channel)
                pong = stub.Ping(service_pb2.PingRequest(client_id=args.client_id), timeout=5)
                name = pong.hostname or target
                with print_lock:
                    print(f"[{target}] {pong.status} ({name})")
                log.info("Connected to %s (%s)", target, name)
                backoff = 1

                stream = stub.StreamMetrics(service_pb2.MetricRequest(interval_seconds=args.interval, top_n=args.top))
                for u in stream:
                    if stop.is_set():
                        stream.cancel()
                        break
                    show(target, u)
                    for metric, value in (("CPU", u.cpu_percent), ("RAM", u.memory_percent)):
                        avg = detectors[metric].update(value)
                        if avg is not None:
                            msg = f"{u.hostname or target}: {metric} spike, avg {avg:.1f}% over last {args.window} samples"
                            log.warning(msg)
                            notify("Resource spike", msg)
                            with print_lock:
                                print(f"  !! ALERT {msg}")
                    if 0 <= u.battery_percent < args.battery_low and not u.battery_plugged:
                        log.warning("%s: battery low (%.0f%%)", target, u.battery_percent)
        except grpc.RpcError as e:
            if stop.is_set():
                break
            with print_lock:
                print(f"[{target}] connection lost: {e.code().name}. Retrying in {backoff}s...")
            log.error("%s connection error: %s", target, e.code().name)
            stop.wait(backoff)
            backoff = min(backoff * 2, 30)  # exponential backoff


def show(target, u):
    t = datetime.fromtimestamp(u.timestamp).strftime("%H:%M:%S")
    batt = "n/a" if u.battery_percent < 0 else f"{u.battery_percent:.0f}%{'+' if u.battery_plugged else ''}"
    with print_lock:
        print(f"[{t}] {u.hostname or target:<15} CPU {u.cpu_percent:5.1f}% | RAM {u.memory_percent:5.1f}% | "
              f"Disk {u.disk_percent:5.1f}% ({u.disk_free_gb:.0f} GB free) | "
              f"Up {u.net_upload_kbps:7.1f} KB/s | Down {u.net_download_kbps:7.1f} KB/s | Batt {batt}")
        for proc in u.top_processes:
            print(f"      {proc.name[:28]:<28} pid {proc.pid:<6} CPU {proc.cpu_percent:5.1f}%  RAM {proc.memory_mb:7.0f} MB")


def main():
    p = argparse.ArgumentParser(description="Watch one or more telemetry servers")
    p.add_argument("servers", nargs="*", default=["localhost:50051"], help="host:port list")
    p.add_argument("--interval", type=int, default=1)
    p.add_argument("--top", type=int, default=5, help="show the N busiest programs (0 = off)")
    p.add_argument("--cpu-threshold", type=float, default=90)
    p.add_argument("--ram-threshold", type=float, default=90)
    p.add_argument("--battery-low", type=float, default=20)
    p.add_argument("--window", type=int, default=5, help="samples in the moving average")
    p.add_argument("--cooldown", type=int, default=60, help="seconds between repeat alerts")
    p.add_argument("--log-file", default="telemetry_alerts.log")
    p.add_argument("--client-id", default="worker-01")
    args = p.parse_args()

    setup_logging(args.log_file)
    stop = threading.Event()
    threads = [threading.Thread(target=monitor, args=(s, args, stop), daemon=True) for s in args.servers]
    for t in threads:
        t.start()
    print(f"Watching {len(threads)} server(s). Press Ctrl+C to stop.")
    try:
        while any(t.is_alive() for t in threads):
            time.sleep(0.5)
    except KeyboardInterrupt:
        stop.set()
        print("\nStopped listening.")


if __name__ == "__main__":
    main()
