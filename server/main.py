import time
import grpc
import psutil
from concurrent import futures
import sys

sys.path.append("./generated")
import service_pb2
import service_pb2_grpc


class MonitorServicer(service_pb2_grpc.MonitorServiceServicer):
    def Ping(self, request, context):
        return service_pb2.PingResponse(status=f"Pong from {request.client_id}")

    def StreamMetrics(self, request, context):
        # Clamp the interval: a client asking for 0 would spin the CPU it is
        # supposed to be measuring.
        interval = max(0.5, float(request.interval_seconds or 1))

        # Stream until the client goes away, rather than stopping after a fixed
        # count. context.is_active() goes false when the peer cancels or
        # disconnects, which is what makes this a long-lived subscription
        # instead of a batch of five.
        while context.is_active():
            yield service_pb2.MetricUpdate(
                # interval=None returns the load since the previous call, so
                # consecutive samples describe the gap between them rather
                # than blocking for a fresh measurement window.
                cpu_percent=psutil.cpu_percent(interval=None),
                memory_percent=psutil.virtual_memory().percent,
                timestamp=int(time.time()),
            )
            time.sleep(interval)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    service_pb2_grpc.add_MonitorServiceServicer_to_server(MonitorServicer(), server)
    server.add_insecure_port("[::]:50051")
    server.start()
    print("gRPC Server running on port 50051...")
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
