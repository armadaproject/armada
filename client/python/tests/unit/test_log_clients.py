from concurrent import futures

import grpc
import pytest

from google.protobuf import empty_pb2

from server_mock import BINOCULARS_TEST_PORT, BinocularsService

from armada_client.armada import binoculars_pb2_grpc
from armada_client.internal.binoculars_client import BinocularsClient
from armada_client.log_client import JobLogClient, LogLine


@pytest.fixture(scope="session", autouse=True)
def binoculars_server_mock():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    binoculars_pb2_grpc.add_BinocularsServicer_to_server(BinocularsService(), server)
    server.add_insecure_port(f"[::]:{BINOCULARS_TEST_PORT}")
    server.start()

    yield
    server.stop(False)


channel = grpc.insecure_channel(target=f"127.0.0.1:{BINOCULARS_TEST_PORT}")
tester = BinocularsClient(
    grpc.insecure_channel(
        target=f"127.0.0.1:{BINOCULARS_TEST_PORT}",
        options={
            "grpc.keepalive_time_ms": 30000,
        }.items(),
    )
)


def test_logs():
    resp = tester.logs("fake-job-id", "fake-namespace", "")
    assert len(resp.log) == 3


def test_cordon():
    result = tester.cordon("fake-node-name")
    assert result == empty_pb2.Empty()


def test_job_log_client():
    client = JobLogClient(f"127.0.0.1:{BINOCULARS_TEST_PORT}", "fake-job-id", True)
    log_lines = client.logs()
    assert len(log_lines) == 3
    for line in log_lines:
        assert isinstance(line, LogLine)
        assert len(line.line) > 0
