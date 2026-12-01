import pytest

from nexus.local_endpoints import is_local_endpoint


@pytest.mark.parametrize(
    ("endpoint", "allowed"),
    [
        ("http://127.0.0.1:19324", True),
        ("http://localhost:19324/", True),
        ("http://sqs:9324", True),
        ("http://sqs:19324", False),
        ("http://sqs:invalid", False),
        ("http://localhost:9324@external.example:9324", False),
        ("https://sqs.us-west-2.amazonaws.com", False),
        ("file:///tmp/sqs", False),
    ],
)
def test_sqs_endpoints_keep_host_test_ports_local(endpoint, allowed):
    assert is_local_endpoint(endpoint, "sqs", 9324) == allowed
