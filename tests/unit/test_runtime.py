from threading import Event
from unittest.mock import Mock

from botocore.exceptions import EndpointConnectionError

from nexus.runtime import initialize


def test_initialize_recovers_after_unavailable_endpoint():
    stop = Mock(spec=Event)
    stop.is_set.return_value = False
    operation = Mock(side_effect=[EndpointConnectionError(endpoint_url="local"), "ready"])
    assert initialize(operation, stop, "audit-publisher") == "ready"
    stop.wait.assert_called_once_with(2)


def test_initialize_stops_after_shutdown_during_retry():
    stop = Mock(spec=Event)
    stop.is_set.side_effect = [False, True]
    operation = Mock(side_effect=EndpointConnectionError(endpoint_url="local"))
    assert initialize(operation, stop, "audit-publisher") is None
    operation.assert_called_once()
