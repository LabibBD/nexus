from urllib.parse import urlsplit


def is_local_endpoint(endpoint: str, service: str, service_port: int) -> bool:
    try:
        url = urlsplit(endpoint)
        port = url.port
    except ValueError:
        return False

    if (
        url.scheme != "http"
        or url.username is not None
        or url.query
        or url.fragment
        or url.path not in {"", "/"}
        or not port
    ):
        return False

    return url.hostname in {"127.0.0.1", "localhost"} or (
        url.hostname == service and port == service_port
    )
