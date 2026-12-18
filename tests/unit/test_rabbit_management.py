"""The RabbitMQ management API URL follows the connection, not a fixed http://host:15672."""

import base64

from qa_mcp.watchers.rabbit import management_request


def _auth(token: str) -> str:
    return base64.b64decode(token).decode()


def test_plain_amqp_uses_http_15672() -> None:
    target, token = management_request("amqp://qa:pw@rabbit:5672/", None, "payments")
    assert target == "http://rabbit:15672/api/queues/%2F/payments"
    assert _auth(token) == "qa:pw"


def test_amqps_uses_https_15671() -> None:
    target, _ = management_request("amqps://qa:pw@rabbit.internal/shop", None, "payments")
    assert target == "https://rabbit.internal:15671/api/queues/shop/payments"


def test_management_url_and_its_credentials_win() -> None:
    target, token = management_request(
        "amqps://app:pw@broker/prod", "https://mon:secret@mgmt.example.com/rabbit/", "q1"
    )
    assert target == "https://mgmt.example.com/rabbit/api/queues/prod/q1"
    assert _auth(token) == "mon:secret"


def test_vhost_and_queue_are_encoded() -> None:
    target, _ = management_request("amqp://u:p@h/%2Fteam%20a", None, "orders/dead letters")
    assert target == "http://h:15672/api/queues/%2Fteam%20a/orders%2Fdead%20letters"
