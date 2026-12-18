"""Loopback-free checks of the Sentinel contract's upgrade certainty."""
import base64
import hashlib
import io
import os
import unittest
from unittest.mock import patch

os.environ.update(BSS_URL="http://127.0.0.1:8443", BROKER_URL="http://127.0.0.1:8099",
                  CONSUMER_TOKEN="fixture-service")
from sentinel_consumer import Socket


class SentinelUpgradeTest(unittest.TestCase):
    def test_eof_after_partial_response_is_ambiguous(self):
        self.assert_upgrade_result(b"HTTP/1.1 101 Switching Protocols\r\n", OSError)

    def test_invalid_switching_protocols_is_ambiguous(self):
        self.assert_upgrade_result(b"HTTP/1.1 101 Switching Protocols\r\n\r\n", OSError)

    def test_explicit_http_refusal_is_definitive(self):
        self.assert_upgrade_result(b"HTTP/1.1 403 Refused\r\n\r\n", ValueError)

    def test_valid_upgrade_opens_socket(self):
        entropy = bytes(16)
        key = base64.b64encode(entropy)
        accept = base64.b64encode(hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())
        response = b"HTTP/1.1 101 Switching Protocols\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n"
        with patch("sentinel_consumer.socket.create_connection") as connect, patch(
                "sentinel_consumer.os.urandom", return_value=entropy):
            transport = connect.return_value
            transport.recv.side_effect = io.BytesIO(response).read
            assert Socket({"apiKey": "fixture-key", "accessToken": "fixture-session"}).socket is transport
            transport.close.assert_not_called()

    def assert_upgrade_result(self, response, outcome):
        with patch("sentinel_consumer.socket.create_connection") as connect:
            transport = connect.return_value
            transport.recv.side_effect = io.BytesIO(response).read
            with self.assertRaises(outcome):
                Socket({"apiKey": "fixture-key", "accessToken": "fixture-session"})
            transport.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
