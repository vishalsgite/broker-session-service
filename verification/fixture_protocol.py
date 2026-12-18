"""Small RFC 6455 helpers for the isolated broker and Sentinel fixtures."""
import json
import os
import struct
import urllib.error
import urllib.request

NO_REDIRECTS = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def request(base, path, *, method="GET", token=None, data=None, timeout=3):
    headers = {"Accept": "application/json"}
    body = None
    if token:
        headers["Authorization"] = "Bearer " + token
    if data is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(data).encode()
    req = urllib.request.Request(base + path, body, headers, method=method)
    try:
        response = NO_REDIRECTS.open(req, timeout=timeout)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        body = response.read()
        return response.code, json.loads(body) if body else None, response.headers


def read_frame(read):
    def exact(size):
        data = bytearray()
        while len(data) < size:
            chunk = read(size - len(data))
            if not chunk:
                raise EOFError
            data.extend(chunk)
        return data

    first, second = exact(2)
    length = second & 127
    if length == 126:
        length = struct.unpack("!H", exact(2))[0]
    elif length == 127:
        length = struct.unpack("!Q", exact(8))[0]
    if length > 65536:
        raise ValueError("Fixture frame exceeds size limit")
    mask = exact(4) if second & 0x80 else None
    payload = exact(length)
    if mask:
        for index, value in enumerate(payload):
            payload[index] = value ^ mask[index % 4]
    return first & 15, bytes(payload)


def frame(opcode, payload=b"", *, masked=False):
    size = len(payload)
    mask_bit = 0x80 if masked else 0
    sizes = bytes([mask_bit | size]) if size <= 125 else bytes([mask_bit | 126]) + struct.pack("!H", size)
    prefix = bytes([0x80 | opcode]) + sizes
    if not masked:
        return prefix + payload
    mask = os.urandom(4)
    return prefix + mask + bytes(value ^ mask[index % 4] for index, value in enumerate(payload))
