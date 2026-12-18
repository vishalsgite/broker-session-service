"""Loopback host access into the no-egress Compose network."""
import select
import socket
import socketserver
import threading

TARGETS = {18443: ("bss", 8443), 18080: ("mbdc", 8080), 18081: ("legacy", 8080),
           18098: ("sentinel", 8098), 18099: ("mock", 8099)}


class Forward(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            with socket.create_connection(TARGETS[self.server.server_address[1]], timeout=2) as remote:
                remote.settimeout(None)
                local = self.request
                peers = {local: remote, remote: local}
                while True:
                    readable, _, _ = select.select(peers, [], [], 90)
                    if not readable:
                        return
                    for source in readable:
                        data = source.recv(65536)
                        if not data:
                            return
                        peers[source].sendall(data)
        except OSError:
            pass


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


for port in TARGETS:
    server = Server(("0.0.0.0", port), Forward)
    threading.Thread(target=server.serve_forever, daemon=True).start()
threading.Event().wait()
