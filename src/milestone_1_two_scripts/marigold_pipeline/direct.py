"""The direct link: the sender hands each message straight to the reader.

It is a network connection on your own computer. The reader listens on a port. For every
message the sender connects, sends one line, and waits for "ok".

There is nothing between the two scripts. If the reader is not listening, the connection is
refused, and the sender has nowhere to put the message. It is gone.
"""

import socket
import socketserver

from marigold_pipeline.config import PORT


def send(line: str, port: int = PORT) -> bool:
    """Hand one message to the reader. False means nobody was listening: the message is lost."""
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=2) as link:
            link.sendall(line.encode("utf-8") + b"\n")
            return link.makefile().readline().strip() == "ok"
    except OSError:
        return False


def listen(reader, port: int = PORT) -> socketserver.TCPServer:
    """A server that gives every line it receives to `reader.receive`."""

    class OneMessage(socketserver.StreamRequestHandler):
        def handle(self) -> None:
            line = self.rfile.readline().decode("utf-8").strip()
            if line:
                reader.receive(line)
                self.wfile.write(b"ok\n")

    socketserver.TCPServer.allow_reuse_address = True
    return socketserver.TCPServer(("127.0.0.1", port), OneMessage)
