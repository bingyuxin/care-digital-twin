import os
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler

port = int(os.environ.get("PORT", "8080"))

server = ThreadingHTTPServer(
    ("0.0.0.0", port),
    SimpleHTTPRequestHandler
)

print(f"3D website running on port {port}")
server.serve_forever()