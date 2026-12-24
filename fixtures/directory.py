"""Private HTTP fixture. Simulate a short outage before returning one synthetic site."""

from http.server import BaseHTTPRequestHandler, HTTPServer


class Directory(BaseHTTPRequestHandler):
    attempts = 0

    def do_GET(self):
        if self.path != "/devices/ONT-07":
            self.send_error(404)
            return
        Directory.attempts += 1
        if Directory.attempts == 1:
            self.send_error(503)
            return
        data = b'{"region":"MG","team":"NOC-SOUTH"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


HTTPServer(("0.0.0.0", 8080), Directory).serve_forever()
