import os
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer


def egress_ip():
    try:
        with urllib.request.urlopen("https://api.ipify.org", timeout=10) as r:
            return r.read().decode().strip()
    except Exception as e:
        return "error: " + str(e)


EGRESS = egress_ip()
print("EGRESS_IP=" + EGRESS, flush=True)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = ("hello from komuta\nEGRESS_IP=" + EGRESS + "\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    print("listening on port " + str(port), flush=True)
    HTTPServer(("0.0.0.0", port), Handler).serve_forever()
