#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Mock mihomo /connections API for testing clash_traffic_stats.py"""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

N = {"n": 0}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/connections":
            self.send_error(404)
            return
        n = N["n"]
        N["n"] += 1
        up_a, down_a = n * 1000, n * 2048          # host-based connection
        up_b, down_b = n * 50, n * 999             # ip-based connection
        payload = {
            "downloadTotal": down_a + down_b + n * 3,
            "uploadTotal": up_a + up_b + n * 7,
            "connections": [
                {
                    "id": "conn-a",
                    "metadata": {
                        "network": "tcp", "type": "HTTP",
                        "sourceIP": "192.168.1.5", "sourcePort": "40000",
                        "destinationIP": "93.184.216.34", "destinationPort": "443",
                        "host": "api.example.com",
                    },
                    "upload": up_a, "download": down_a,
                    "rule": "DomainSuffix", "rulePayload": "example.com",
                },
                {
                    "id": "conn-b",
                    "metadata": {
                        "network": "tcp", "type": "CONNECT",
                        "sourceIP": "192.168.1.5", "sourcePort": "40001",
                        "destinationIP": "1.2.3.4", "destinationPort": "443",
                        "host": "",
                    },
                    "upload": up_b, "download": down_b,
                    "rule": "IP-CIDR", "rulePayload": "1.2.3.0/24",
                },
            ],
            "memory": 0,
        }
        body = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    HTTPServer(("127.0.0.1", 9090), Handler).serve_forever()