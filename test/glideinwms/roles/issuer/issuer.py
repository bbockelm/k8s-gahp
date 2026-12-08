#!/usr/bin/env python3
"""A minimal SciToken issuer for the test: it publishes its signing key at
https://issuer/.well-known/openid-configuration (the discovery a CE does to
verify a token) and writes one token for the frontend to present to the CE.
A real VO gets these tokens from its token issuer (e.g. CILogon or IAM)."""

import base64
import http.server
import json
import os
import ssl
import time
import uuid

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

ISSUER = "https://issuer"
TOKEN_OUT = os.environ.get("TOKEN_OUT", "/shared/frontend.scitoken")
AUDIENCE = os.environ.get("TOKEN_AUDIENCE", "ce.gwms.test:9619")


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
pub = key.public_key().public_numbers()
jwks = {"keys": [{"kty": "RSA", "alg": "RS256", "use": "sig", "kid": "key1",
                  "n": b64(pub.n.to_bytes((pub.n.bit_length() + 7) // 8, "big")),
                  "e": b64(pub.e.to_bytes((pub.e.bit_length() + 7) // 8, "big"))}]}
discovery = {"issuer": ISSUER, "jwks_uri": ISSUER + "/jwks"}

now = int(time.time())
header = {"alg": "RS256", "typ": "JWT", "kid": "key1"}
claims = {"iss": ISSUER, "sub": "vofrontend", "aud": AUDIENCE, "wlcg.ver": "1.0",
          "scope": "compute.create compute.read compute.modify compute.cancel",
          "iat": now, "nbf": now, "exp": now + 7 * 86400, "jti": str(uuid.uuid4())}
signing_input = b64(json.dumps(header).encode()) + "." + b64(json.dumps(claims).encode())
sig = key.sign(signing_input.encode(), padding.PKCS1v15(), hashes.SHA256())
tmp = TOKEN_OUT + ".tmp"
with open(tmp, "w") as f:
    f.write(signing_input + "." + b64(sig) + "\n")
os.chmod(tmp, 0o644)
os.replace(tmp, TOKEN_OUT)
print("wrote", TOKEN_OUT, flush=True)


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = {"/.well-known/openid-configuration": discovery, "/jwks": jwks}.get(self.path)
        if body is None:
            self.send_error(404)
            return
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain("/etc/test-ca/issuer.pem", "/etc/test-ca/issuer.key")
srv = http.server.HTTPServer(("", 443), Handler)
srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
srv.serve_forever()
