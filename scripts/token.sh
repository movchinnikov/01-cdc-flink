#!/usr/bin/env bash
# Prints a demo JWT (unsigned, DEMO ONLY) whose "sub" claim is the user id.
# Usage: token.sh alice     then:  curl -H "Authorization: Bearer $(token.sh alice)" localhost:8090/feed
set -euo pipefail
python3 - "${1:?usage: token.sh <user>}" <<'PY'
import sys, json, base64
b = lambda o: base64.urlsafe_b64encode(json.dumps(o, separators=(",", ":")).encode()).rstrip(b"=").decode()
print(b({"alg": "none", "typ": "JWT"}) + "." + b({"sub": sys.argv[1]}) + ".demo")
PY

