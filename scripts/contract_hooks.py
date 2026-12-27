"""Schemathesis hooks for scripts/contract-test.sh.

The resource-creation POST of this service (POST /standards) sits behind the
Idempotency-Key middleware (ADR 0016), which is enforced in every deployment
now that Postgres is the only runtime (ADR 0034). The OpenAPI document gives
the parameter no per-request value, so Schemathesis would send the SAME key
with DIFFERENT bodies and rightly get 409 `idempotency-key-reused`. A real
client sends a fresh UUID per logical submit; this hook does the same for
every request that carries the header. A request that deliberately omits the
header (negative testing of the required parameter) is left alone and must
still be answered 400.

A key the schema forbids (negative testing) is not replaced by a UUID either: that would make the request valid
while Schemathesis still expects a refusal.
"""

import re
import uuid

import schemathesis


HEADER = "Idempotency-Key"
# The schema of the IdempotencyKey parameter in apis/openapi.yaml.
VALID_KEY = re.compile(r"[ -~]{1,128}")
# Forbidden by the schema, and still forbidden after HTTP trims the value.
FORBIDDEN_KEY = "\u00e9"


def valid_key(key):
    return VALID_KEY.fullmatch(key) is not None


@schemathesis.hook
def before_call(ctx, case, **kwargs):
    if case.headers and HEADER in case.headers:
        key = case.headers[HEADER]
        if valid_key(key):
            case.headers[HEADER] = str(uuid.uuid4())
        elif valid_key(key.strip(" \t")):
            # HTTP drops the surrounding white space, so the server would see a valid key.
            case.headers[HEADER] = FORBIDDEN_KEY
    return None
