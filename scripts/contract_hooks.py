"""Schemathesis hooks for scripts/contract-test.sh.

Every POST of this service sits behind the Idempotency-Key middleware
(ADR 0023, REST guideline 2.1/2.6), which is enforced in every boot now
that Postgres is the only runtime (ADR 0055). Schemathesis has no
per-request "fresh UUID" mechanism — without this hook its stateful phase
would send the SAME key with DIFFERENT bodies and rightly get 409
`idempotency-key-reused`. A real client sends a fresh UUID per logical
submit; this hook does the same for every request (adding the header when
the generated case omits it, so schema-valid positive data is never
rejected with 400 `idempotency-key-required` by middleware the OpenAPI
document still declares optional). Mirrors inventory-storage's
scripts/contract_hooks.py post-ADR 0042.
"""

import uuid

import schemathesis


@schemathesis.hook
def before_call(ctx, case, **kwargs):
    case.headers = dict(case.headers) if case.headers else {}
    case.headers["Idempotency-Key"] = str(uuid.uuid4())
    return None
