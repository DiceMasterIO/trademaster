# Security Policy

## Reporting Economy Exploits & Vulnerabilities

Item-duplication races, negative-balance bypasses, lock-escape bugs, idempotency replay bypasses, and privilege-escalation flaws (`PlayerOps` reaching `AdminOps` behavior) are treated as **critical security vulnerabilities**.

Please **do not** open public issues for exploitable vulnerabilities. Instead, report privately with:

- A minimal reproduction test (pure `trademaster-domain` seed or `trademaster-pg` concurrent test case).
- Affected crate versions and PostgreSQL version / isolation settings.
- Expected invariant vs. observed violation.

We aim to acknowledge reports within 48 hours and publish a regression test alongside the fix once coordinated disclosure completes.
