# Security Policy

## Reporting Economy Exploits & Vulnerabilities

Item-duplication races, negative-balance bypasses, lock-escape bugs, idempotency replay bypasses, and privilege-escalation flaws (`PlayerOps` reaching `AdminOps` behavior), prepared-token forgery, and leaked database credentials are treated as **critical security vulnerabilities**.

TradeMaster is a server-side library: it trusts the account ids its host passes in. See the Security section of the README for what the host must protect.

Please **do not** open public issues for exploitable vulnerabilities. Instead, report privately through [GitHub private vulnerability reporting](https://github.com/DiceMasterIO/trademaster/security/advisories/new) with:

- A minimal reproduction test (pure `trademaster-domain` seed or `trademaster-pg` concurrent test case).
- Affected crate versions and PostgreSQL version / isolation settings.
- Expected invariant vs. observed violation.

We aim to acknowledge reports within 48 hours and publish a regression test alongside the fix once coordinated disclosure completes.
