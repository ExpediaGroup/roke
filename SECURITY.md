# Security

## Reporting a vulnerability

Report a vulnerability privately, never in a public issue or pull request:

- through GitHub's private vulnerability reporting, on the repository's **Security** tab
  ("Report a vulnerability"), or
- by email to oss@expediagroup.com.

Include what you found, the version or commit, and the smallest steps that reproduce it. We
acknowledge a report, keep you informed while it is fixed, and credit you in the advisory unless
you ask us not to.

## Supported versions

Roke is pre-1.0. Fixes land on the latest release only.

## Scope

Roke records what a caller tells it and runs the actions a consumer registers. It does not
authorize callers: that belongs to the transport or SDK that holds the caller's identity
(axiom 10). A report that an unauthenticated caller can reach a session through a consumer's
server is a report about that server. A report that the kernel breaks a guarantee it documents,
such as recording a settled effect twice or leaking one session's records into another, is in
scope.
