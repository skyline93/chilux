# Security policy

## Supported versions

Only the most recent released version receives security fixes. The project is
pre-1.0, so fixes land on `main` and are published as a patch release.

## Reporting a vulnerability

Do not open a public issue for a suspected vulnerability. Report it privately
through GitHub's **Security > Report a vulnerability** form for this repository.
Include:

- the affected version or commit,
- a minimal reproduction (commands, configuration, and client used),
- the impact you believe it has, and
- whether the issue is already public anywhere else.

You will get an acknowledgement within a few days. A fix and a release are
coordinated with you before publication; credit is given in the release notes
unless you ask to stay anonymous.

## Scope

chilux is a network-facing in-memory cache. Reports about the following are in
scope:

- memory-safety or undefined behaviour in the protocol parser, store, timing
  wheel, or event loops,
- command injection, out-of-bounds reads/writes, or crashes caused by crafted
  RESP input,
- authentication bypass when `--requirepass` is set,
- denial of service that is not simply "the client can send large legal
  requests" (resource limits such as `maxmemory`, `maxclients`, idle timeouts
  and output-buffer limits are documented in `docs/configuration.md`).

The following are out of scope:

- missing features (transactions, scripting, pub/sub, cluster mode),
- deployments that bind to `0.0.0.0` without a firewall or authentication,
- results from unsupported build configurations.

## Deployment guidance

The default `--bind` is `127.0.0.1`. The container image binds to `0.0.0.0` so
that `docker run -p` works; the server prints a warning when it binds to a
non-loopback address. If the port is reachable by untrusted clients, set
`--requirepass` and a `maxmemory`/`maxmemory-policy`, and terminate TLS at a
proxy in front of chilux (TLS is not implemented in the server).
