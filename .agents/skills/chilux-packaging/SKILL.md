---
name: chilux-packaging
description: Build and verify the chilux container image, static binary and systemd unit. Use when changing the Dockerfile, packaging or deployment docs, or before publishing release artifacts.
---

# Packaging verification

## Container

```bash
docker build -t chilux .
docker run -d --name chilux-check -p 6379:6379 chilux
redis-cli -h 127.0.0.1 -p 6379 PING
docker logs chilux-check
docker rm -f chilux-check
```

The Dockerfile builds a musl binary in `rust:alpine` and copies it into a
`scratch` image. There is no shell inside the runtime image, so health checks
must run from the host (or from another container) with `redis-cli`.

## Static binary

```bash
cid="$(docker create chilux)"
docker cp "$cid:/usr/local/bin/chilux" /tmp/chilux
docker rm "$cid"
file /tmp/chilux
ldd /tmp/chilux 2>&1 || true   # must report "not a dynamic executable"
```

Run the extracted binary directly on the host to confirm it does not depend on
the image:

```bash
/tmp/chilux --port 6391 &
redis-cli -p 6391 PING
```

## systemd

`packaging/chilux.service` is the unit template. Check it names the installed
binary, sets `LimitNOFILE`, restart policy and the listen address used in
`docs/deployment.md`. On a test host:

```bash
sudo cp packaging/chilux.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now chilux
systemctl status chilux --no-pager
redis-cli PING
```

## Documentation

`docs/deployment.md` must match the real flags and paths: image name, port,
`--maxmemory`, metrics port, unit installation. Update it in the same change as
the Dockerfile or unit file.

## CI

The `container` job in `.github/workflows/ci.yml` builds the image and waits for
`PING`. Pull requests skip it; a push to main or a manual run exercises it.
Release tags build the same image in `.github/workflows/release.yml`.
