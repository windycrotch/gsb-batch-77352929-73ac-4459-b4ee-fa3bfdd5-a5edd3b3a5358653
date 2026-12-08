# github-responder

![Build](https://github.com/hairyhenderson/github-responder/workflows/Build/badge.svg)
[![hairyhenderson/github-responder on DockerHub][dockerhub-image]][dockerhub-url]

A library & CLI tool that automatically sets up GitHub WebHooks and listens for events, with automatic TLS provided by [certmagic][].

For example, if you want to run a command every time someone stars your repo (the `watch` event):

```console
$ github-responder --repo my/repo --domain myhost.example.com -e watch ./ring-the-bell.sh
...
```

This will do a bunch of things:
1. Register a new Webhook at the named repo (`--repo`)
2. Start a web server to serve webhook events
3. Run the command `ring-the-bell.sh` every time a `watch` event is received

A few more details:
- github-responder is reasonably secure:
  - the webhook server is automatically protected by TLS, configured with a free automatically-renewing certificate from [Let's Encrypt][]
  - the webhook listens at a randomly-generated URL - all other traffic is rejected
  - incoming events must be signed by a randomly-generated secret key - every event is verified
- the command is provided with all event details:
  - the event type is provided as the first flag on the command line
  - the unique delivery ID is provided as the second flag on the command line (this can be used to de-duplicate events, which may be re-delivered in some cases)
  - the event payload is sent to the command as standard input (in JSON format)
- logs are output as structured JSON, or in a slightly easier-to-read format when run in an interactive terminal
- github-responder can be used as a library in other Go programs

## Delivery de-duplication

GitHub may deliver the same webhook event more than once (e.g. after timeouts
or network flaps). Deliveries are de-duplicated by their delivery ID: within
the dedup window, only the first delivery of an ID triggers the command -
duplicates are still acknowledged with a success response, but the command is
not re-executed. Duplicate responses carry an `X-Webhook-Duplicate: true`
header.

Deliveries that fail signature verification are rejected and never consume
dedup records nor trigger commands.

The dedup tracker is bounded: it holds at most 10000 records, evicting the
oldest first. These knobs can be tuned with environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `DEDUP_WINDOW` | `1h` | How long a delivery ID is remembered (Go duration) |
| `DEDUP_MAX_ENTRIES` | `10000` | Maximum number of tracked delivery IDs |

## Graceful shutdown

On `SIGINT`/`SIGTERM` (or context cancellation when used as a library),
github-responder shuts down gracefully:

1. stops accepting new callbacks and drains in-flight HTTP requests
2. waits for already-accepted commands to finish, up to the grace period
   (`SHUTDOWN_GRACE_PERIOD`, default `10s`); commands still running after
   that are terminated
3. unregisters the webhooks it created, so none are left behind

The whole shutdown is bounded to about 15 seconds.

| Variable | Default | Description |
|----------|---------|-------------|
| `SHUTDOWN_GRACE_PERIOD` | `10s` | How long to wait for in-flight commands before terminating them |
| `GITHUB_API_URL` | _(unset)_ | Override the GitHub API base URL (GitHub Enterprise, or a mock API for local testing) |

Metrics are exposed at `/metrics`, including
`responder_deliveries_total{result="executed|duplicate|invalid|rejected"}`,
`responder_dedup_records`, `responder_actions_inflight`,
`responder_actions_killed_total`, and the callback latency histograms/summaries
(`http_request_duration_*`).


## License

[The MIT License](http://opensource.org/licenses/MIT)

Copyright (c) 2018 Dave Henderson

[dockerhub-image]: https://img.shields.io/badge/docker-ready-blue.svg
[dockerhub-url]: https://hub.docker.com/r/hairyhenderson/github-responder

[Let's Encrypt]: https://letsencrypt.org
[certmagic]: https://github.com/caddyserver/certmagic
