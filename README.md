# go-webhooks

A small webhook relay written in Go. It is one binary that receives webhooks over HTTP, keeps a copy of each one on local disk, and forwards it to one or more URLs you choose.

This is the Go version of [blood-webhooks](https://github.com/coreyhaines31/blood-webhooks), with the same flags, routes, storage format, log lines and exit codes. There is also a Rust version, [`rust-webhooks`](https://github.com/coreyhaines31/rust-webhooks).

## What it does

- Listens for `POST` requests on any path, such as `/stripe` or `/github/push`.
- Stores each webhook in `webhooks.jsonl`: its ID, receive time, path, query, headers and body. Credential and signature headers are stored as `[redacted]`.
- Answers the sender `202 Accepted` as soon as the webhook is on disk.
- Forwards the webhook in the background to every destination set with `--to`, in order.
- Retries a failed forward 3 times, 500 ms apart (4 attempts in all), then records the outcome in `deliveries.jsonl`.
- Lists stored webhooks with their delivery results at `GET /webhooks`. When a token is set, that endpoint requires it.
- Prints one line for each webhook it receives and for each forward that succeeds or fails.

```
sender ──POST /stripe──▶ go-webhooks ──▶ webhooks.jsonl
                              │ 202 Accepted
                              └─(queue)─▶ forward + retry ──▶ --to URL 1, URL 2, ...
                                                         └──▶ deliveries.jsonl
```

## Build

You need Go 1.24 or newer. CI tests Go 1.24, 1.25, 1.26 and 1.27. There are no dependencies outside the Go standard library.

```sh
go build -o build/go-webhooks ./cmd/go-webhooks
```

Or install it into `$(go env GOPATH)/bin`:

```sh
go install github.com/coreyhaines31/go-webhooks/cmd/go-webhooks@latest
```

## Run

```sh
RELAY_TOKEN=change-me ./build/go-webhooks \
  --port 8787 \
  --to http://127.0.0.1:9000/hooks \
  --to https://hooks.example.com/incoming
```

| Flag | Default | Meaning |
|---|---|---|
| `--port N` | `8787` | Port to listen on. `0` picks a free port, and the startup line shows which |
| `--listen-all` | off | Listen on every IPv4 address. By default the relay accepts connections from this machine only |
| `--to URL` | none | Destination for every webhook. Repeat it for more. With none, webhooks are stored but not forwarded |
| `--data-dir DIR` | `relay-data` | Where `webhooks.jsonl` and `deliveries.jsonl` live. It is created if missing |
| `--token T` | none | Bearer token for `GET /webhooks`. Prefer the `RELAY_TOKEN` environment variable, since other users on the machine can see command-line flags |
| `--version` | | Print the version and exit |

Flags also work with a single dash, such as `-port 8787`, as usual for Go programs.

Stop the relay with Ctrl-C or `SIGTERM`. It stops accepting requests, forwards anything still queued, prints `stopped`, and exits.

**Exit codes.** `0` after a clean stop, `--help` or `--version`. `1` when the relay cannot create its data directory, cannot listen on its port, or its server fails. `2` for a usage error: an unknown flag, a destination that is not an `http://` or `https://` URL with a host, a port outside 0 to 65535, or a token that is set but empty.

### Try it locally

`cmd/webhook-sink` is a small destination server that prints what it receives. Pass `--fail-first 2` to make it answer `500` twice before it succeeds, so you can watch the retries.

```sh
go build -o build/webhook-sink ./cmd/webhook-sink
./build/webhook-sink --port 9000 --fail-first 2 &
RELAY_TOKEN=change-me ./build/go-webhooks --to http://127.0.0.1:9000/in &

curl -i -X POST http://127.0.0.1:8787/stripe \
  -H 'Content-Type: application/json' \
  -d '{"type":"invoice.paid"}'
```

The relay prints:

```
received POST /stripe (23 bytes) as wh_1798334288842_1
forwarded wh_1798334288842_1 -> http://127.0.0.1:9000/in: ok 200 after 3 attempts
```

List what it stored, newest first. `limit` defaults to 50 and is capped at 500:

```sh
curl -H 'Authorization: Bearer change-me' 'http://127.0.0.1:8787/webhooks?limit=10'
```

```json
{"total":1,"webhooks":[{"webhook":{"id":"wh_1798334288842_1","received_at":"2026-12-27T01:18:08.842896986Z","path":"/stripe","query":"","headers":[{"name":"Host","value":"127.0.0.1:8787"},{"name":"Accept","value":"*/*"},{"name":"Content-Length","value":"23"},{"name":"Content-Type","value":"application/json"},{"name":"User-Agent","value":"curl/8.14.1"}],"body":"{\"type\":\"invoice.paid\"}","body_encoding":"utf8","body_bytes":23},"deliveries":[{"webhook_id":"wh_1798334288842_1","destination":"http://127.0.0.1:9000/in","ok":true,"status":200,"attempts":3,"error":"","finished_at":"2026-12-27T01:18:09.84779018Z"}]}]}
```

`GET /healthz` answers `ok` for health checks.

## Details

**Answers to senders.** `202` with `{"id", "stored", "forwarding_to"}` once the webhook is stored. `500` if it could not be written to disk. `503` if it was stored but the forward queue (1,024 webhooks) is full. `413` for bodies over 1 MiB. Error bodies are JSON shaped `{"code": "...", "message": "..."}`, except `405` and `413`, which are plain text.

**Routes.** `GET /healthz` and `GET /webhooks` are reserved; any other method on them gets `405` with `Allow: GET`. Every other path receives webhooks with `POST`; any other method gets `405` with `Allow: POST`.

**IDs.** A webhook ID is `wh_<receive time in ms>_<sequence>`. The sequence continues from the number of stored webhooks after a restart, so IDs stay unique.

**Stored headers.** Every header is kept, with `Host` first. Values are replaced with `[redacted]` when the name is `Cookie`, `Set-Cookie`, `X-Api-Key`, `Api-Key` or `Apikey`, or contains `auth`, `token`, `secret`, `password`, `signature` or `session`, ignoring case. That covers `Authorization`, `Stripe-Signature`, `X-Hub-Signature-256` and `X-Gitlab-Token`.

**Stored bodies.** A UTF-8 body is stored as text. Any other body is stored as base64, with `"body_encoding": "base64"`. The path and query are stored as the sender wrote them, without percent-decoding.

**Forwarded requests.** Each destination gets a `POST` with the original body and headers, so signature checks still work at the destination. The relay drops connection-level headers (`Host`, `Content-Length`, `Connection`, `Transfer-Encoding` and similar) and adds `X-Webhook-Relay-Id` and `X-Webhook-Relay-Path`, the path the sender posted to. The destination URL is used exactly as given. The incoming path is not appended to it, redirects are not followed, and `HTTP_PROXY` settings are ignored.

**Retries.** A connection error, a timeout (5 seconds per attempt), or a `408`, `425`, `429` or `5xx` answer is retried. Any other answer, including a `3xx` or a `4xx`, is recorded as failed right away, since the destination is likely to give the same answer again.

## Tests

The tests use only temporary directories and servers on 127.0.0.1. Nothing reaches the public internet.

```sh
go test -race ./...   # unit and end-to-end tests
go vet ./...
go build ./...
```

The unit tests cover header redaction and filtering, the store, retries and their timing (with a recorded sleep instead of a real one), and every HTTP answer. The end-to-end tests build the real binary, then start it against three local destinations: one fails twice and then succeeds, one succeeds, and one always answers `503`. They check what was stored, what each destination received, the retry counts, the printed log, token protection, binary bodies, a restart, forwarding of queued webhooks on `SIGTERM`, refused requests, and exit codes. When the tests run with `-race`, the binary is built with `-race` too.

CI (`.github/workflows/ci.yml`) checks formatting and runs `go vet`, `go build` and `go test -race` on Go 1.24 through 1.27.

## Limits of v1

- **No replay.** The forward queue lives in memory. If the process is killed hard (crash, `kill -9`, power loss) before a webhook is forwarded, it stays on disk but is never sent. A webhook whose retries all fail is recorded as failed and not tried again. Senders' own retries are the only second chance.
- **One forwarding worker.** Webhooks and destinations are handled one at a time. A destination that times out on every attempt holds up the queue for about 20 seconds per webhook.
- **No verification of incoming webhooks.** Anyone who can reach the port can post. Keep the default loopback address, or put the relay behind a reverse proxy that checks the sender. The relay does not check signatures itself.
- **No TLS on the listener.** Terminate HTTPS in front of it. Outbound `https://` uses Go's `crypto/tls` with the system's certificate roots.
- **Credentials are forwarded.** `Authorization` and signature headers go to every destination unchanged, so configure only destinations you trust. Redaction applies only to the stored copy, and it matches on header names, not values.
- **Header order and case are not kept.** Go's `net/http` parses headers into a map, so stored and forwarded headers use canonical names (`X-Github-Event`, not `X-GitHub-Event`) and are sorted by name. Values of a repeated header keep their order.
- **Storage only grows.** There is no rotation or cleanup. `GET /webhooks` reads both files on each request, which is fine for thousands of webhooks, not millions.
- **Fixed settings.** 4 attempts, 500 ms apart, 5 s per attempt, 1 MiB bodies and a queue of 1,024 are constants in the source.
- **POST only.** `GET /webhooks` and `GET /healthz` are reserved, so a `POST` to `/webhooks` gets `405`.
- **One process per data directory.** Two relays sharing a directory may produce duplicate IDs.
- **No deduplication.** A webhook sent twice is stored and forwarded twice.

## Other Go primitives

Other small open-source tools in the same set of Go primitives:

- [go-analytics](https://github.com/coreyhaines31/go-analytics): a small self-hosted collector for pageviews and custom events
- [go-seo-crawler](https://github.com/coreyhaines31/go-seo-crawler): crawls a site and reports SEO problems
- [go-forms](https://github.com/coreyhaines31/go-forms): a single-binary endpoint that stores HTML form submissions
- [go-links](https://github.com/coreyhaines31/go-links): a short-link and UTM redirector with click reports
- [go-email-verifier](https://github.com/coreyhaines31/go-email-verifier): checks whether an email address can receive mail
- [go-sitemap](https://github.com/coreyhaines31/go-sitemap): checks sitemaps and robots.txt, and generates sitemaps
- [go-structured-data](https://github.com/coreyhaines31/go-structured-data): checks a page's JSON-LD structured data
- [go-og-image](https://github.com/coreyhaines31/go-og-image): writes 1200x630 Open Graph PNG images
- [go-link-preview](https://github.com/coreyhaines31/go-link-preview): reads a page's title, description, and Open Graph and Twitter tags
- [go-uptime](https://github.com/coreyhaines31/go-uptime): checks a site's status, response time, and TLS certificate expiry
- [go-invoice](https://github.com/coreyhaines31/go-invoice): renders an invoice PDF from JSON
- [go-email-auth](https://github.com/coreyhaines31/go-email-auth): checks a domain's SPF, DMARC, and DKIM records
- [go-llms-txt](https://github.com/coreyhaines31/go-llms-txt): checks that a site's llms.txt exists and has the usual shape

## License

MIT. See [LICENSE](LICENSE).
