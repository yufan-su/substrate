# HTTP egress extension smoke test

Run seven synthetic requests through [Envoy](envoy.yaml). One Go command runs
the client, fake origin and three processors. Envoy calls its usual `ext_proc`
gRPC method over HTTP/2. The processors use the [Substrate messages](../../../api/networkextension/v1/network_extension.proto)
and also serve the Substrate method.

Use only the isolated container below. All listeners bind to `127.0.0.1`.
The fixture sets a synthetic SPIFFE ID and UID in filter state. It does not
authenticate actors, connect to a cluster or change the installed gateway.
Do not send real traffic or credentials.

## Run

From the repository root, set `ENVOY_IMAGE` to the immutable ID or digest of
a local [Substrate Envoy image](../../../cmd/dataplane/envoy/Dockerfile) for
your machine's architecture. Docker will not pull an image.

```sh
out=$(mktemp -d)
CGO_ENABLED=0 GOOS=linux go build -o "$out/demo" ./demos/egress/extension
docker run --rm --pull=never --name extension-smoke --network none \
  --user 65534:65534 --read-only --cap-drop ALL --security-opt no-new-privileges \
  --mount "type=bind,src=$out/demo,dst=/demo,readonly" \
  --mount "type=bind,src=$PWD/demos/egress/extension/envoy.yaml,dst=/demo.yaml,readonly" \
  --entrypoint /usr/local/bin/envoy "$ENVOY_IMAGE" \
  -c /demo.yaml --disable-hot-restart --concurrency 1
```

After Envoy prints `starting main dispatch loop`, run in another terminal:

```sh
docker exec extension-smoke /demo
```

Stop Envoy with Ctrl-C in the first terminal. Remove the temporary binary
with `rm "$out/demo"` and the empty directory with `rmdir "$out"`.

## Expected results

The command exits nonzero on a mismatch. `origin_headers` counts requests
as soon as the origin gets headers, before it reads the body. On success it
also checks the method, authority, path, `X-Demo` header and body.

| POST destination | HTTP | `origin_headers` | Processor observation |
| --- | --- | --- | --- |
| `tools.example/enforce` | 200 | 1 | `:method=POST :authority=tools.example`, empty header ACK |
| `other.example/enforce` | 200 | 1 | No log |
| `tools.example/observe` | 200 | 1 | Same two fields, no reply |
| `other.example/observe` | 200 | 1 | No log |
| `tools.example/mcp` (`read_note`) | 200 | 1 | `outcome=allow` |
| `tools.example/mcp` (`delete_note`) | 403 | 0 | `outcome=deny` |
| `model.example/stream` | 200 | 1 | `actor_uid=demo-uid total_tokens=37` |

The guard requests a buffered upload and streamed result. Its allowlist must
include the effective `response_header_mode: SKIP`. In Envoy 1.40.0, omitting
that field made Envoy ignore the override and forward the request without a
body verdict. Do not rely on this filter alone for mandatory inspection.

The origin waits for the client to read the first SSE event before starting
the usage event. It waits again after `total_` before finishing `tokens`.
The meter reports the number of nonempty body messages as `chunks`. Envoy
controls the frame boundaries.

The checks sample origin receipts at the guard decision and watch for extra
logs during the run. They cannot rule out a later observation or prove that
all error paths fail closed. This is a wire test, not an enforcement gateway.

## In-cluster serve mode

Passing `--listen` starts the gRPC `ExternalProcessor` server and an HTTP status
server for Kind e2e tests (`internal/e2e/suites/egressextension`). Zero-argument
invocation keeps running the local smoke test above.

Flags:

- `--listen`: HTTP address for `/healthz` and `/observations` (JSON list of up
  to 200 recent exchange summaries, each tagged with a monotonic `seq`, without
  raw header values, credentials, query strings, or bodies).
- `--grpc-listen`: gRPC address (default `:8443`), serving
  `substrate.networkextension.v1.ExternalProcessor`,
  `envoy.service.ext_proc.v3.ExternalProcessor`, and gRPC health.
- `--profile`: `headers`, `guard`, `meter`, or `e2e-guard`. `e2e-guard` requires
  verified actor UID and identity, inspects buffered `POST /mcp` and
  `POST /fetch` bodies (`read_note` allowed, `delete_note` denied with 403),
  denies `/deny` with 403, and allows other paths at request headers.
- `--tls-cert`, `--tls-key`: TLS 1.3 server certificate and key (or a single
  PodCertificate credential bundle), reloaded on rotation.
- `--client-ca`, `--allowed-spiffe-id`: require client mTLS chaining to the CA
  bundle with the exact SPIFFE URI SAN.
- `--expect-header`: optional `<name>:<value>` checked as a boolean
  `expected_header_matched` in `/observations`.
