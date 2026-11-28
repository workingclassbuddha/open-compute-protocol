# OCP HTTP API

This is a human-readable overview of the current `/mesh/*` HTTP surface.

`server_contract.py` is the code-owned source of truth for route metadata. It builds the same snapshot served by:

```text
GET /mesh/contract
```

Export the contract without starting the server:

```bash
python3 scripts/export_contract.py --pretty
python3 scripts/export_contract.py --pretty --output docs/generated/OCP_CONTRACT_v0.1.json
```

## Route Groups

The current contract contains 94 `/mesh/*` endpoints across these route groups:

| Group | Purpose |
|---|---|
| runtime | manifests, contract, app status/history, device profile, discovery, peers, stream, leases, handoff |
| control | server-sent control stream |
| missions | jobs, missions, cooperative tasks, continuity, test missions |
| ops | helpers, workers, approvals, notifications, treaties, secrets, queue, pressure, scheduler decisions |
| artifacts | artifact list/get, publish, replicate, graph replicate, pin, purge, mirror verification |

The app/status/control pages are outside the `/mesh/*` contract but are part of the same standalone HTTP server:

- `/` and `/app`
- `/easy`
- `/control`
- `/app.webmanifest`

## Auth Modes

OCP currently uses four practical auth modes:

- public/local read: GET routes such as `/mesh/manifest` are readable without operator auth.
- operator mutation: raw POST mutation routes require loopback by default or a configured operator token.
- signed peer mutation: selected peer POST handlers accept signed protocol envelopes.
- private artifact content: content reads require operator authorization unless artifact policy allows public access.

See [Operator Authorization](./OPERATOR_AUTH.md) and [Security Model](./SECURITY_MODEL.md) for details.

## Examples

Read the local manifest:

```bash
curl http://127.0.0.1:8421/mesh/manifest
```

Read the live contract:

```bash
curl http://127.0.0.1:8421/mesh/contract
```

Connect a peer with an operator token:

```bash
curl -X POST http://HOST_IP:8421/mesh/peers/connect \
  -H 'Content-Type: application/json' \
  -H 'X-OCP-Operator-Token: change-me' \
  -d '{"base_url":"http://PEER_IP:8422","trust_tier":"trusted"}'
```

Submit a high-level job example. Exact job shape is still governed by the protocol schema and current runtime support:

```bash
curl -X POST http://127.0.0.1:8421/mesh/jobs/submit \
  -H 'Content-Type: application/json' \
  -d '{"job":{"kind":"demo","command":"echo hello from ocp"}}'
```

Inspect artifact metadata without content:

```bash
curl 'http://127.0.0.1:8421/mesh/artifacts/ARTIFACT_ID?include_content=0'
```

## Stability

OCP v0.1 APIs are alpha. The schema registry is descriptive and only partially enforcing. Response schema coverage may be partial, and future releases should add explicit stability labels per endpoint.

Use the generated contract as an inspection and conformance aid, not as a final compatibility promise for independent implementations yet.


## Automatic vector ranking

A browser can opt in at `/device/dispatch` and receive supported jobs while the page is visible. The setting is remembered on that browser. A standalone node started with `--run-default-worker` can run the same ranking jobs on its host.

An agent can submit to the operator-authorized `POST /device/dispatch` endpoint:

```json
{
  "action": "submit_vector",
  "query": [1, 0, 0],
  "candidates": [[0, 1, 0], [1, 0, 0], [0.6, 0.8, 0]]
}
```

Each vector can contain up to 256 numbers, and a job accepts up to 32 candidates. The result contains candidate indices and cosine scores sorted from highest to lowest. Pass `{"action":"status","job_id":"<job_id>"}` to the same endpoint to retrieve it.

The placement response identifies the worker, runtime, and advertised resources. On automatic placement, an idle compatible browser is preferred for this small job. An available host can take it when a browser is ineligible or unavailable. Callers may set `prefer` to `browser` or `host`, target a specific `worker_id`, or require `min_logical_cpus` and `min_memory_mib`. Workers with unknown capacity for a required resource are ineligible. Capacity is an advertised value, not a measurement of currently free memory. An accepted job is pinned to its selected worker.

Use the same operator authorization as other OCP browser actions. Browser receivers require a secure context for network access, and mobile browsers only advertise readiness while receiving in the foreground. This job ranks vectors supplied by the caller. Its runtime does not generate embeddings.

## Automatic inbox and live activity

Start a local worker with `--run-default-worker --watch-inbox /path/to/dedicated/inbox` to automatically checksum stable files in that directory. The worker reads ordinary files up to 64 MiB. It leaves originals in place and ignores hidden files, links, and subdirectories.

Open `/live` to follow activity. The browser reconnects automatically and resumes from the last event it received. A fresh visit shows recent history. The read-only `GET /live/events` endpoint serves an event stream. Use `?after=<sequence>` to catch up or add `once=1` for a finite snapshot. For access on another device, use the approved private network and the existing operator authorization.
