# Live video negotiation v1

DCC Buddy can negotiate input from **one explicitly shared window** on a
[Live Call](live-calls.md). The client owns window consent, capture, encoding,
the outgoing media track and verification of any subsequent action. CueMesh
owns signaling, the call binding, expiry and sequenced control events.

**Stock availability** is audio only. Codex subscription voice, a catalog
vision flag, a JPEG upload and a successful audio answer provide no evidence
of live vision. The local adapter below requires explicit host registration.
The [shared fixtures](../tests/fixtures/live_video_v1/README.md) use synthetic
capabilities, model names and SDP. No paid provider has been qualified here.

## Before sending pixels

1. Read `GET /api/v1/live/config`. An absent `liveVideoV1`, unknown version,
   missing tuple, `verified: false`, `mode: "none"`, or missing positive limits
   disables sharing. Match provider, **voice** model and transport. Inspect
   `unavailableReasons`. The server owns this matrix, even across config
   patches. The execution model and reasoning effort never enable video.
2. Build the offer with **no live pixels attached**. Select the provider
   explicitly. Post to `/api/v1/live/sessions` or
   `/api/v1/live/dcc-sessions` with `sdp`, `provider`, `voiceModel` and
   `liveVideo`. The second route also requires the existing `dccTarget` pin.
   Keep the client's window grant, handles and credentials out of the request.
3. Check the answer's top-level `callId`, `provider` and `voiceModel`, the
   matching `liveVideo` receipt, unexpired deadline, active state, codec and
   limits. A legacy server may ignore an unknown field and return a successful
   audio call. A missing or mismatched receipt leaves the sender **off**.
4. Apply the answer and confirm the client's negotiated sender and codec.
   Enable media only while the local grant and server binding are both valid.
   The client must enforce the earlier deadline, size, rate and bitrate limits.
   CueMesh has no access to the direct peer media path.

### Request and answer

The v1 input object sits alongside the SDP offer.

```json
{
  "version": 1,
  "mode": "webrtc_video",
  "codec": "H264",
  "shareId": "share_win_01",
  "generation": 1
}
```

`shareId` is a call-scoped correlation token of 1–128 ASCII letters, digits,
dots, underscores or hyphens. A literal window ID, credential, URI or path
is invalid. Use a positive integer `generation`. An optional `expiresAtMs` is
an absolute Unix millisecond deadline. The server caps the grant by
`maxShareDurationSec` from preflight, bounds signaling by that deadline,
checks it again before registration and expires active and paused shares.
An adapter can narrow the limits or shorten the deadline.

An accepted `liveVideo` receipt includes the request tuple, `callId`, provider,
transport, `state`, `direction`, `limits`, `negotiatedAtMs` and `expiresAtMs`.
The response also contains the answer `sdp` and `eventsUrl` at the top level.
`active` records **signaling acceptance**. The client separately establishes
track readiness, actual media transmission and the model's visual response.

| Mode | Acceptance rule |
| --- | --- |
| Omitted or `none` | Ordinary audio stays available. Omission has no receipt. Explicit `none` omits the codec and returns `inactive`. A sending video offer or an unexpected receiving answer fails closed. |
| `webrtc_video` | One active secure RTP video section. The client offers `sendonly` or `sendrecv`. The answer accepts `recvonly` or a compatible `sendrecv` on the same section index, MID and transport. Primary payload types and 90 kHz codec mappings must agree. H.264 also checks packetization and profile/level compatibility. Repair codecs alone are insufficient. |
| `image_frames` | Requires a verified frame transport and an explicit adapter acknowledgement of the same call, share, generation, codec, direction and transport. `webrtc_datachannel` also needs an active matching SCTP application section. A data channel alone proves no frame protocol. No stock adapter offers this mode. |

The [rejection matrix](../tests/fixtures/live_video_v1/rejection.json)
checks the HTTP status and stable `code` in `{ "code": "...", "error": "..." }`.
Malformed input and forbidden local fields return 400. Unsupported modes,
implicit provider selection, codec mismatch, stale generations and wrong
bindings return 409. Inactive, rejected or ambiguous answers return 422.
Transport failures return a sanitized 502 on the local adapter. No failure
permits fallback to a different provider, billing path or input mode.

## Stopping and reconnecting

Detach the sender immediately on pause, loss of consent, expiry, disconnect
or hang-up. Do not wait for HTTP, SSE or peer acknowledgement. Then send
`PATCH /api/v1/live/sessions/{call_id}` with a control such as

```json
{
  "liveVideo": {
    "version": 1,
    "action": "revoke",
    "shareId": "share_win_01",
    "generation": 1
  }
}
```

- `pause` suspends video and leaves audio and the expiry timer running. There
  is no in-place resume in v1. `stop`, `revoke`, `expire` and `disconnect`
  invalidate the generation. Hang-up, replacement and shutdown retire it too.
- The server changes local state **before** waiting up to 500 ms for the
  peer. `peer_ack` confirms its control response. `local_fenced` confirms
  only the local transition. Neither proves that a client stopped sending.
  An interrupted HTTP request does not cancel an in-flight stop. The
  `live.video.stopped` event precedes `live.closed` on hang-up.
- A duplicate stop on the exact closed binding returns 200 with `duplicate`
  and `ignored` set to true. It issues no second peer command or event.
  Controls for another binding, including a previous call's generation,
  return `live_video_binding_mismatch`. Late peer updates cannot revive a
  paused or closed binding. Losing an attached peer event stream stops video.
- Reconnect using a fresh `shareId` or a higher generation. The account's
  in-memory session registry serializes video negotiations and records the
  highest accepted generation per share. It rejects further new IDs at 1,024
  per session with 429, while higher generations remain usable. No accepted
  generation is silently evicted. After restart obtain fresh consent and a
  new binding. A stale call ID grants no access.
- Stopping local audio playback is a client action. `POST /interrupt` cancels
  an owned run and preserves the share. Stopping video preserves audio and
  queued runs. `DELETE /api/v1/live/sessions/{call_id}` ends the call.

Subscribe to the call's `eventsUrl` with `?after={seq}` for replay. The
256-event tail contains `live.connected` and `live.video.negotiated` at the
start of an accepted share. Video events include `sessionId`, `callId`,
`shareId` and `generation`. Treat replay as history. On gaps, inspect the
current call and local consent before acting. Never log raw offer/answer
SDP, ICE credentials, local handles or media.

## Opt-in native WebRTC adapter

An embedding host can register **one independently qualified** H.264 peer
before cloning `AppState`. The host owns the loopback listener and verifies
its input, model identity, limits and stop behavior. Registration is an
operator assertion. It performs no model or camera probe.

```rust
let state = state.with_verified_local_webrtc(address, "studio-voice", limits)?;
let app = cuemesh_server::router(state);
```

`address` is a loopback `SocketAddr` with a nonzero port and `limits` is a
`cuemesh_server::live_call::video::LiveVideoLimits`. Registration applies to
the current account scope. There is no registration endpoint, client-selected
URL, environment auto-detection or implicit fallback. Select provider
`local-webrtc`, the configured voice model and `webrtc_video` with `H264`.

The following small HTTP interface belongs to the **local signaling peer**.
It makes no claims about a cloud provider's API. The host is responsible for
protecting the local listener. Any provider authorization stays server-side.

| Method | Local peer path | Request and response |
| --- | --- | --- |
| `PUT` | `/v1/webrtc/calls/{resource}?model={alias}` | The raw SDP offer is the entire `application/sdp` body. Return 200 or 201 with an `application/sdp` answer up to 64 KiB. Deadline is the shorter of 10 seconds and the share lease. |
| `PATCH` | `/v1/webrtc/calls/{resource}` | Accept `{"video":"pause"}` or `{"video":"stop"}`, preserving audio. Return 204 only after applying the change. |
| `DELETE` | `/v1/webrtc/calls/{resource}` | Release the whole peer resource idempotently, including failed or abandoned handshakes. |

The server creates an independent random resource name for each exchange.
No session, call or share ID, DCC pin, local grant, execution setting or
prompt is added to those requests. Redirects and environment proxies are
disabled. This adapter uses client-managed transcripts and peer audio.
The sender must report a lost peer through `disconnect`. CueMesh attempts
bounded cleanup, so the peer should also reclaim abandoned resources.

## What each participant receives and retains

The realtime peer receives the negotiated audio and authorized direct video
input. Its own context and retention policy apply to anything it has already
received. Stopping a share cannot erase previous frames from that context.
The local signaling adapter sends no session prompt. Other voice paths,
such as Codex audio, retain their existing prompt and history behavior.

The delegated CueMesh planner receives final utterances through the normal
turn pipeline, including the call ID, session context, execution settings and
any existing DCC binding. No frame starts a run. A transcript can itself
describe visible content and remain in conversation history. Session JPEGs
uploaded to `POST /api/v1/sessions/{id}/images` are a separate explicit
reference path. Uploading one does not attach it to every voice turn, and
share stop does not delete saved references, conversation history or runs.

## Verification boundaries

Run the offline live-call and JPEG input contracts with cached dependencies.

```sh
vx cargo test --locked --offline -p cuemesh-server --lib -- live_call::tests turn_input_wraps_validated_images_without_paths_or_external_urls
```

The loopback suite exercises the actual signaling client, both creation
routes, real HTTP response validation, stop under congestion, cancellation
and cleanup. The peer returns synthetic SDP. Tests also cover legacy and
image-only behavior, lease expiry, late events, duplicate stops, reconnect,
JPEG upload, transcript deduplication, SSE, interrupts and hang-up.

**Still unverified** are ICE/DTLS connectivity, a negotiated client track,
media sent or received, and model vision. Joint qualification requires
[Skydive](https://github.com/dcc-mcp/dcc-skydive/issues/16) and an authorized
provider. Change something unpredictable in the single test window. Keep the
answer out of audio, text, tools and separate images. Record the negotiated
track, transmitted and received media counters, and correctness of the spoken
response independently. Neither an SDP answer nor outbound bytes prove vision.

Reuse the original run ID and clock mapping from
[dcc-cua #641](https://github.com/dcc-mcp/dcc-cua/issues/641), preserving the
source benchmark evidence. Join by the session, call, share and generation.
A delegated `runId` identifies its own turn, never a synthetic frame run.

| Measurement | Evidence owner |
| --- | --- |
| Source frame age | Existing #641 capture benchmark |
| Signaling duration | `live.video.negotiated.signalingDurationMs` measures the server's monotonic backend negotiation interval only. `negotiatedAtMs` is the server's Unix timestamp at acceptance. |
| Media transport | Client and peer timestamps and counters on the shared clock mapping |
| Provider response | First relevant model response against the visual-change timestamp, separately from signaling and transport |
| Action and readback | [dcc-cua #638](https://github.com/dcc-mcp/dcc-cua/issues/638) evidence |

This repository contains no joint benchmark run or shared clock mapping.
Leave unavailable measurements unverified and keep media and secrets out of
correlation records.
