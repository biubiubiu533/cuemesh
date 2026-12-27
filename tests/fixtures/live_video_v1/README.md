# Shared live video v1 fixtures

Use these JSON files in CueMesh and DCC Buddy client contract tests. All
names, capabilities, offers, answers and diagnostic markers are synthetic.
An entry with `verified: true` models a controlled adapter. It provides no
evidence of access to a named provider or of model vision.

All files carry `schemaVersion: 1`. See the
[wire contract](../../../docs/live-video-contract.md) for sender obligations
and the split between signaling, direct media and external qualification.

The loopback integration test uses `local_webrtc_h264_offer`. Its
`local_webrtc_h264` answer includes the complete `clientReceipt` delivered
under `liveVideo`. Replace the sample call ID and timestamps with live values.
The server also returns that call ID at the top level.

- `capabilities.json` contains named `liveVideoV1` profiles for
  `GET /api/v1/live/config`. For `legacy_omitted` omit the entire property.
- In `request.json` post each `request` to its `route`. Select
  `capabilityProfile` and `answerProfile` from the two profile maps.
  Compare the returned `liveVideo` against the expected fields. The generated
  `callId` must equal the top-level ID. An active receipt must also contain
  effective limits, `negotiatedAtMs` and a bounded future `expiresAtMs`.
- `answer.json` contains **upstream** signaling answers. Only the synthetic
  `frameInputConfirmed` adapter also acknowledges the exact frame binding.
  Neither an audio answer nor SCTP alone enables `image_frames`.
- `rejection.json` defaults to `/api/v1/live/sessions` unless a route is
  specified. Check `expectStatus`, `expectCode`, optional `expectProviderCalled`,
  absence of a ready receipt and exclusion of every `mustNotEcho` value.
- In `stop.json` start a fresh `webrtc_video_h264_offer` for each case.
  Send `patch` to `/api/v1/live/sessions/{callId}`. For the duplicate case
  first apply the same stop once. Expect exactly one stopped event and one
  peer request. When `holdPeerAck` is true, leave the command pending past
  500 ms. Check `expectAckMode` for the distinction between `local_fenced`
  and `peer_ack`.

Use a fresh client binding after a stop or reconnect. Do not send pixels
while testing against an older server that ignores the extension.
