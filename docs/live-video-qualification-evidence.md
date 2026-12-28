# Live video qualification evidence

The CueMesh server contract and controlled local peer fixtures are verified in
live-video-contract.md and live_call::tests::live_video. They prove signaling
validation, codec and generation fencing, expiration, duplicate stop handling,
reconnect rules and sanitized events.

| Fact | Current status |
|---|---|
| Skydive creates a video track | unverified |
| DCC-CUA pixels enter the track | unverified |
| Provider receives frames | unverified |
| Provider/model response is based on frames | unverified |
| #641 source-age and clock mapping | unverified |

## Qualification entry point

Run the gate only from a trusted joint harness after Skydive and the selected
provider have produced a sanitized JSON ledger.

    $env:CUE_LIVE_VIDEO_REAL_E2E = '1'
    vx python -I -B tests/e2e/live-video-qualification.py --evidence D:isolated-evidencelive-video.json

The ledger must include the same run_id, call_id, share_id, generation,
provider, clock mapping, negotiated track, sent and received frame counters,
model response and confirmed stop. It must exclude raw SDP, frames,
credentials and transcripts. The default command skips, so ordinary CI never
claims a real provider qualification.
