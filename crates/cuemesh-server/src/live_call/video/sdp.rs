//! The v1 proof is one matching media section, never a codec name found
//! elsewhere in an SDP. Keep SDP borrowed and out of errors and events.
use super::*;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    SendOnly,
    RecvOnly,
    SendRecv,
    Inactive,
}

impl Direction {
    fn sends(self) -> bool {
        matches!(self, Self::SendOnly | Self::SendRecv)
    }

    fn receives(self) -> bool {
        matches!(self, Self::RecvOnly | Self::SendRecv)
    }
}

fn rejected() -> LiveCallError {
    LiveCallError::LiveVideoRejected("ambiguous or incompatible SDP media section".into())
}

fn codec_mismatch() -> LiveCallError {
    LiveCallError::LiveVideoCodecMismatch(
        "SDP must agree on the requested video codec, RTP payload type and parameters".into(),
    )
}

struct Media<'a> {
    index: usize,
    mid: Option<&'a str>,
    port: u16,
    protocol: &'a str,
    formats: Vec<&'a str>,
    direction: Direction,
    attributes: Vec<&'a str>,
}

impl Media<'_> {
    fn matches_offer(&self, offer: &Self) -> bool {
        self.index == offer.index && self.mid == offer.mid && self.protocol == offer.protocol
    }

    fn is_data_channel(&self) -> bool {
        self.port != 0
            && self.direction == Direction::SendRecv
            && self.protocol == "UDP/DTLS/SCTP"
            && self.formats == ["webrtc-datachannel"]
            && self.attributes.iter().any(|line| {
                line.strip_prefix("a=sctp-port:")
                    .and_then(|port| port.parse::<u16>().ok())
                    .is_some_and(|port| port != 0)
            })
    }
}

/// Read one m-line with its own attributes and the session direction default.
/// The v1 binding never authorizes two video tracks.
fn section<'a>(sdp: &'a str, kind: &str) -> Result<Option<Media<'a>>, LiveCallError> {
    if sdp.len() > 64 * 1024 || sdp.contains('\0') {
        return Err(rejected());
    }
    let mut session_direction = None;
    let mut media_direction = None;
    let mut found: Option<Media<'_>> = None;
    let mut index = 0;
    let mut selected = false;
    for line in sdp.lines().map(str::trim) {
        if let Some(rest) = line.strip_prefix("m=") {
            let mut fields = rest.split_ascii_whitespace();
            selected = fields.next() == Some(kind);
            if selected {
                if found.is_some() {
                    return Err(rejected());
                }
                found = Some(Media {
                    index,
                    mid: None,
                    port: fields
                        .next()
                        .and_then(|port| port.parse().ok())
                        .ok_or_else(rejected)?,
                    protocol: fields.next().ok_or_else(rejected)?,
                    formats: fields.collect(),
                    direction: session_direction.unwrap_or(Direction::SendRecv),
                    attributes: Vec::new(),
                });
            }
            index += 1;
            continue;
        }
        if index != 0 && !selected {
            continue;
        }
        let direction = match line {
            "a=sendonly" => Some(Direction::SendOnly),
            "a=recvonly" => Some(Direction::RecvOnly),
            "a=sendrecv" => Some(Direction::SendRecv),
            "a=inactive" => Some(Direction::Inactive),
            _ => None,
        };
        if let Some(direction) = direction {
            let slot = if selected {
                &mut media_direction
            } else {
                &mut session_direction
            };
            if slot.replace(direction).is_some() {
                return Err(rejected());
            }
        } else if let Some(media) = found.as_mut() {
            if let Some(mid) = line.strip_prefix("a=mid:") {
                if mid.is_empty()
                    || mid.contains(char::is_whitespace)
                    || media.mid.replace(mid).is_some()
                {
                    return Err(rejected());
                }
            }
            media.attributes.push(line);
        }
    }
    if let Some(media) = found.as_mut() {
        if sdp.lines().next().map(str::trim) != Some("v=0") {
            return Err(rejected());
        }
        if let Some(direction) = media_direction {
            media.direction = direction;
        }
    }
    Ok(found)
}

#[derive(Default)]
struct Payload<'a> {
    encoding: Option<&'a str>,
    fmtp: Option<&'a str>,
}

impl Payload<'_> {
    fn codec(&self) -> Option<&str> {
        self.encoding?.strip_suffix("/90000")
    }

    fn parameter<'a>(&'a self, key: &str, default: &'a str) -> Result<&'a str, LiveCallError> {
        let mut values = self.fmtp.unwrap_or_default().split(';').filter_map(|part| {
            let (name, value) = part.split_once('=').unwrap_or((part, ""));
            name.trim()
                .eq_ignore_ascii_case(key)
                .then_some(value.trim())
        });
        let value = values.next().unwrap_or(default);
        if value.is_empty() || values.next().is_some() {
            return Err(codec_mismatch());
        }
        Ok(value)
    }

    fn h264(&self) -> Result<H264Parameters, LiveCallError> {
        let flag = |name| match self.parameter(name, "0")? {
            "0" => Ok(false),
            "1" => Ok(true),
            _ => Err(codec_mismatch()),
        };
        let id = self.parameter("profile-level-id", "42e01f")?;
        if id.len() != 6 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(codec_mismatch());
        }
        let profile_level = u32::from_str_radix(id, 16).map_err(|_| codec_mismatch())?;
        Ok(H264Parameters {
            profile: (profile_level >> 8) as u16,
            level: profile_level as u8,
            non_interleaved: flag("packetization-mode")?,
            asymmetric: flag("level-asymmetry-allowed")?,
        })
    }
}

struct H264Parameters {
    profile: u16,
    level: u8,
    non_interleaved: bool,
    asymmetric: bool,
}

impl H264Parameters {
    fn compatible_with(&self, offer: &Self) -> bool {
        self.profile == offer.profile
            && self.non_interleaved == offer.non_interleaved
            && (self.level <= offer.level || (self.asymmetric && offer.asymmetric))
    }
}

fn payloads<'a>(media: &Media<'a>) -> Result<BTreeMap<u8, Payload<'a>>, LiveCallError> {
    if !matches!(media.protocol, "UDP/TLS/RTP/SAVPF" | "TCP/TLS/RTP/SAVPF") {
        return Err(rejected());
    }
    let mut result = BTreeMap::new();
    for format in &media.formats {
        let pt = format.parse::<u8>().map_err(|_| codec_mismatch())?;
        if pt > 127 || result.insert(pt, Payload::default()).is_some() {
            return Err(codec_mismatch());
        }
    }
    for line in &media.attributes {
        let (rtpmap, rest) = if let Some(rest) = line.strip_prefix("a=rtpmap:") {
            (true, rest)
        } else if let Some(rest) = line.strip_prefix("a=fmtp:") {
            (false, rest)
        } else {
            continue;
        };
        let (format, value) = rest
            .split_once(char::is_whitespace)
            .ok_or_else(codec_mismatch)?;
        let pt = format.parse::<u8>().map_err(|_| codec_mismatch())?;
        let Some(payload) = result.get_mut(&pt) else {
            // Stray rtpmap attributes cannot add a codec to the m-line.
            continue;
        };
        let slot = if rtpmap {
            &mut payload.encoding
        } else {
            &mut payload.fmtp
        };
        if slot.replace(value.trim()).is_some() {
            return Err(codec_mismatch());
        }
    }
    Ok(result)
}

fn sending_section(sdp: &str) -> Result<Media<'_>, LiveCallError> {
    section(sdp, "video")?
        .filter(|v| v.port != 0 && v.direction.sends())
        .ok_or_else(|| {
            LiveCallError::LiveVideoInactive("SDP offer has no sending video track".into())
        })
}

pub(super) fn validate_offer(
    sdp: &str,
    video: Option<&LiveVideoNegotiation>,
) -> Result<(), LiveCallError> {
    if let Some(req) = video.filter(|v| v.mode == LiveVideoMode::WebrtcVideo) {
        let offer = sending_section(sdp)?;
        let payloads = payloads(&offer)?;
        let mut matching = payloads.values().filter(|p| {
            p.codec()
                .is_some_and(|c| c.eq_ignore_ascii_case(&req.codec))
        });
        if !matching.any(|p| !req.codec.eq_ignore_ascii_case("H264") || p.h264().is_ok()) {
            return Err(codec_mismatch());
        }
    } else if section(sdp, "video")?.is_some_and(|v| {
        v.direction.sends() && (v.port != 0 || v.attributes.contains(&"a=bundle-only"))
    }) {
        return Err(LiveCallError::LiveVideoInvalidRequest(
            "sending video requires explicit webrtc_video negotiation".into(),
        ));
    }
    if video.is_some_and(|v| v.transport == "webrtc_datachannel")
        && !section(sdp, "application")?.is_some_and(|m| m.is_data_channel())
    {
        return Err(LiveCallError::LiveVideoInactive(
            "missing frame data channel offer".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_answer(
    offer_sdp: &str,
    answer_sdp: &str,
    video: Option<&LiveVideoNegotiation>,
) -> Result<&'static str, LiveCallError> {
    let answer = section(answer_sdp, "video")?;
    let Some(req) = video.filter(|v| v.mode == LiveVideoMode::WebrtcVideo) else {
        if answer.is_some_and(|v| v.port != 0 && v.direction.receives()) {
            return Err(rejected());
        }
        if video.is_some_and(|v| v.transport == "webrtc_datachannel") {
            let channel = section(offer_sdp, "application")?.ok_or_else(rejected)?;
            if !section(answer_sdp, "application")?
                .is_some_and(|m| m.matches_offer(&channel) && m.is_data_channel())
            {
                return Err(rejected());
            }
        }
        return Ok(if video.is_some() { "frames" } else { "none" });
    };
    let answer = answer.ok_or_else(|| {
        LiveCallError::LiveVideoInactive("provider omitted the video track".into())
    })?;
    if answer.port == 0 {
        return Err(LiveCallError::LiveVideoRejected(
            "provider rejected the video track".into(),
        ));
    }
    if !answer.direction.receives() {
        return Err(LiveCallError::LiveVideoInactive(
            "provider cannot receive video".into(),
        ));
    }
    let offer = sending_section(offer_sdp)?;
    if !answer.matches_offer(&offer) || (answer.direction.sends() && !offer.direction.receives()) {
        return Err(rejected());
    }
    let offered = payloads(&offer)?;
    let mut selected = false;
    for (pt, payload) in payloads(&answer)? {
        let source = offered.get(&pt).ok_or_else(codec_mismatch)?;
        let codec = payload.codec().ok_or_else(codec_mismatch)?;
        if !source
            .codec()
            .is_some_and(|c| c.eq_ignore_ascii_case(codec))
        {
            return Err(codec_mismatch());
        }
        if matches!(
            codec.to_ascii_lowercase().as_str(),
            "rtx" | "red" | "ulpfec" | "flexfec-03"
        ) {
            continue;
        }
        if !codec.eq_ignore_ascii_case(&req.codec)
            || (codec.eq_ignore_ascii_case("H264")
                && !payload.h264()?.compatible_with(&source.h264()?))
        {
            return Err(codec_mismatch());
        }
        selected = true;
    }
    if !selected {
        return Err(codec_mismatch());
    }
    Ok(if answer.direction == Direction::RecvOnly {
        "recvonly"
    } else {
        "sendrecv"
    })
}
