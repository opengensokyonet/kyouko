//! Connection persistence and protocol upgrade rules for HTTP/1 exchanges.

use alloc::{collections::BTreeSet, vec::Vec};
use iku_semantics::{
    connection::{ConnectionOptionError, options},
    field::{FieldName, FieldValue, list},
    protocol::{Protocol, ProtocolError},
};
use kyouko_wire::{
    fields::{Field, Fields},
    framing::Body,
    line::HttpVersion,
};
use snafu::{ResultExt, Snafu};

/// Connection-specific rules shared by the sender and receiver.
#[derive(Debug, PartialEq, Eq, Snafu)]
pub enum PolicyError {
    /// Invalid Connection token.
    #[snafu(display("invalid connection option"))]
    Option {
        /// Member and character position.
        source: ConnectionOptionError,
    },
    /// A sender or a switching response omitted the Upgrade connection option.
    #[snafu(display("missing upgrade connection option"))]
    MissingOption,
    /// Invalid protocol name or version.
    #[snafu(display("invalid upgrade protocol"))]
    Protocol {
        /// Protocol syntax.
        source: ProtocolError,
    },
    /// Missing or empty Upgrade.
    #[snafu(display("no upgrade protocol specified"))]
    MissingProtocol,
    /// Selection outside the request offer.
    #[snafu(display("protocol was not offered"))]
    Unoffered,
    /// A switch would mix request bytes and the new protocol.
    #[snafu(display("switch before end of request"))]
    UnfinishedRequest,
    /// RFC 9110 §7.8 requires 100 before 101 in this exchange.
    #[snafu(display("switch before required continue"))]
    MissingContinue,
    /// An HTTP/1.0 exchange cannot have informational responses.
    #[snafu(display("informational response in HTTP/1.0 exchange"))]
    Http10Informational,
    /// RFC 9110 §10.1.1 forbids sending this expectation without content.
    #[snafu(display("100-continue without a request body"))]
    EmptyExpectation,
    /// An Upgrade request needs HTTP/1.1.
    #[snafu(display("upgrade request requires HTTP/1.1"))]
    Http10Upgrade,
}

// RFC 9110 §7.8: protocol names are matched case-insensitively,
// protocol versions are opaque. Sort offers to bound selection work.
#[derive(PartialOrd, Ord, PartialEq, Eq)]
struct Choice {
    name: Vec<u8>,
    version: Option<Vec<u8>>,
}

/// An unmarked Upgrade may be ignored only when receiving a message
/// that does not itself switch protocols (RFC 9110 §7.8).
pub(crate) enum UpgradePolicy {
    RequireOption,
    IgnoreUnmarked,
}

pub(crate) struct Options {
    pub persist: bool,
    pub close: bool,
    pub keep_alive: bool,
    protocols: BTreeSet<Choice>,
}
impl Options {
    pub fn parse(
        version: HttpVersion,
        fields: &Fields,
        policy: UpgradePolicy,
    ) -> Result<Self, PolicyError> {
        let mut close = false;
        let mut keep_alive = false;
        let mut upgrade = false;
        for option in options(fields) {
            let option = option.context(OptionSnafu)?;
            close |= option.eq_ignore_ascii_case(b"close");
            keep_alive |= option.eq_ignore_ascii_case(b"keep-alive");
            upgrade |= option.eq_ignore_ascii_case(b"upgrade");
        }
        let mut parsed = Self {
            persist: !close && (version == HttpVersion::Http11 || keep_alive),
            close,
            keep_alive,
            protocols: BTreeSet::new(),
        };
        if !fields.contains(&FieldName::UPGRADE) {
            return Ok(parsed);
        }
        if !upgrade {
            return match policy {
                UpgradePolicy::RequireOption => Err(PolicyError::MissingOption),
                UpgradePolicy::IgnoreUnmarked => Ok(parsed),
            };
        }
        if version == HttpVersion::Http10 {
            return Ok(parsed);
        }
        for token in fields
            .get_all(&FieldName::UPGRADE)
            .flat_map(|v| list::members(v.as_bytes()))
        {
            let p = Protocol::new(token).context(ProtocolSnafu)?;
            parsed.protocols.insert(Choice {
                name: p.name().to_ascii_lowercase(),
                version: p.version().map(<[u8]>::to_vec),
            });
        }
        if parsed.protocols.is_empty() {
            return Err(PolicyError::MissingProtocol);
        }
        Ok(parsed)
    }
}

pub(crate) struct Exchange {
    pub request: Options,
    pub expect: bool,
    pub continued: bool,
}
impl Exchange {
    pub fn new(
        version: HttpVersion,
        fields: &Fields,
        policy: UpgradePolicy,
    ) -> Result<Self, PolicyError> {
        let expect = version == HttpVersion::Http11
            && fields
                .iter()
                .filter(|f| f.name.as_bytes() == b"expect")
                .flat_map(|f| list::members(f.value.as_bytes()))
                .any(|v| v.eq_ignore_ascii_case(b"100-continue"));
        Ok(Self {
            request: Options::parse(version, fields, policy)?,
            expect,
            continued: false,
        })
    }
    pub fn check_switch(
        &self,
        body: Body,
        options: &Options,
        complete: bool,
    ) -> Result<(), PolicyError> {
        if matches!(body, Body::Upgrade | Body::Tunnel) && !complete {
            return Err(PolicyError::UnfinishedRequest);
        }
        if body == Body::Upgrade {
            if options.protocols.is_empty() {
                return Err(PolicyError::MissingProtocol);
            }
            if !options.protocols.is_subset(&self.request.protocols) {
                return Err(PolicyError::Unoffered);
            }
            if self.expect && !self.continued {
                return Err(PolicyError::MissingContinue);
            }
        }
        Ok(())
    }
    pub fn information(&mut self, status: u16, options: &Options) {
        self.continued |= status == 100;
        self.request.persist &= options.persist;
    }
}
pub(crate) fn add_option(fields: &mut Fields, option: &'static str) {
    fields.append(Field {
        name: FieldName::CONNECTION,
        value: FieldValue::from_static(option).expect("static connection token"),
    })
}

// Options::parse already validated the tokens. Preserve unrelated options
// and the first close in their original field lines, including casing.
pub(crate) fn normalize_close(fields: &mut Fields) -> bool {
    let mut close = false;
    let mut changed = fields.remove_all(&FieldName::KEEP_ALIVE) != 0;
    for field in fields
        .iter_mut()
        .filter(|f| f.name == FieldName::CONNECTION)
    {
        if !close && field.value.as_bytes().eq_ignore_ascii_case(b"close") {
            close = true;
            continue;
        }
        let mut kept = Vec::new();
        let mut removed = false;
        for token in list::members(field.value.as_bytes()) {
            let is_close = token.eq_ignore_ascii_case(b"close");
            if token.eq_ignore_ascii_case(b"keep-alive") || (is_close && close) {
                removed = true;
                continue;
            }
            close |= is_close;
            if !kept.is_empty() {
                kept.push(b',');
            }
            kept.extend_from_slice(token);
        }
        if removed || kept.is_empty() {
            field.value =
                FieldValue::new(kept.into()).expect("a list of validated connection tokens");
            changed = true;
        }
    }
    if changed {
        fields.retain(|field| field.name != FieldName::CONNECTION || !field.value.is_empty());
    }
    if !close {
        add_option(fields, "close");
        return true;
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;
    use kyouko_wire::fields::parse_field;

    #[test]
    fn close_reencoding_is_needed_only_when_fields_change() {
        let mut fields = Fields::new();
        assert!(normalize_close(&mut fields));
        assert!(!normalize_close(&mut fields));

        fields.append(parse_field(b"Keep-Alive: timeout=5").unwrap());
        assert!(normalize_close(&mut fields));
        assert!(!normalize_close(&mut fields));

        fields.append(parse_field(b"Connection: x-hop, Keep-Alive, CLOSE").unwrap());
        assert!(normalize_close(&mut fields));
        assert!(!normalize_close(&mut fields));
        assert_eq!(fields.iter().last().unwrap().value.as_bytes(), b"x-hop");
    }
}
