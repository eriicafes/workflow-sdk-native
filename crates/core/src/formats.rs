//! The payload formats a run reads, as the Workflow SDK detects them from
//! the `@workflow/core` release and the Node.js version its execution
//! context records (`getRunCapabilities`). A payload written into another
//! run uses only the formats that run reads.

use crate::envelope::Compression;
use crate::protocol::pure::Codec;

/// The spec version from which payloads are compressed.
const SPEC_VERSION_COMPRESSION: u32 = 5;

/// The release that reads payloads encrypted with the run's key, `encr`.
const ENCRYPTED_SINCE: &str = "4.2.0-beta.64";
/// The release that reads gzip and zstd payloads.
const COMPRESSED_SINCE: &str = "5.0.0-beta.18";

/// The payload formats a run reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RunFormats {
    /// Payloads encrypted with the run's key.
    pub encrypted: bool,
    /// gzip payloads.
    pub gzip: bool,
    /// zstd payloads, which need Node.js `^22.15.0 || >=23.8.0`.
    pub zstd: bool,
}

/// The formats a run reads, from the `workflowCoreVersion` and
/// `nodeVersion` its execution context records: none beyond plain devalue
/// without a valid release, and zstd only with a valid Node.js version
/// that has it.
pub fn run_formats(workflow_core_version: &str, node_version: &str) -> RunFormats {
    let Some(core) = Version::parse(workflow_core_version) else {
        return RunFormats::default();
    };
    let since = |release: &str| core >= Version::parse(release).expect("a valid release");
    let compressed = since(COMPRESSED_SINCE);
    RunFormats {
        encrypted: since(ENCRYPTED_SINCE),
        gzip: compressed,
        zstd: compressed && node_has_zstd(node_version),
    }
}

/// The compression of a payload written into a run of `spec_version` that
/// reads `formats`, under the host's `codec`: none before spec version 5
/// or when the run reads no compressed format, gzip when it reads gzip
/// only, and otherwise the host's codec.
pub fn compression_for(spec_version: u32, formats: RunFormats, codec: Codec) -> Compression {
    match codec {
        _ if spec_version < SPEC_VERSION_COMPRESSION || !formats.gzip => Compression::None,
        Codec::None => Compression::None,
        Codec::Zstd if formats.zstd => Compression::Zstd,
        Codec::Zstd | Codec::Gzip => Compression::Gzip,
    }
}

/// Reports whether a Node.js version decodes zstd: `^22.15.0 || >=23.8.0`,
/// a prerelease matching neither.
fn node_has_zstd(node_version: &str) -> bool {
    let Some(node) = Version::parse(node_version) else {
        return false;
    };
    if !node.pre.is_empty() {
        return false;
    }
    let (major, minor, _) = node.core;
    (major == 22 && minor >= 15) || node.core >= (23, 8, 0)
}

/// A semantic version, compared as semver orders them: its core, then a
/// prerelease before the release.
#[derive(Debug, PartialEq, Eq)]
struct Version {
    core: (u64, u64, u64),
    pre: Vec<Identifier>,
}

/// A prerelease identifier: numbers order numerically and before words.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Identifier {
    Number(u64),
    Word(String),
}

impl Version {
    /// Parses `major.minor.patch`, with an optional `v` or `=` before it,
    /// a `-` prerelease and a `+` build, which orders nothing.
    fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        let text = text
            .strip_prefix('=')
            .unwrap_or(text)
            .trim_start_matches(['v', 'V']);
        let text = text.split_once('+').map_or(text, |(version, _)| version);
        let (core, pre) = match text.split_once('-') {
            Some((core, pre)) => (core, Some(pre)),
            None => (text, None),
        };
        let mut parts = core.split('.').map(number);
        let core = (parts.next()??, parts.next()??, parts.next()??);
        if parts.next().is_some() {
            return None;
        }
        let pre = match pre {
            None => Vec::new(),
            Some(pre) => pre
                .split('.')
                .map(|part| match part {
                    "" => None,
                    part if part.bytes().all(|b| b.is_ascii_digit()) => {
                        number(part).map(Identifier::Number)
                    }
                    part if part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') => {
                        Some(Identifier::Word(part.to_owned()))
                    }
                    _ => None,
                })
                .collect::<Option<_>>()?,
        };
        Some(Version { core, pre })
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Version {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.core
            .cmp(&other.core)
            .then_with(|| match (self.pre.is_empty(), other.pre.is_empty()) {
                (true, true) => std::cmp::Ordering::Equal,
                (true, false) => std::cmp::Ordering::Greater,
                (false, true) => std::cmp::Ordering::Less,
                (false, false) => self.pre.cmp(&other.pre),
            })
    }
}

/// A version number: digits without a leading zero.
fn number(text: &str) -> Option<u64> {
    if text.is_empty() || (text.len() > 1 && text.starts_with('0')) {
        return None;
    }
    if !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_a_runs_formats_as_the_sdk_does() {
        let none = RunFormats::default();
        assert_eq!(run_formats("", "24.0.0"), none);
        assert_eq!(run_formats("latest", "24.0.0"), none);
        assert_eq!(
            run_formats("4.2.0-beta.63", ""),
            RunFormats {
                encrypted: false,
                ..none
            }
        );
        assert_eq!(
            run_formats("4.2.0-beta.64", ""),
            RunFormats {
                encrypted: true,
                ..none
            }
        );
        assert_eq!(
            run_formats("5.0.0-beta.17", "24.0.0"),
            RunFormats {
                encrypted: true,
                ..none
            }
        );
        assert_eq!(
            run_formats("5.13.2", ""),
            RunFormats {
                encrypted: true,
                gzip: true,
                zstd: false
            }
        );
        for (node, zstd) in [
            ("22.14.9", false),
            ("22.15.0", true),
            ("v22.20.1", true),
            ("23.7.0", false),
            ("23.8.0", true),
            ("24.0.0-pre", false),
            ("24.12.0", true),
            ("22", false),
        ] {
            assert_eq!(run_formats("5.0.0-beta.18", node).zstd, zstd, "{node}");
        }
    }

    #[test]
    fn chooses_the_compression_a_run_reads() {
        let gzip = run_formats("5.13.2", "");
        let zstd = run_formats("5.13.2", "24.0.0");
        assert_eq!(compression_for(4, zstd, Codec::Zstd), Compression::None);
        assert_eq!(
            compression_for(9, RunFormats::default(), Codec::Zstd),
            Compression::None
        );
        assert_eq!(compression_for(9, gzip, Codec::Zstd), Compression::Gzip);
        assert_eq!(compression_for(9, zstd, Codec::Zstd), Compression::Zstd);
        assert_eq!(compression_for(9, zstd, Codec::Gzip), Compression::Gzip);
        assert_eq!(compression_for(9, zstd, Codec::None), Compression::None);
    }
}
