//! Which server a conformance run talks to, and as whom.
//!
//! The answer comes only from the variables named here.  Without
//! `NOETL_CONFORMANCE_REAL_CLOUD` it is a loopback emulator.  The lookup is
//! injected, so the offline tests never touch the process environment.
//! Messages name a variable and never repeat its value.

use serde_json::{json, Value};

/// Environment lookup.
pub type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

/// The opt-in: the providers to run against the real cloud, as exactly `gcs`,
/// `s3` or `gcs,s3`.  Naming one never enables the other.
pub const REAL_CLOUD: &str = "NOETL_CONFORMANCE_REAL_CLOUD";

pub const GCS_ENDPOINT: &str = "NOETL_CONFORMANCE_GCS_ENDPOINT";
pub const S3_ENDPOINT: &str = "NOETL_CONFORMANCE_S3_ENDPOINT";
pub const S3_ACCESS_KEY: &str = "NOETL_CONFORMANCE_S3_ACCESS_KEY";
pub const S3_SECRET_KEY: &str = "NOETL_CONFORMANCE_S3_SECRET_KEY";

// Separate names, so an emulator's keys are never sent to a cloud and cloud
// credentials never to an emulator.
pub const CLOUD_GCS_PROJECT: &str = "NOETL_CONFORMANCE_CLOUD_GCS_PROJECT";
pub const CLOUD_GCS_LOCATION: &str = "NOETL_CONFORMANCE_CLOUD_GCS_LOCATION";
pub const CLOUD_GCS_TOKEN: &str = "NOETL_CONFORMANCE_CLOUD_GCS_TOKEN";
pub const CLOUD_S3_REGION: &str = "NOETL_CONFORMANCE_CLOUD_S3_REGION";
pub const CLOUD_S3_ACCESS_KEY: &str = "NOETL_CONFORMANCE_CLOUD_S3_ACCESS_KEY";
pub const CLOUD_S3_SECRET_KEY: &str = "NOETL_CONFORMANCE_CLOUD_S3_SECRET_KEY";
pub const CLOUD_S3_SESSION_TOKEN: &str = "NOETL_CONFORMANCE_CLOUD_S3_SESSION_TOKEN";

/// Any of these, set to anything and even to nothing, means a CI job.
pub const CI_MARKERS: [&str; 7] = [
    "CI",
    "GITHUB_ACTIONS",
    "GITLAB_CI",
    "BUILDKITE",
    "JENKINS_URL",
    "TF_BUILD",
    "TEAMCITY_VERSION",
];

/// The only place a real GCS token may go.
pub const GCS_ORIGIN: &str = "https://storage.googleapis.com";

/// The process environment.  A value that is not Unicode still counts as set,
/// and then fails the validation of its variable.
pub fn process_env(name: &str) -> Option<String> {
    std::env::var_os(name).map(|v| v.to_string_lossy().into_owned())
}

/// The region where S3 answers 200 when an account creates a bucket that it
/// already has.  Everywhere else that is a 409, `BucketAlreadyOwnedByYou`.
const RECREATING_REGION: &str = "us-east-1";

/// A credential.  `Debug` prints `***`.
#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("***")
    }
}

#[derive(Debug, Clone)]
pub struct S3Keys {
    pub access_key: Secret,
    pub secret_key: Secret,
    pub session_token: Option<Secret>,
}

#[derive(Debug, Clone)]
pub enum Target {
    GcsEmulator {
        endpoint: String,
    },
    S3Emulator {
        endpoint: String,
        keys: S3Keys,
    },
    GcsCloud {
        project: String,
        location: String,
        token: Secret,
    },
    S3Cloud {
        region: String,
        keys: S3Keys,
    },
}

impl Target {
    pub fn gcs(env: Env<'_>) -> Result<Self, String> {
        if !real_cloud(env, "gcs", GCS_ENDPOINT)? {
            return Ok(Self::GcsEmulator {
                endpoint: loopback(env, GCS_ENDPOINT)?,
            });
        }
        Ok(Self::GcsCloud {
            // `example.com:my-project` is a valid project id.
            project: name(env, CLOUD_GCS_PROJECT, ".:-")?,
            location: name(env, CLOUD_GCS_LOCATION, "-")?,
            token: credential(env, CLOUD_GCS_TOKEN)?,
        })
    }

    pub fn s3(env: Env<'_>) -> Result<Self, String> {
        if !real_cloud(env, "s3", S3_ENDPOINT)? {
            return Ok(Self::S3Emulator {
                endpoint: loopback(env, S3_ENDPOINT)?,
                keys: S3Keys {
                    access_key: Secret::new(required(env, S3_ACCESS_KEY)?),
                    secret_key: Secret::new(required(env, S3_SECRET_KEY)?),
                    session_token: None,
                },
            });
        }
        let region = name(env, CLOUD_S3_REGION, "-")?;
        // It becomes part of the host name: `eu-west-1`, `us-gov-west-1`, not
        // `auto` or `aws-global`.
        let shaped = region.split('-').count() >= 3
            && region.split('-').all(|part| !part.is_empty())
            && region.ends_with(|c: char| c.is_ascii_digit())
            && !region.contains(|c: char| c.is_ascii_uppercase());
        if !shaped {
            return Err(format!(
                "{CLOUD_S3_REGION} is not an AWS region such as eu-west-1"
            ));
        }
        let target = Self::S3Cloud {
            region,
            keys: S3Keys {
                access_key: credential(env, CLOUD_S3_ACCESS_KEY)?,
                secret_key: credential(env, CLOUD_S3_SECRET_KEY)?,
                session_token: match set(env, CLOUD_S3_SESSION_TOKEN) {
                    Some(_) => Some(credential(env, CLOUD_S3_SESSION_TOKEN)?),
                    None => None,
                },
            },
        };
        if !target.create_is_exclusive() {
            return Err(format!(
                "{CLOUD_S3_REGION} must not be {RECREATING_REGION}: S3 answers 200 there for a \
                 bucket that the account already has, so a run could delete a bucket that is not \
                 its own; use another region, such as us-east-2"
            ));
        }
        Ok(target)
    }

    /// Whether a successful `bucket_create` proves that the bucket is new.
    /// An emulator counts: it holds nothing but test data.
    pub fn create_is_exclusive(&self) -> bool {
        !matches!(self, Self::S3Cloud { region, .. } if region == RECREATING_REGION)
    }

    pub fn is_cloud(&self) -> bool {
        matches!(self, Self::GcsCloud { .. } | Self::S3Cloud { .. })
    }

    pub fn is_gcs(&self) -> bool {
        matches!(self, Self::GcsEmulator { .. } | Self::GcsCloud { .. })
    }

    /// The step fields for `operation`.  No `endpoint` in cloud mode: the run
    /// is about the tool's own default endpoint, and
    /// [`Server`](super::server::Server) checks where that leads.
    pub fn fields(&self, operation: &str) -> Value {
        match self {
            Self::GcsEmulator { endpoint } => json!({"provider": "gcs", "endpoint": endpoint}),
            Self::S3Emulator { endpoint, keys } => {
                json!({"provider": "s3", "endpoint": endpoint, "auth": keys.auth()})
            }
            Self::GcsCloud {
                project,
                location,
                token,
            } => {
                let mut fields =
                    json!({"provider": "gcs", "auth": {"mode": "bearer", "token": token.expose()}});
                if matches!(operation, "bucket_create" | "bucket_list") {
                    fields["project"] = json!(project);
                }
                if operation == "bucket_create" {
                    fields["location"] = json!(location);
                }
                fields
            }
            Self::S3Cloud { region, keys } => {
                json!({"provider": "s3", "region": region, "auth": keys.auth()})
            }
        }
    }

    /// The host that requests for `bucket` must go to, in cloud mode.
    pub fn cloud_host(&self, bucket: Option<&str>) -> Option<String> {
        match self {
            Self::GcsCloud { .. } => Some("storage.googleapis.com".into()),
            Self::S3Cloud { region, .. } => {
                let suffix = if region.starts_with("cn-") { ".cn" } else { "" };
                let service = format!("s3.{region}.amazonaws.com{suffix}");
                Some(match bucket {
                    Some(bucket) => format!("{bucket}.{service}"),
                    None => service,
                })
            }
            _ => None,
        }
    }

    /// Every credential in use, longest first, so that replacing them one
    /// after another leaves no rest of a longer one.
    pub fn secrets(&self) -> Vec<&str> {
        let mut secrets: Vec<&str> = match self {
            Self::GcsEmulator { .. } => Vec::new(),
            Self::GcsCloud { token, .. } => vec![token.expose()],
            Self::S3Emulator { keys, .. } | Self::S3Cloud { keys, .. } => {
                [&keys.access_key, &keys.secret_key]
                    .into_iter()
                    .chain(&keys.session_token)
                    .map(Secret::expose)
                    .collect()
            }
        };
        secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
        secrets
    }
}

impl S3Keys {
    fn auth(&self) -> Value {
        let mut auth = json!({
            "mode": "static",
            "access_key_id": self.access_key.expose(),
            "secret_access_key": self.secret_key.expose(),
        });
        if let Some(token) = &self.session_token {
            auth["session_token"] = json!(token.expose());
        }
        auth
    }
}

/// Whether `provider` was opted into the real cloud.  An opt-in that is not
/// exactly right is an error, never a quiet fallback.
fn real_cloud(env: Env<'_>, provider: &str, emulator: &str) -> Result<bool, String> {
    let Some(wanted) = set(env, REAL_CLOUD) else {
        return Ok(false);
    };
    let named = match wanted.as_str() {
        "gcs" | "s3" => wanted == provider,
        "gcs,s3" => true,
        _ => return Err(format!("{REAL_CLOUD} must be 'gcs', 's3' or 'gcs,s3'")),
    };
    if !named {
        return Ok(false);
    }
    if let Some(marker) = CI_MARKERS.iter().find(|name| env(name).is_some()) {
        return Err(format!(
            "real-cloud conformance never runs in CI, and {marker} is set"
        ));
    }
    if set(env, emulator).is_some() {
        return Err(format!(
            "{REAL_CLOUD} names {provider} and {emulator} is set too; unset one"
        ));
    }
    Ok(true)
}

/// A variable's value; blank means unset.
fn set(env: Env<'_>, name: &str) -> Option<String> {
    env(name).filter(|v| !v.trim().is_empty())
}

fn required(env: Env<'_>, name: &str) -> Result<String, String> {
    set(env, name)
        .ok_or_else(|| format!("set {name}; see docs/object-store.md, \"Conformance runs\""))
}

/// ASCII letters, digits and `extra`.
fn name(env: Env<'_>, name: &str, extra: &str) -> Result<String, String> {
    let value = required(env, name)?;
    let plain = value
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || extra.contains(c));
    plain
        .then_some(value)
        .ok_or_else(|| format!("{name} has an invalid character"))
}

/// A cloud credential.  Whitespace means a wrong value, such as one with a
/// `Bearer ` prefix.
fn credential(env: Env<'_>, name: &str) -> Result<Secret, String> {
    let value = required(env, name)?;
    if !value.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(format!(
            "{name} contains whitespace or a non-ASCII character (not echoed)"
        ));
    }
    Ok(Secret(value))
}

fn loopback(env: Env<'_>, name: &str) -> Result<String, String> {
    let endpoint = required(env, name)?;
    let url = reqwest::Url::parse(&endpoint).map_err(|_| format!("{name} is not a URL"))?;
    if !matches!(
        url.host_str().unwrap_or_default(),
        "127.0.0.1" | "localhost" | "[::1]"
    ) {
        return Err(format!(
            "{name} must be a loopback endpoint: it is only for local emulators"
        ));
    }
    Ok(endpoint.trim_end_matches('/').to_string())
}
