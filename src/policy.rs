use crate::config::ZilogConfig;
use crate::error::{Result, ZilogError};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::SystemTime;

/// Permission bit/action modeled after Apache Ranger (`read`, `write`, `execute`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Perm {
    Read,
    Write,
    Execute,
}

impl Perm {
    pub fn parse_list(spec: &str) -> Result<Vec<Perm>> {
        let mut out = Vec::new();
        let trimmed = spec.trim().to_ascii_lowercase();
        if trimmed.is_empty() {
            return Err(ZilogError::InvalidPath(
                "Empty permission spec (expected read, write, execute, r, w, x, or all)".into(),
            ));
        }
        // Support compact forms like "rwx", "rx", "rw" as well as comma-separated names.
        let tokens: Vec<String> = if trimmed.contains(',') {
            trimmed.split(',').map(|s| s.trim().to_string()).collect()
        } else if trimmed != "all"
            && trimmed != "read"
            && trimmed != "write"
            && trimmed != "execute"
            && trimmed != "exec"
            && trimmed.chars().all(|c| matches!(c, 'r' | 'w' | 'x'))
        {
            trimmed.chars().map(|c| c.to_string()).collect()
        } else {
            vec![trimmed]
        };

        for tok in tokens {
            if tok.is_empty() {
                continue;
            }
            match tok.as_str() {
                "r" | "read" => {
                    if !out.contains(&Perm::Read) {
                        out.push(Perm::Read);
                    }
                }
                "w" | "write" => {
                    if !out.contains(&Perm::Write) {
                        out.push(Perm::Write);
                    }
                }
                "x" | "exec" | "execute" => {
                    if !out.contains(&Perm::Execute) {
                        out.push(Perm::Execute);
                    }
                }
                "all" | "*" => {
                    for p in [Perm::Read, Perm::Write, Perm::Execute] {
                        if !out.contains(&p) {
                            out.push(p);
                        }
                    }
                }
                other => {
                    return Err(ZilogError::InvalidPath(format!(
                        "Unknown permission '{other}' (expected read/r, write/w, execute/x, or all)"
                    )));
                }
            }
        }
        if out.is_empty() {
            return Err(ZilogError::InvalidPath(
                "No valid permissions specified".into(),
            ));
        }
        Ok(out)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Perm::Read => "read",
            Perm::Write => "write",
            Perm::Execute => "execute",
        }
    }
}

/// Policy effect: `Deny` always overrides `Allow` (Apache Ranger semantics).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Effect {
    Allow,
    Deny,
}

impl Effect {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "allow" => Ok(Effect::Allow),
            "deny" => Ok(Effect::Deny),
            other => Err(ZilogError::InvalidPath(format!(
                "Invalid policy effect '{other}' (expected 'allow' or 'deny')"
            ))),
        }
    }
}

/// Optional user record for Ranger-style policies & per-user S3 credentials.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicyUser {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub s3_access_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub s3_secret_key: Option<String>,
}

/// A single Ranger-style path policy rule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicyRule {
    pub id: String,
    pub name: String,
    /// Normalized virtual path prefix without leading/trailing `/` (`""` means root `/` / all paths).
    pub path: String,
    pub effect: Effect,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub users: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<String>,
    pub perms: Vec<Perm>,
}

/// Top-level `policies.toml` store stored alongside `zilog-fs.toml`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PolicyStore {
    #[serde(default)]
    pub users: Vec<PolicyUser>,
    #[serde(default)]
    pub policies: Vec<PolicyRule>,
}

/// Caller identity evaluated against `PolicyStore`.
#[derive(Debug, Clone, Default)]
pub struct Caller<'a> {
    pub user: Option<&'a str>,
    pub uid: Option<u32>,
    pub groups: &'a [String],
}

/// Outcome of policy evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyDecision {
    /// Explicitly allowed by an `allow` rule (and not overridden by any `deny` rule).
    Allow,
    /// Denied by an explicit `deny` rule OR because policy rules cover this path without granting access.
    Deny,
    /// No policy rule covers this path at all — caller should fall back to POSIX `uid`/`gid`/`mode`.
    NoPolicy,
}

impl PolicyStore {
    pub fn policy_path(config_path: &Path) -> PathBuf {
        config_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|p| p.join("policies.toml"))
            .unwrap_or_else(|| PathBuf::from("policies.toml"))
    }

    pub fn normalize_path(path: &str) -> String {
        path.trim().trim_matches('/').to_string()
    }

    pub fn load(config_path: &Path) -> Result<Self> {
        let path = Self::policy_path(config_path);
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = fs::read_to_string(&path)?;
        let store: Self = toml::from_str(&raw)?;
        Ok(store)
    }

    pub fn save(&self, config_path: &Path) -> Result<()> {
        let path = Self::policy_path(config_path);
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let body = toml::to_string_pretty(self)?;
        let tmp = path.with_extension("toml.tmp");
        fs::write(&tmp, body)?;
        fs::rename(&tmp, &path)?;
        // Invalidate cache for this config immediately in the current process.
        if let Ok(mut guard) = policy_cache().lock() {
            guard.remove(&path);
        }
        Ok(())
    }

    /// Loads `policies.toml` using an `(mtime, len)` cache so hot-path NFS/S3 checks do no parsing
    /// unless the file changes.
    pub fn evaluate_cached(
        config_path: &Path,
        caller: &Caller<'_>,
        vpath: &str,
        perm: Perm,
    ) -> PolicyDecision {
        let path = Self::policy_path(config_path);
        let stamp = fs::metadata(&path)
            .ok()
            .map(|m| (m.modified().ok(), m.len()));
        let Some(stamp) = stamp else {
            return PolicyDecision::NoPolicy;
        };
        let mut guard = match policy_cache().lock() {
            Ok(g) => g,
            Err(_) => return PolicyDecision::NoPolicy,
        };
        let needs_reload = guard.get(&path).is_none_or(|(s, _)| *s != stamp);
        if needs_reload {
            let store = fs::read_to_string(&path)
                .ok()
                .and_then(|raw| toml::from_str::<PolicyStore>(&raw).ok())
                .unwrap_or_default();
            guard.insert(path.clone(), (stamp, store));
        }
        match guard.get(&path) {
            Some((_, store)) => store.evaluate(caller, vpath, perm),
            None => PolicyDecision::NoPolicy,
        }
    }

    /// Looks up a policy user by S3 access key (cached by `mtime`/`len`).
    pub fn find_s3_user_cached(config_path: &Path, access_key: &str) -> Option<PolicyUser> {
        let path = Self::policy_path(config_path);
        let stamp = fs::metadata(&path)
            .ok()
            .map(|m| (m.modified().ok(), m.len()))?;
        let mut guard = policy_cache().lock().ok()?;
        let needs_reload = guard.get(&path).is_none_or(|(s, _)| *s != stamp);
        if needs_reload {
            let store = fs::read_to_string(&path)
                .ok()
                .and_then(|raw| toml::from_str::<PolicyStore>(&raw).ok())
                .unwrap_or_default();
            guard.insert(path.clone(), (stamp, store));
        }
        let (_, store) = guard.get(&path)?;
        store
            .users
            .iter()
            .find(|u| u.s3_access_key.as_deref() == Some(access_key))
            .cloned()
    }

    pub fn has_any_s3_users_cached(config_path: &Path) -> bool {
        let path = Self::policy_path(config_path);
        let Some(stamp) = fs::metadata(&path)
            .ok()
            .map(|m| (m.modified().ok(), m.len()))
        else {
            return false;
        };
        let Ok(mut guard) = policy_cache().lock() else {
            return false;
        };
        let needs_reload = guard.get(&path).is_none_or(|(s, _)| *s != stamp);
        if needs_reload {
            let store = fs::read_to_string(&path)
                .ok()
                .and_then(|raw| toml::from_str::<PolicyStore>(&raw).ok())
                .unwrap_or_default();
            guard.insert(path.clone(), (stamp, store));
        }
        guard.get(&path).is_some_and(|(_, s)| {
            s.users
                .iter()
                .any(|u| u.s3_access_key.as_deref().is_some_and(|k| !k.is_empty()))
        })
    }

    pub fn path_matches(policy_path: &str, vpath: &str) -> bool {
        let pp = Self::normalize_path(policy_path);
        let vp = Self::normalize_path(vpath);
        if pp.is_empty() {
            return true;
        }
        vp == pp || vp.starts_with(&format!("{pp}/"))
    }

    fn principal_matches(&self, rule: &PolicyRule, caller: &Caller<'_>) -> bool {
        let uid_str = caller.uid.map(|u| u.to_string());
        // Direct user match (name, uid string, or wildcard "*").
        for u in &rule.users {
            if u == "*" {
                return true;
            }
            if let Some(name) = caller.user
                && u == name
            {
                return true;
            }
            if let Some(ref us) = uid_str
                && u == us
            {
                return true;
            }
        }
        // Group match (caller group names, plus any groups declared on matching `PolicyUser`).
        for g in &rule.groups {
            if g == "*" {
                return true;
            }
            if caller.groups.iter().any(|cg| cg == g) {
                return true;
            }
        }
        if let Some(pu) = self.find_matching_user(caller) {
            for g in &rule.groups {
                if pu.groups.iter().any(|pg| pg == g) {
                    return true;
                }
            }
        }
        false
    }

    pub fn find_matching_user(&self, caller: &Caller<'_>) -> Option<&PolicyUser> {
        self.users.iter().find(|u| {
            (caller.user.is_some() && caller.user == Some(u.name.as_str()))
                || (caller.uid.is_some() && caller.uid == u.uid)
        })
    }

    /// Evaluates Ranger-style policies for `(caller, vpath, perm)`.
    ///
    /// Rules:
    /// 1. If a policy covers `vpath` with `effect = deny` for `caller` and `perm` -> `Deny`.
    /// 2. Else if a policy covers `vpath` with `effect = allow` for `caller` and `perm` -> `Allow`.
    /// 3. Else if ANY policy in the store covers `vpath` -> `Deny` (default-deny for managed paths).
    /// 4. Else -> `NoPolicy` (fall back to POSIX `uid`/`gid`/`mode`).
    pub fn evaluate(&self, caller: &Caller<'_>, vpath: &str, perm: Perm) -> PolicyDecision {
        // Root (uid=0) always bypasses policies unless there is an explicit S3 user (uid=None).
        if caller.uid == Some(0) {
            return PolicyDecision::Allow;
        }
        if self.policies.is_empty() {
            return PolicyDecision::NoPolicy;
        }

        let mut path_covered = false;
        let mut allowed = false;

        for rule in &self.policies {
            if !Self::path_matches(&rule.path, vpath) {
                continue;
            }
            path_covered = true;
            if !rule.perms.contains(&perm) {
                continue;
            }
            if !self.principal_matches(rule, caller) {
                continue;
            }
            match rule.effect {
                Effect::Deny => return PolicyDecision::Deny,
                Effect::Allow => allowed = true,
            }
        }

        if allowed {
            PolicyDecision::Allow
        } else if path_covered {
            PolicyDecision::Deny
        } else {
            PolicyDecision::NoPolicy
        }
    }

    pub fn add_rule(
        &mut self,
        name: String,
        path: String,
        effect: Effect,
        users: Vec<String>,
        groups: Vec<String>,
        perms: Vec<Perm>,
    ) -> PolicyRule {
        let next_num = self
            .policies
            .iter()
            .filter_map(|p| p.id.strip_prefix("p-").and_then(|n| n.parse::<u64>().ok()))
            .max()
            .unwrap_or(0)
            + 1;
        let rule = PolicyRule {
            id: format!("p-{next_num}"),
            name,
            path: Self::normalize_path(&path),
            effect,
            users,
            groups,
            perms,
        };
        self.policies.push(rule.clone());
        rule
    }

    pub fn remove_rule(&mut self, id_or_name: &str) -> Option<PolicyRule> {
        let idx = self
            .policies
            .iter()
            .position(|p| p.id == id_or_name || p.name == id_or_name)?;
        Some(self.policies.remove(idx))
    }

    pub fn upsert_user(
        &mut self,
        name: String,
        uid: Option<u32>,
        groups: Vec<String>,
        gen_s3_key: bool,
    ) -> PolicyUser {
        if let Some(existing) = self.users.iter_mut().find(|u| u.name == name) {
            if uid.is_some() {
                existing.uid = uid;
            }
            if !groups.is_empty() {
                existing.groups = groups;
            }
            if gen_s3_key {
                let (ak, sk) = ZilogConfig::generate_s3_credentials();
                existing.s3_access_key = Some(ak);
                existing.s3_secret_key = Some(sk);
            }
            return existing.clone();
        }
        let (s3_access_key, s3_secret_key) = if gen_s3_key {
            let (ak, sk) = ZilogConfig::generate_s3_credentials();
            (Some(ak), Some(sk))
        } else {
            (None, None)
        };
        let user = PolicyUser {
            name,
            uid,
            groups,
            s3_access_key,
            s3_secret_key,
        };
        self.users.push(user.clone());
        user
    }

    pub fn remove_user(&mut self, name: &str) -> Option<PolicyUser> {
        let idx = self.users.iter().position(|u| u.name == name)?;
        Some(self.users.remove(idx))
    }
}

type CacheStamp = (Option<SystemTime>, u64);
type PolicyCacheMap = HashMap<PathBuf, (CacheStamp, PolicyStore)>;

fn policy_cache() -> &'static Mutex<PolicyCacheMap> {
    static CACHE: OnceLock<Mutex<PolicyCacheMap>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Resolves a numeric Unix UID to a username from `/etc/passwd` (cached lazily per process).
pub fn resolve_uid_name(uid: u32) -> Option<String> {
    let raw = fs::read_to_string("/etc/passwd").ok()?;
    for line in raw.lines() {
        let mut parts = line.split(':');
        let name = parts.next()?;
        let _pw = parts.next();
        let u = parts.next()?.parse::<u32>().ok()?;
        if u == uid {
            return Some(name.to_string());
        }
    }
    None
}

/// Resolves a numeric Unix GID to a group name from `/etc/group`.
pub fn resolve_gid_name(gid: u32) -> Option<String> {
    let raw = fs::read_to_string("/etc/group").ok()?;
    for line in raw.lines() {
        let mut parts = line.split(':');
        let name = parts.next()?;
        let _pw = parts.next();
        let g = parts.next()?.parse::<u32>().ok()?;
        if g == gid {
            return Some(name.to_string());
        }
    }
    None
}

/// Resolves `uid`, `gid`, and supplementary `gids` into user name and group names (including numeric strings).
pub fn resolve_caller_groups(uid: u32, gid: u32, gids: &[u32]) -> (Option<String>, Vec<String>) {
    let user = resolve_uid_name(uid);
    let mut groups = Vec::with_capacity(1 + gids.len());
    groups.push(gid.to_string());
    if let Some(gn) = resolve_gid_name(gid) {
        groups.push(gn);
    }
    for &g in gids {
        let gs = g.to_string();
        if !groups.contains(&gs) {
            groups.push(gs);
        }
        if let Some(gn) = resolve_gid_name(g)
            && !groups.contains(&gn)
        {
            groups.push(gn);
        }
    }
    // Include groups where `user` is listed as a secondary member in `/etc/group`.
    if let Some(ref uname) = user
        && let Ok(raw) = fs::read_to_string("/etc/group")
    {
        for line in raw.lines() {
            let parts: Vec<&str> = line.split(':').collect();
            if parts.len() >= 4 && parts[3].split(',').any(|m| m.trim() == uname) {
                let gn = parts[0].to_string();
                if !groups.contains(&gn) {
                    groups.push(gn);
                }
            }
        }
    }
    (user, groups)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ranger_policy_evaluation() {
        let mut store = PolicyStore::default();
        store.upsert_user(
            "alice".into(),
            Some(1001),
            vec!["finance".into()],
            false,
        );
        store.add_rule(
            "fin-rw".into(),
            "/finance".into(),
            Effect::Allow,
            vec![],
            vec!["finance".into()],
            Perm::parse_list("rwx").unwrap(),
        );
        store.add_rule(
            "audit-deny-write".into(),
            "/finance/audit".into(),
            Effect::Deny,
            vec!["alice".into()],
            vec![],
            Perm::parse_list("write").unwrap(),
        );
        store.add_rule(
            "exec-only".into(),
            "/bin/tool".into(),
            Effect::Allow,
            vec!["bob".into()],
            vec![],
            Perm::parse_list("execute").unwrap(),
        );

        let alice_groups = vec!["finance".into()];
        let alice = Caller {
            user: Some("alice"),
            uid: Some(1001),
            groups: &alice_groups,
        };
        let bob = Caller {
            user: Some("bob"),
            uid: Some(1002),
            groups: &[],
        };
        let root = Caller {
            user: Some("root"),
            uid: Some(0),
            groups: &[],
        };

        assert_eq!(store.evaluate(&alice, "/finance/a.csv", Perm::Read), PolicyDecision::Allow);
        assert_eq!(store.evaluate(&alice, "/finance/a.csv", Perm::Write), PolicyDecision::Allow);
        assert_eq!(store.evaluate(&alice, "/finance/audit/log.csv", Perm::Read), PolicyDecision::Allow);
        assert_eq!(store.evaluate(&alice, "/finance/audit/log.csv", Perm::Write), PolicyDecision::Deny);
        assert_eq!(store.evaluate(&bob, "/finance/a.csv", Perm::Read), PolicyDecision::Deny);
        assert_eq!(store.evaluate(&bob, "/bin/tool", Perm::Execute), PolicyDecision::Allow);
        assert_eq!(store.evaluate(&bob, "/bin/tool", Perm::Read), PolicyDecision::Deny);
        assert_eq!(store.evaluate(&bob, "/bin/tool", Perm::Write), PolicyDecision::Deny);
        assert_eq!(store.evaluate(&bob, "/unmanaged/file.txt", Perm::Read), PolicyDecision::NoPolicy);
        assert_eq!(store.evaluate(&root, "/finance/audit/log.csv", Perm::Write), PolicyDecision::Allow);
    }
}
