//! Schema diffing and migration planning (`dimedb diff` / `dimedb plan`).

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::schema::{Schema, TableDef, VariantDef};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Severity {
    /// Safe without an upgrade handler.
    Additive,
    /// Requires human/PR review (e.g. invariant added or changed).
    Review,
    /// Changes the on-disk wire format: requires bumping `app.version` and
    /// writing `upgrade_state` / `upgrade_reply` after a clean `Engine::close`.
    Breaking,
}

impl Severity {
    pub fn label(self) -> &'static str {
        match self {
            Severity::Additive => "ADDITIVE",
            Severity::Review => "REVIEW",
            Severity::Breaking => "BREAKING",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaChange {
    pub severity: Severity,
    pub target: String,
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaDiff {
    pub old_version: u32,
    pub new_version: u32,
    pub old_fingerprint: u64,
    pub new_fingerprint: u64,
    pub changes: Vec<SchemaChange>,
}

impl SchemaDiff {
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }

    pub fn has_breaking(&self) -> bool {
        self.changes
            .iter()
            .any(|c| c.severity == Severity::Breaking)
    }

    pub fn has_review(&self) -> bool {
        self.changes.iter().any(|c| c.severity == Severity::Review)
    }

    /// Renders a PR-friendly Markdown migration plan.
    pub fn render_plan(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(out, "# dimeDB Schema Plan");
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "- **Version:** {} -> {}",
            self.old_version, self.new_version
        );
        let _ = writeln!(
            out,
            "- **Fingerprint:** `{:#018x}` -> `{:#018x}`",
            self.old_fingerprint, self.new_fingerprint
        );
        let verdict = if self.is_empty() {
            "NO CHANGES"
        } else if self.has_breaking() {
            if self.new_version > self.old_version {
                "BREAKING (version bumped — requires clean `Engine::close` and `upgrade_state`/`upgrade_reply`)"
            } else {
                "BREAKING (ERROR: `app.version` must be bumped before deploying)"
            }
        } else if self.has_review() {
            "REVIEW REQUIRED (invariants or settings changed)"
        } else {
            "SAFE (additive changes only)"
        };
        let _ = writeln!(out, "- **Verdict:** {verdict}");
        let _ = writeln!(out);

        if self.changes.is_empty() {
            let _ = writeln!(out, "No schema differences detected.");
            return out;
        }

        let _ = writeln!(out, "| Severity | Target | Change |");
        let _ = writeln!(out, "|---|---|---|");
        for c in &self.changes {
            let _ = writeln!(out, "| {} | `{}` | {} |", c.severity.label(), c.target, c.description);
        }
        out
    }
}

pub fn diff(old: &Schema, new: &Schema) -> SchemaDiff {
    let mut changes = Vec::new();

    // 1. Tables
    let old_tables: BTreeMap<&str, &TableDef> =
        old.tables.iter().map(|t| (t.name.as_str(), t)).collect();
    let new_tables: BTreeMap<&str, &TableDef> =
        new.tables.iter().map(|t| (t.name.as_str(), t)).collect();

    for (&name, &old_t) in &old_tables {
        match new_tables.get(name) {
            None => changes.push(SchemaChange {
                severity: Severity::Breaking,
                target: format!("table.{name}"),
                description: format!("removed table `{name}` (tag {})", old_t.tag),
            }),
            Some(&new_t) => diff_table(old_t, new_t, &mut changes),
        }
    }
    for (&name, &new_t) in &new_tables {
        if !old_tables.contains_key(name) {
            changes.push(SchemaChange {
                severity: Severity::Additive,
                target: format!("table.{name}"),
                description: format!(
                    "added table `{name}` (tag {}, key `{}`)",
                    new_t.tag, new_t.key
                ),
            });
        }
    }

    // 2. Commands and Replies
    diff_variants("command", &old.commands, &new.commands, &mut changes);
    diff_variants("reply", &old.replies, &new.replies, &mut changes);

    // 3. Invariants
    for inv in &old.invariants {
        if !new.invariants.contains(inv) {
            changes.push(SchemaChange {
                severity: Severity::Review,
                target: "invariants".into(),
                description: format!("removed or changed invariant: {inv:?}"),
            });
        }
    }
    for inv in &new.invariants {
        if !old.invariants.contains(inv) {
            changes.push(SchemaChange {
                severity: Severity::Review,
                target: "invariants".into(),
                description: format!("added invariant: {inv:?}"),
            });
        }
    }

    // 4. Limits
    if old.limits.retry_window_ms.is_some() && new.limits.retry_window_ms.is_none() {
        changes.push(SchemaChange {
            severity: Severity::Breaking,
            target: "limits.retry_window_ms".into(),
            description: "removed retry_window_ms (databases with forgotten IDs cannot reopen without a retry window)".into(),
        });
    } else if old.limits != new.limits {
        changes.push(SchemaChange {
            severity: Severity::Additive,
            target: "limits".into(),
            description: "updated runtime limits".into(),
        });
    }

    SchemaDiff {
        old_version: old.app.version,
        new_version: new.app.version,
        old_fingerprint: old.fingerprint(),
        new_fingerprint: new.fingerprint(),
        changes,
    }
}

fn diff_table(old: &TableDef, new: &TableDef, changes: &mut Vec<SchemaChange>) {
    let target = format!("table.{}", old.name);
    if old.tag != new.tag {
        changes.push(SchemaChange {
            severity: Severity::Breaking,
            target: target.clone(),
            description: format!("tag changed from {} to {}", old.tag, new.tag),
        });
    }
    if old.key != new.key {
        changes.push(SchemaChange {
            severity: Severity::Breaking,
            target: target.clone(),
            description: format!("key type changed from `{}` to `{}`", old.key, new.key),
        });
    }
    if old.index != new.index {
        changes.push(SchemaChange {
            severity: Severity::Additive,
            target: format!("{target}.index"),
            description: "secondary index changed (rebuilt on open, not stored on disk)".into(),
        });
    }

    // Compare fields positionally (wire format encodes fields in declaration order).
    let common = old.fields.len().min(new.fields.len());
    for i in 0..common {
        let of = &old.fields[i];
        let nf = &new.fields[i];
        if of.name != nf.name || of.ty != nf.ty {
            changes.push(SchemaChange {
                severity: Severity::Breaking,
                target: format!("{target}.{}", of.name),
                description: format!(
                    "field #{i} changed from `{}: {}` to `{}: {}`",
                    of.name, of.ty, nf.name, nf.ty
                ),
            });
        }
    }
    if new.fields.len() < old.fields.len() {
        for of in &old.fields[new.fields.len()..] {
            changes.push(SchemaChange {
                severity: Severity::Breaking,
                target: format!("{target}.{}", of.name),
                description: format!("removed field `{}: {}`", of.name, of.ty),
            });
        }
    } else if new.fields.len() > old.fields.len() {
        for nf in &new.fields[old.fields.len()..] {
            if let Some(default) = &nf.default {
                changes.push(SchemaChange {
                    severity: Severity::Additive,
                    target: format!("{target}.{}", nf.name),
                    description: format!(
                        "added trailing field `{}: {}` with default `{default}`",
                        nf.name, nf.ty
                    ),
                });
            } else {
                changes.push(SchemaChange {
                    severity: Severity::Breaking,
                    target: format!("{target}.{}", nf.name),
                    description: format!(
                        "added field `{}: {}` without a default value",
                        nf.name, nf.ty
                    ),
                });
            }
        }
    }
}

fn diff_variants(
    kind: &str,
    old: &[VariantDef],
    new: &[VariantDef],
    changes: &mut Vec<SchemaChange>,
) {
    let old_map: BTreeMap<&str, &VariantDef> = old.iter().map(|v| (v.name.as_str(), v)).collect();
    let new_map: BTreeMap<&str, &VariantDef> = new.iter().map(|v| (v.name.as_str(), v)).collect();

    for (&name, &ov) in &old_map {
        match new_map.get(name) {
            None => changes.push(SchemaChange {
                severity: Severity::Breaking,
                target: format!("{kind}.{name}"),
                description: format!("removed {kind} variant `{name}` (tag {})", ov.tag),
            }),
            Some(&nv) => {
                if ov.tag != nv.tag {
                    changes.push(SchemaChange {
                        severity: Severity::Breaking,
                        target: format!("{kind}.{name}"),
                        description: format!("tag changed from {} to {}", ov.tag, nv.tag),
                    });
                }
                if ov.fields != nv.fields {
                    changes.push(SchemaChange {
                        severity: Severity::Breaking,
                        target: format!("{kind}.{name}"),
                        description: format!("{kind} variant `{name}` fields changed"),
                    });
                }
            }
        }
    }
    for (&name, &nv) in &new_map {
        if !old_map.contains_key(name) {
            changes.push(SchemaChange {
                severity: Severity::Additive,
                target: format!("{kind}.{name}"),
                description: format!("added {kind} variant `{name}` (tag {})", nv.tag),
            });
        }
    }
}
