//! Comment-preserving edits for `uplink.toml`.
//!
//! Prompt code still builds plain `toml::Table` values. This module merges the difference
//! between the original and updated tables into a `toml_edit` document, so untouched keys,
//! comments, whitespace, and tables keep their original formatting.

use std::fs;
use std::path::Path;

use toml_edit::{Array, DocumentMut, InlineTable, Item, Table, Value as EditValue};

use super::*;
use crate::config::{Config, ensure_private_dir_0700, write_atomic_bytes_0600};

fn edit_value(value: &toml::Value) -> EditValue {
    match value {
        toml::Value::String(value) => EditValue::from(value.clone()),
        toml::Value::Integer(value) => EditValue::from(*value),
        toml::Value::Float(value) => EditValue::from(*value),
        toml::Value::Boolean(value) => EditValue::from(*value),
        toml::Value::Datetime(value) => EditValue::from(value.to_string()),
        toml::Value::Array(items) => {
            let mut array = Array::new();
            for item in items {
                array.push(edit_value(item));
            }
            EditValue::Array(array)
        }
        toml::Value::Table(table) => {
            let mut inline = InlineTable::new();
            for (key, value) in table {
                inline.insert(key, edit_value(value));
            }
            EditValue::InlineTable(inline)
        }
    }
}

fn edit_table(table: &toml::Table) -> Table {
    let mut out = Table::new();
    for (key, value) in table {
        out.insert(key, edit_item(value));
    }
    out
}

fn edit_item(value: &toml::Value) -> Item {
    match value {
        toml::Value::Table(table) => Item::Table(edit_table(table)),
        _ => Item::Value(edit_value(value)),
    }
}

fn merge_table(
    table: &mut Table,
    original: &toml::Table,
    updated: &toml::Table,
) -> Result<(), Failure> {
    for key in original.keys() {
        if !updated.contains_key(key) {
            table.remove(key);
        }
    }
    for (key, new_value) in updated {
        match (original.get(key), new_value) {
            (Some(toml::Value::Table(old_table)), toml::Value::Table(new_table)) => {
                if table.get(key).and_then(Item::as_table).is_some() {
                    let entry = table
                        .get_mut(key)
                        .and_then(Item::as_table_mut)
                        .expect("checked table above");
                    merge_table(entry, old_table, new_table)?;
                } else {
                    table.insert(key, Item::Table(edit_table(new_table)));
                }
            }
            (previous, _next) if previous == Some(new_value) => {}
            _ => {
                table.insert(key, edit_item(new_value));
            }
        }
    }
    Ok(())
}

/// Parse the current `uplink.toml` into a plain table (for diffing against prompt mutations).
pub(super) fn load_table(config_dir: &Path) -> Result<toml::Table, Failure> {
    let path = config_dir.join("uplink.toml");
    let text = fs::read_to_string(&path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    text.parse::<toml::Table>()
        .map_err(|error| format!("cannot parse {}: {error}", path.display()).into())
}

/// Apply `original -> updated` to the existing document while preserving comments and formatting,
/// validate the rendered result strictly enough to reject unknown field types, back up the
/// previous file, and write the result atomically with mode `0600`.
pub(super) fn save_with_comments(
    config_dir: &Path,
    original: &toml::Table,
    updated: &toml::Table,
    backup_existing: bool,
) -> Result<Config, Failure> {
    let path = config_dir.join("uplink.toml");
    let old_text = fs::read_to_string(&path).unwrap_or_default();
    let mut document = if old_text.trim().is_empty() {
        DocumentMut::new()
    } else {
        old_text
            .parse::<DocumentMut>()
            .map_err(|error| format!("cannot parse {}: {error}", path.display()))?
    };
    merge_table(document.as_table_mut(), original, updated)?;
    let rendered = document.to_string();
    let report = Config::parse_str(&rendered)
        .map_err(|error| format!("updated uplink.toml failed validation: {error}"))?;
    ensure_private_dir_0700(config_dir)?;
    if backup_existing && path.exists() {
        let backup = config_dir.join("uplink.toml.bak");
        write_atomic_bytes_0600(&backup, old_text.as_bytes())
            .map_err(|error| format!("cannot back up {}: {error}", backup.display()))?;
    }
    write_atomic_bytes_0600(&path, rendered.as_bytes())
        .map_err(|error| format!("cannot write {}: {error}", path.display()))?;
    Ok(report.config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn merges_changes_while_preserving_comments_backup_and_mode() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-config-doc-{}-{}",
            std::process::id(),
            crate::util::now_millis()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("uplink.toml");
        let original_text = "# top-level comment\ncluster = \"sparks\"\n\n# notify table comment\n[notify]\nntfy_url = \"http://192.0.2.10:8080/chaldea\"\non_start_failure = true\n";
        std::fs::write(&path, original_text).unwrap();
        let original: toml::Table = original_text.parse().unwrap();
        let mut updated = original.clone();
        updated.insert(
            "schema_version".into(),
            toml::Value::Integer(i64::from(crate::config::CURRENT_SCHEMA_VERSION)),
        );
        updated
            .get_mut("notify")
            .and_then(toml::Value::as_table_mut)
            .unwrap()
            .insert("on_start_failure".into(), toml::Value::Boolean(false));
        updated.insert(
            "notification_test".into(),
            toml::Value::String("value".into()),
        );
        save_with_comments(&dir, &original, &updated, true).unwrap();
        let rendered = std::fs::read_to_string(&path).unwrap();
        assert!(rendered.contains("# top-level comment"), "{rendered}");
        assert!(rendered.contains("# notify table comment"), "{rendered}");
        assert!(rendered.contains("schema_version = 1"), "{rendered}");
        assert!(rendered.contains("on_start_failure = false"), "{rendered}");
        assert!(
            rendered.contains("notification_test = \"value\""),
            "{rendered}"
        );
        assert!(
            rendered.contains("ntfy_url = \"http://192.0.2.10:8080/chaldea\""),
            "{rendered}"
        );
        let backup = dir.join("uplink.toml.bak");
        assert_eq!(std::fs::read_to_string(&backup).unwrap(), original_text);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(&backup).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
