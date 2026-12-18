//! Comment-preserving edits for `uplink.toml`.
//!
//! Prompt code still builds plain `toml::Table` values. This module merges the difference
//! between the original and updated tables into a `toml_edit` document, so untouched keys,
//! comments, whitespace, and tables keep their original formatting.

use std::fs;
use std::path::Path;

use toml_edit::{Array, ArrayOfTables, DocumentMut, InlineTable, Item, Table, Value as EditValue};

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

fn is_array_of_tables(items: &[toml::Value]) -> bool {
    !items.is_empty()
        && items
            .iter()
            .all(|item| matches!(item, toml::Value::Table(_)))
}

fn edit_array_of_tables(items: &[toml::Value]) -> ArrayOfTables {
    let mut tables = ArrayOfTables::new();
    for item in items {
        if let toml::Value::Table(table) = item {
            tables.push(edit_table(table));
        }
    }
    tables
}

fn edit_item(value: &toml::Value) -> Item {
    match value {
        toml::Value::Table(table) => Item::Table(edit_table(table)),
        toml::Value::Array(items) if is_array_of_tables(items) => {
            Item::ArrayOfTables(edit_array_of_tables(items))
        }
        _ => Item::Value(edit_value(value)),
    }
}

fn row_name(table: &toml::Table) -> Option<&str> {
    table.get("name").and_then(toml::Value::as_str)
}

fn edit_row_name(table: &Table) -> Option<&str> {
    table.get("name").and_then(Item::as_str)
}

fn copy_unpositioned(table: &Table) -> Table {
    let mut copy = Table::new();
    *copy.decor_mut() = table.decor().clone();
    for (key, item) in table.iter() {
        let Some((formatted, _)) = table.get_key_value(key) else {
            continue;
        };
        let item = match item {
            Item::Table(nested) => Item::Table(copy_unpositioned(nested)),
            Item::ArrayOfTables(nested) => {
                let mut copy = ArrayOfTables::new();
                for table in nested.iter() {
                    copy.push(copy_unpositioned(table));
                }
                Item::ArrayOfTables(copy)
            }
            other => other.clone(),
        };
        copy.insert_formatted(formatted, item);
    }
    copy
}

fn merge_array_of_tables(
    existing: &mut ArrayOfTables,
    original: &[toml::Value],
    updated: &[toml::Value],
) -> Result<(), Failure> {
    let mut next = ArrayOfTables::new();
    for new_row in updated.iter().filter_map(toml::Value::as_table) {
        let reused = row_name(new_row).and_then(|name| {
            let old = original
                .iter()
                .filter_map(toml::Value::as_table)
                .find(|old| row_name(old) == Some(name))?;
            let doc = existing
                .iter()
                .find(|row| edit_row_name(row) == Some(name))?;
            Some((old, doc))
        });
        let table = match reused {
            Some((old, doc)) => {
                // Copy decor and formatted keys but not the document position, so rows render in
                // array order rather than in the old document's position order.
                let mut table = copy_unpositioned(doc);
                merge_table(&mut table, old, new_row)?;
                table
            }
            None => edit_table(new_row),
        };
        next.push(table);
    }
    *existing = next;
    Ok(())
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
            (Some(toml::Value::Array(old_items)), toml::Value::Array(new_items))
                if old_items != new_items
                    && is_array_of_tables(old_items)
                    && is_array_of_tables(new_items) =>
            {
                if let Some(tables) = table.get_mut(key).and_then(Item::as_array_of_tables_mut) {
                    merge_array_of_tables(tables, old_items, new_items)?;
                } else {
                    table.insert(key, Item::ArrayOfTables(edit_array_of_tables(new_items)));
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
pub(crate) fn load_table(config_dir: &Path) -> Result<toml::Table, Failure> {
    let path = config_dir.join("uplink.toml");
    let text = fs::read_to_string(&path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    text.parse::<toml::Table>()
        .map_err(|error| format!("cannot parse {}: {error}", path.display()).into())
}

/// Apply `original -> updated` to the existing document while preserving comments and formatting,
/// validate the rendered result strictly enough to reject unknown field types, back up the
/// previous file, and write the result atomically with mode `0600`.
pub(crate) fn save_with_comments(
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

    #[test]
    fn preserves_commented_arrays_of_tables_when_one_row_changes() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-config-doc-aot-{}-{}",
            std::process::id(),
            crate::util::now_millis()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("uplink.toml");
        let original_text = "# top-level comment\n\
            schema_version = 1\n\
            \n\
            # recipe sources\n\
            [[catalog.recipes]]\n\
            # main source comment\n\
            name = \"main\"\n\
            repo = \"local-inference-lab/hyperflare-recipes\"\n\
            branch = \"main\"\n\
            \n\
            [[catalog.recipes]]\n\
            # fork row comment\n\
            name = \"fork\"\n\
            local_path = \"/srv/recipes\"\n\
            branch = \"main\"\n";
        std::fs::write(&path, original_text).unwrap();
        let original: toml::Table = original_text.parse().unwrap();
        let mut updated = original.clone();
        let recipes = updated
            .get_mut("catalog")
            .and_then(toml::Value::as_table_mut)
            .and_then(|catalog| catalog.get_mut("recipes"))
            .and_then(toml::Value::as_array_mut)
            .unwrap();
        recipes[1]
            .as_table_mut()
            .unwrap()
            .insert("branch".into(), toml::Value::String("dev".into()));
        save_with_comments(&dir, &original, &updated, true).unwrap();
        let rendered = std::fs::read_to_string(&path).unwrap();
        assert!(rendered.contains("# top-level comment"), "{rendered}");
        assert!(rendered.contains("# recipe sources"), "{rendered}");
        assert!(rendered.contains("# main source comment"), "{rendered}");
        assert!(rendered.contains("# fork row comment"), "{rendered}");
        assert!(
            rendered.matches("[[catalog.recipes]]").count() == 2,
            "{rendered}"
        );
        assert!(!rendered.contains("recipes = ["), "{rendered}");
        let parsed = Config::parse_str(&rendered).unwrap();
        assert_eq!(parsed.config.catalog.recipes[0].branch, "main");
        assert_eq!(parsed.config.catalog.recipes[1].branch, "dev");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn copied_reused_rows_drop_nested_table_positions() {
        let text = "[[thing]]\nname = \"a\"\n[thing.sub]\nv = 1\n\n\
                    [[thing]]\nname = \"b\"\n[thing.sub]\nv = 2\n";
        let document: DocumentMut = text.parse().unwrap();
        let tables = document
            .as_table()
            .get("thing")
            .and_then(Item::as_array_of_tables)
            .unwrap();
        let first = copy_unpositioned(tables.get(0).unwrap());
        let second = copy_unpositioned(tables.get(1).unwrap());
        let mut reordered = ArrayOfTables::new();
        reordered.push(second);
        reordered.push(first);
        let mut output = DocumentMut::new();
        output
            .as_table_mut()
            .insert("thing", Item::ArrayOfTables(reordered));
        let rendered = output.to_string();
        let parsed: toml::Table = rendered.parse().unwrap_or_else(|error| {
            panic!("duplicate/misplaced nested table:\n{rendered}\n{error}")
        });
        let rows = parsed["thing"].as_array().unwrap();
        assert_eq!(rows[0]["name"].as_str(), Some("b"));
        assert_eq!(rows[0]["sub"]["v"].as_integer(), Some(2));
        assert_eq!(rows[1]["name"].as_str(), Some("a"));
        assert_eq!(rows[1]["sub"]["v"].as_integer(), Some(1));
    }
}
