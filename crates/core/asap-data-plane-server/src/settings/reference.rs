//! Generates the tables of `docs/cli-reference/configuration.md` from
//! [`Settings`]' own definition: each key with its default and its doc
//! comment. The test fails when the committed page differs; with
//! `UPDATE_CLI_REFERENCE=1` it rewrites the page's generated region.

use std::path::Path;

use schemars::schema::{RootSchema, Schema, SchemaObject, SingleOrVec};

use super::Settings;

const PAGE: &str = "docs/cli-reference/configuration.md";
const REGION_START: &str = "<!-- generated:start asapdb.yaml -->";
const REGION_END: &str = "<!-- generated:end -->";

/// `schema` itself, or the definition it refers to: directly, as the one
/// member of `allOf` (a field with its own doc comment), or as the first of
/// `anyOf` (an optional field, whose other member is `null`).
fn resolve<'a>(root: &'a RootSchema, schema: &'a Schema) -> &'a SchemaObject {
    let Schema::Object(object) = schema else {
        panic!("a setting without a type");
    };
    if let Some(reference) = &object.reference {
        let name = reference.rsplit('/').next().unwrap();
        return resolve(root, &root.definitions[name]);
    }
    let subschemas = object.subschemas.as_ref();
    match subschemas.and_then(|s| s.all_of.as_ref().or(s.any_of.as_ref())) {
        Some(of) => resolve(root, &of[0]),
        None => object,
    }
}

fn description(schema: &SchemaObject) -> String {
    let text = schema
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.description.clone())
        .unwrap_or_default();
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    line.replace('|', "\\|")
}

/// The variants of a setting chosen by `type`, each with its name.
fn variants(schema: &SchemaObject) -> Vec<(String, &SchemaObject)> {
    let one_of = schema.subschemas.as_ref().and_then(|s| s.one_of.as_ref());
    one_of
        .into_iter()
        .flatten()
        .filter_map(|variant| {
            let Schema::Object(variant) = variant else {
                return None;
            };
            let tag = variant.object.as_ref()?.properties.get("type")?;
            let name = tag.clone().into_object().enum_values?[0]
                .as_str()?
                .to_owned();
            Some((name, variant))
        })
        .collect()
}

/// The default column of a key.
fn default_of(required: bool, schema: &SchemaObject) -> String {
    if required {
        return "required".into();
    }
    match schema.metadata.as_ref().and_then(|m| m.default.as_ref()) {
        None | Some(serde_json::Value::Null) => String::new(),
        Some(value) => match value.as_str() {
            Some(text) => format!("`{text}`"),
            None => format!("`{value}`"),
        },
    }
}

/// The table of `group`'s own keys under `title`, then a table for each
/// group of settings in it and each `type` a key can have.
fn render(root: &RootSchema, title: &str, group: &SchemaObject, out: &mut String) {
    let mut rows = String::new();
    let mut nested = String::new();
    let object = group.object.as_ref().expect("a group of settings");
    for (key, schema) in &object.properties {
        let Schema::Object(field) = schema else {
            unreachable!("a setting without a type");
        };
        // The tag of a variant, which the table's title names.
        if key == "type" && field.enum_values.is_some() {
            continue;
        }
        let mut target = resolve(root, schema);
        if let Some(SingleOrVec::Single(item)) =
            target.array.as_ref().and_then(|a| a.items.as_ref())
        {
            target = resolve(root, item);
        }
        if target.object.is_some() && variants(target).is_empty() {
            render(root, &format!("`{key}`"), target, &mut nested);
            continue;
        }
        rows.push_str(&format!(
            "| `{key}` | {} | {} |\n",
            default_of(object.required.contains(key), field),
            description(field)
        ));
        for (name, variant) in variants(target) {
            render(
                root,
                &format!("`{key}`, `type: {name}`"),
                variant,
                &mut nested,
            );
        }
    }
    out.push_str(&format!("\n### {title}\n"));
    let about = description(group);
    if !about.is_empty() && title != "Top level" {
        out.push_str(&format!("\n{about}\n"));
    }
    if !rows.is_empty() {
        out.push_str(&format!(
            "\n| Key | Default | Description |\n|---|---|---|\n{rows}"
        ));
    }
    out.push_str(&nested);
}

/// The committed page's tables are the ones [`Settings`] renders
/// (`UPDATE_CLI_REFERENCE=1` rewrites them).
#[test]
fn cli_reference_matches_the_settings() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../..")
        .join(PAGE);
    let committed = std::fs::read_to_string(&path).unwrap();
    let start = committed.find(REGION_START).expect("the page has a region") + REGION_START.len();
    let end = start
        + committed[start..]
            .find(REGION_END)
            .expect("the region ends");
    let root = schemars::schema_for!(Settings);
    let mut tables = String::new();
    render(&root, "Top level", &root.schema, &mut tables);
    let rendered = format!("{}\n{tables}\n{}", &committed[..start], &committed[end..]);
    if rendered == committed {
        return;
    }
    if std::env::var_os("UPDATE_CLI_REFERENCE").is_some_and(|value| value == "1") {
        return std::fs::write(&path, rendered).unwrap();
    }
    panic!(
        "{PAGE} is out of date: run `UPDATE_CLI_REFERENCE=1 cargo test -p asap-data-plane-server \
         --lib cli_reference` and commit it"
    );
}
