use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{
    Attribute, Field, ForeignItem, ImplItem, Item, ItemExternCrate, ItemUse, Macro, Meta,
    Path as SynPath, Token, TraitItem, UseTree, Variant,
};

fn cfg_meta_requires_test(meta: &Meta) -> bool {
    match meta {
        Meta::Path(path) => path.is_ident("test"),
        Meta::List(list) if list.path.is_ident("all") => list
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            .is_ok_and(|items| items.iter().any(cfg_meta_requires_test)),
        Meta::List(list) if list.path.is_ident("any") => list
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            .is_ok_and(|items| !items.is_empty() && items.iter().all(cfg_meta_requires_test)),
        Meta::List(list) if list.path.is_ident("not") => false,
        Meta::List(_) | Meta::NameValue(_) => false,
    }
}

fn cfg_requires_test(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attribute| {
        attribute.path().is_ident("cfg")
            && attribute
                .parse_args::<Meta>()
                .is_ok_and(|meta| cfg_meta_requires_test(&meta))
    })
}

fn item_attrs(item: &Item) -> &[Attribute] {
    match item {
        Item::Const(item) => &item.attrs,
        Item::Enum(item) => &item.attrs,
        Item::ExternCrate(item) => &item.attrs,
        Item::Fn(item) => &item.attrs,
        Item::ForeignMod(item) => &item.attrs,
        Item::Impl(item) => &item.attrs,
        Item::Macro(item) => &item.attrs,
        Item::Mod(item) => &item.attrs,
        Item::Static(item) => &item.attrs,
        Item::Struct(item) => &item.attrs,
        Item::Trait(item) => &item.attrs,
        Item::TraitAlias(item) => &item.attrs,
        Item::Type(item) => &item.attrs,
        Item::Union(item) => &item.attrs,
        Item::Use(item) => &item.attrs,
        Item::Verbatim(_) => &[],
        _ => &[],
    }
}

fn impl_item_attrs(item: &ImplItem) -> &[Attribute] {
    match item {
        ImplItem::Const(item) => &item.attrs,
        ImplItem::Fn(item) => &item.attrs,
        ImplItem::Type(item) => &item.attrs,
        ImplItem::Macro(item) => &item.attrs,
        ImplItem::Verbatim(_) => &[],
        _ => &[],
    }
}

fn trait_item_attrs(item: &TraitItem) -> &[Attribute] {
    match item {
        TraitItem::Const(item) => &item.attrs,
        TraitItem::Fn(item) => &item.attrs,
        TraitItem::Type(item) => &item.attrs,
        TraitItem::Macro(item) => &item.attrs,
        TraitItem::Verbatim(_) => &[],
        _ => &[],
    }
}

fn foreign_item_attrs(item: &ForeignItem) -> &[Attribute] {
    match item {
        ForeignItem::Fn(item) => &item.attrs,
        ForeignItem::Static(item) => &item.attrs,
        ForeignItem::Type(item) => &item.attrs,
        ForeignItem::Macro(item) => &item.attrs,
        ForeignItem::Verbatim(_) => &[],
        _ => &[],
    }
}

fn alias_target(prefix: &[String], ident: &str) -> Vec<String> {
    if ident == "self" {
        prefix.to_vec()
    } else {
        let mut target = prefix.to_vec();
        target.push(ident.into());
        target
    }
}

fn walk_use_tree(
    prefix: &mut Vec<String>,
    tree: &UseTree,
    visit: &mut impl FnMut(Vec<String>, Option<String>),
) {
    match tree {
        UseTree::Path(path) => {
            prefix.push(path.ident.to_string());
            walk_use_tree(prefix, &path.tree, visit);
            prefix.pop();
        }
        UseTree::Name(name) => {
            let target = alias_target(prefix, &name.ident.to_string());
            let alias = target.last().cloned();
            visit(target, alias);
        }
        UseTree::Rename(rename) => {
            visit(
                alias_target(prefix, &rename.ident.to_string()),
                Some(rename.rename.to_string()),
            );
        }
        UseTree::Glob(_) => {
            let mut target = prefix.clone();
            target.push("*".into());
            visit(target, None);
        }
        UseTree::Group(group) => {
            for item in &group.items {
                walk_use_tree(prefix, item, visit);
            }
        }
    }
}

#[derive(Default)]
struct AliasCollector {
    aliases: BTreeMap<String, Vec<String>>,
}

impl AliasCollector {
    fn record(&mut self, target: Vec<String>, alias: Option<String>) {
        let Some(alias) = alias else {
            return;
        };
        if !target.is_empty() && target != [alias.as_str()] {
            self.aliases.insert(alias, target);
        }
    }
}

impl<'ast> Visit<'ast> for AliasCollector {
    fn visit_item(&mut self, item: &'ast Item) {
        if !cfg_requires_test(item_attrs(item)) {
            visit::visit_item(self, item);
        }
    }

    fn visit_item_use(&mut self, item: &'ast ItemUse) {
        let mut prefix = Vec::new();
        walk_use_tree(&mut prefix, &item.tree, &mut |target, alias| {
            self.record(target, alias);
        });
    }

    fn visit_item_extern_crate(&mut self, item: &'ast ItemExternCrate) {
        self.record(
            vec![item.ident.to_string()],
            Some(
                item.rename
                    .as_ref()
                    .map_or_else(|| item.ident.to_string(), |(_, rename)| rename.to_string()),
            ),
        );
    }
}

struct SideEffectScanner {
    aliases: BTreeMap<String, Vec<String>>,
    findings: Vec<String>,
}

impl SideEffectScanner {
    fn scan(source: &str) -> Result<Vec<String>, syn::Error> {
        let file = syn::parse_file(source)?;
        let mut collector = AliasCollector::default();
        collector.visit_file(&file);
        let mut scanner = Self {
            aliases: collector.aliases,
            findings: Vec::new(),
        };
        scanner.visit_file(&file);
        Ok(scanner.findings)
    }

    fn expand_aliases(&self, segments: &[String]) -> Vec<String> {
        let mut expanded = segments.to_vec();
        let mut seen = BTreeSet::new();
        while let Some(first) = expanded.first().cloned() {
            if !seen.insert(first.clone()) {
                break;
            }
            let Some(target) = self.aliases.get(&first) else {
                break;
            };
            let mut next = target.clone();
            next.extend_from_slice(&expanded[1..]);
            if next == expanded {
                break;
            }
            expanded = next;
        }
        expanded
    }

    fn check_path(&mut self, path: &SynPath) {
        let segments = path
            .segments
            .iter()
            .map(|segment| segment.ident.to_string())
            .collect::<Vec<_>>();
        self.check_segments(&segments, false);
    }

    fn check_segments(&mut self, segments: &[String], external_import: bool) {
        let expanded = self.expand_aliases(segments);
        let std_module = expanded.first().is_some_and(|segment| segment == "std")
            && expanded.get(1).is_some_and(|segment| {
                matches!(
                    segment.as_str(),
                    "fs" | "env" | "net" | "thread" | "process"
                )
            });
        let clock = expanded.first().is_some_and(|segment| segment == "std")
            && expanded.get(1).is_some_and(|segment| segment == "time")
            && expanded.get(2).is_some_and(|segment| {
                matches!(segment.as_str(), "SystemTime" | "Instant" | "UNIX_EPOCH")
            });
        let entropy = (external_import || expanded.len() > 1)
            && expanded.first().is_some_and(|segment| {
                matches!(
                    segment.as_str(),
                    "rand" | "rand_core" | "rand_chacha" | "getrandom"
                )
            });

        if std_module || clock || entropy {
            self.findings.push(expanded.join("::"));
        }
    }

    fn check_use_tree(&mut self, tree: &UseTree) {
        let mut prefix = Vec::new();
        walk_use_tree(&mut prefix, tree, &mut |target, _| {
            self.check_segments(&target, true);
        });
    }

    fn check_macro(&mut self, mac: &Macro) {
        let name = mac
            .path
            .segments
            .last()
            .map(|segment| segment.ident.to_string());
        if matches!(name.as_deref(), Some("env" | "option_env")) {
            self.findings.push(format!("{}!", name.unwrap()));
        }
    }
}

impl<'ast> Visit<'ast> for SideEffectScanner {
    fn visit_item(&mut self, item: &'ast Item) {
        if !cfg_requires_test(item_attrs(item)) {
            visit::visit_item(self, item);
        }
    }

    fn visit_impl_item(&mut self, item: &'ast ImplItem) {
        if !cfg_requires_test(impl_item_attrs(item)) {
            visit::visit_impl_item(self, item);
        }
    }

    fn visit_trait_item(&mut self, item: &'ast TraitItem) {
        if !cfg_requires_test(trait_item_attrs(item)) {
            visit::visit_trait_item(self, item);
        }
    }

    fn visit_foreign_item(&mut self, item: &'ast ForeignItem) {
        if !cfg_requires_test(foreign_item_attrs(item)) {
            visit::visit_foreign_item(self, item);
        }
    }

    fn visit_field(&mut self, field: &'ast Field) {
        if !cfg_requires_test(&field.attrs) {
            visit::visit_field(self, field);
        }
    }

    fn visit_variant(&mut self, variant: &'ast Variant) {
        if !cfg_requires_test(&variant.attrs) {
            visit::visit_variant(self, variant);
        }
    }

    fn visit_path(&mut self, path: &'ast SynPath) {
        self.check_path(path);
        visit::visit_path(self, path);
    }

    fn visit_macro(&mut self, mac: &'ast Macro) {
        self.check_macro(mac);
        visit::visit_macro(self, mac);
    }

    fn visit_item_use(&mut self, item: &'ast ItemUse) {
        self.check_use_tree(&item.tree);
    }

    fn visit_item_extern_crate(&mut self, item: &'ast ItemExternCrate) {
        self.check_segments(&[item.ident.to_string()], true);
    }
}

fn assert_rejected(source: &str, expected_fragment: &str) {
    let findings = SideEffectScanner::scan(source).expect("synthetic source must parse");
    assert!(
        findings
            .iter()
            .any(|finding| finding.contains(expected_fragment)),
        "expected {expected_fragment:?} finding, got {findings:?}"
    );
}

#[test]
fn test_gate_review_sources_exclude_side_effect_apis() {
    assert_rejected(
        "use std as s; fn load() { let _ = s::fs::read(\"x\"); }",
        "std::fs",
    );
    assert_rejected(
        "use std::{self as s}; fn exec() { let _ = s::process::Command::new(\"x\"); }",
        "std::process::Command",
    );
    assert_rejected(
        "extern crate std as s; fn read() { let _ = s::env::var(\"HOME\"); }",
        "std::env",
    );
    assert_rejected(
        "use rand as r; fn entropy() { let _ = r::thread_rng(); }",
        "rand::thread_rng",
    );
    assert_rejected(
        "use std::{fs as disk, env}; fn load() { let _ = disk::read(\"x\"); }",
        "std::fs",
    );
    assert_rejected("const HOME: &str = env!(\"HOME\");", "env!");
    assert_rejected(
        "const OPTIONAL: Option<&str> = option_env!(\"HOME\");",
        "option_env!",
    );
    assert_rejected(
        "use std::time::UNIX_EPOCH; fn age() { let _ = UNIX_EPOCH.elapsed(); }",
        "UNIX_EPOCH",
    );
    assert_rejected(
        "use std::process::Command as Run; fn exec() { let _ = Run::new(\"x\"); }",
        "std::process::Command",
    );
    assert_rejected(
        "extern crate getrandom as entropy; fn fill() { let _ = entropy::fill(&mut []); }",
        "getrandom",
    );
    assert_rejected(
        "use rand::{thread_rng, rngs::OsRng}; fn entropy() { let _ = thread_rng(); }",
        "rand::thread_rng",
    );
    assert_rejected(
        r#"
            #[cfg(any(test, feature = "x"))]
            fn still_production_capable() { let _ = std::fs::read("x"); }
        "#,
        "std::fs",
    );

    let allowed = r#"
        // std::fs::read, env!("HOME"), and SystemTime::now() are documentation only.
        const EXAMPLE: &str = "std::process::Command and rand::thread_rng";
        #[cfg(test)]
        mod tests {
            use std::{fs, process::Command};
            fn test_only() { let _ = env!("HOME"); let _ = Command::new("x"); }
        }
        struct Pure;
        impl Pure {
            #[cfg(test)]
            fn test_only() { let _ = std::fs::read("x"); }
        }
        #[cfg(test)]
        fn top_level_test_only() { let _ = option_env!("HOME"); }
        struct GuardedFields {
            #[cfg(test)]
            file: std::fs::File,
        }
        enum GuardedVariants {
            #[cfg(all(test, unix))]
            Hidden(std::process::Command),
            Visible,
        }
        impl GuardedFields {
            #[cfg(test)]
            const HIDDEN: Option<std::process::Command> = None;
            #[cfg(all(test, unix))]
            type Hidden = std::fs::File;
            #[cfg(test)]
            hidden_macro!();
        }
        trait GuardedTrait {
            #[cfg(test)]
            const HIDDEN: Option<std::process::Command>;
            #[cfg(all(test, unix))]
            type Hidden;
            #[cfg(test)]
            hidden_macro!();
        }
        extern "C" {
            #[cfg(test)]
            fn hidden_foreign(value: std::process::Command);
        }
        struct SystemTime;
        struct Instant;
        fn getrandom() {}
        fn local_names_are_allowed() {
            let _ = SystemTime;
            let _ = Instant;
            getrandom();
        }
        use local_a as local_b;
        use local_b as local_a;
        fn alias_cycle_is_bounded() { let _ = local_a::Value; }
    "#;
    assert_eq!(
        SideEffectScanner::scan(allowed).expect("allowed synthetic source must parse"),
        Vec::<String>::new(),
        "comments, strings, and cfg(test) items must not be reported"
    );

    let source_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for module in ["intent.rs", "gate.rs", "review.rs"] {
        let source = fs::read_to_string(source_dir.join(module))
            .unwrap_or_else(|error| panic!("failed to read {module}: {error}"));
        assert_eq!(
            SideEffectScanner::scan(&source)
                .unwrap_or_else(|error| panic!("failed to parse {module}: {error}")),
            Vec::<String>::new(),
            "{module} must remain pure and deterministic"
        );
    }
}
