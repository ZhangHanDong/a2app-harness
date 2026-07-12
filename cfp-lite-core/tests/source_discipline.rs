use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use syn::buffer::{Cursor, TokenBuffer};
use syn::ext::IdentExt;
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{
    Attribute, Block, Field, File, ForeignItem, Ident, ImplItem, Item, ItemExternCrate, ItemMacro,
    ItemMod, ItemUse, Macro, Meta, Path as SynPath, Stmt, Token, TraitItem, UseTree, Variant,
};

fn ident_text(ident: &Ident) -> String {
    ident.unraw().to_string()
}

fn path_is_ident(path: &SynPath, expected: &str) -> bool {
    path.leading_colon.is_none()
        && path.segments.len() == 1
        && ident_text(&path.segments[0].ident) == expected
}

fn cfg_meta_requires_test(meta: &Meta) -> bool {
    match meta {
        Meta::Path(path) => path_is_ident(path, "test"),
        Meta::List(list) if path_is_ident(&list.path, "all") => list
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            .is_ok_and(|items| items.iter().any(cfg_meta_requires_test)),
        Meta::List(list) if path_is_ident(&list.path, "any") => list
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            .is_ok_and(|items| !items.is_empty() && items.iter().all(cfg_meta_requires_test)),
        Meta::List(list) if path_is_ident(&list.path, "not") => false,
        Meta::List(_) | Meta::NameValue(_) => false,
    }
}

fn cfg_requires_test(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attribute| {
        path_is_ident(attribute.path(), "cfg")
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

#[derive(Clone, Debug, Eq, PartialEq)]
struct AliasTarget {
    segments: Vec<String>,
    absolute: bool,
}

fn walk_use_tree(
    prefix: &mut Vec<String>,
    tree: &UseTree,
    absolute: bool,
    visit: &mut impl FnMut(AliasTarget, Option<String>),
) {
    match tree {
        UseTree::Path(path) => {
            prefix.push(ident_text(&path.ident));
            walk_use_tree(prefix, &path.tree, absolute, visit);
            prefix.pop();
        }
        UseTree::Name(name) => {
            let target = alias_target(prefix, &ident_text(&name.ident));
            let alias = target.last().cloned();
            visit(
                AliasTarget {
                    segments: target,
                    absolute,
                },
                alias,
            );
        }
        UseTree::Rename(rename) => {
            visit(
                AliasTarget {
                    segments: alias_target(prefix, &ident_text(&rename.ident)),
                    absolute,
                },
                Some(ident_text(&rename.rename)),
            );
        }
        UseTree::Glob(_) => {
            let mut target = prefix.clone();
            target.push("*".into());
            visit(
                AliasTarget {
                    segments: target,
                    absolute,
                },
                None,
            );
        }
        UseTree::Group(group) => {
            for item in &group.items {
                walk_use_tree(prefix, item, absolute, visit);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ScopeKind {
    File,
    Module,
    Block,
}

#[derive(Clone, Debug)]
struct AliasBinding {
    target: AliasTarget,
    defining_frame: usize,
}

struct ScopeFrame {
    kind: ScopeKind,
    parent: Option<usize>,
    aliases: BTreeMap<String, AliasBinding>,
}

struct SideEffectScanner {
    frames: Vec<ScopeFrame>,
    scope_stack: Vec<usize>,
    findings: Vec<String>,
}

impl SideEffectScanner {
    fn scan(source: &str) -> Result<Vec<String>, syn::Error> {
        let file = syn::parse_file(source)?;
        let mut scanner = Self {
            frames: Vec::new(),
            scope_stack: Vec::new(),
            findings: Vec::new(),
        };
        scanner.visit_file(&file);
        Ok(scanner.findings)
    }

    fn collect_scope_aliases<'a>(
        items: impl IntoIterator<Item = &'a Item>,
    ) -> BTreeMap<String, AliasTarget> {
        let mut aliases = BTreeMap::new();
        for item in items {
            if cfg_requires_test(item_attrs(item)) {
                continue;
            }
            match item {
                Item::Use(item) => {
                    let mut prefix = Vec::new();
                    walk_use_tree(
                        &mut prefix,
                        &item.tree,
                        item.leading_colon.is_some(),
                        &mut |target, alias| {
                            let Some(alias) = alias else {
                                return;
                            };
                            if !target.segments.is_empty() {
                                aliases.insert(alias, target);
                            }
                        },
                    );
                }
                Item::ExternCrate(item) => {
                    let alias = item
                        .rename
                        .as_ref()
                        .map_or_else(|| ident_text(&item.ident), |(_, rename)| ident_text(rename));
                    let target = AliasTarget {
                        segments: vec![ident_text(&item.ident)],
                        absolute: true,
                    };
                    aliases.insert(alias, target);
                }
                _ => {}
            }
        }
        aliases
    }

    fn with_alias_scope(
        &mut self,
        kind: ScopeKind,
        aliases: BTreeMap<String, AliasTarget>,
        visit: impl FnOnce(&mut Self),
    ) {
        let frame_id = self.frames.len();
        let aliases = aliases
            .into_iter()
            .map(|(alias, target)| {
                (
                    alias,
                    AliasBinding {
                        target,
                        defining_frame: frame_id,
                    },
                )
            })
            .collect();
        self.frames.push(ScopeFrame {
            kind,
            parent: self.scope_stack.last().copied(),
            aliases,
        });
        self.scope_stack.push(frame_id);
        visit(self);
        self.scope_stack
            .pop()
            .expect("alias scope stack must balance");
    }

    fn current_frame(&self) -> usize {
        *self
            .scope_stack
            .last()
            .expect("scanner must always have a current scope")
    }

    fn lookup_alias(&self, mut frame_id: usize, name: &str) -> Option<&AliasBinding> {
        loop {
            let frame = &self.frames[frame_id];
            if let Some(binding) = frame.aliases.get(name) {
                return Some(binding);
            }
            frame_id = frame.parent?;
        }
    }

    fn nearest_module(&self, mut frame_id: usize) -> usize {
        loop {
            let frame = &self.frames[frame_id];
            if matches!(frame.kind, ScopeKind::File | ScopeKind::Module) {
                return frame_id;
            }
            frame_id = frame
                .parent
                .expect("every block scope must have a containing module");
        }
    }

    fn parent_module(&self, module_frame: usize) -> Option<usize> {
        let mut frame_id = self.frames[module_frame].parent?;
        loop {
            let frame = &self.frames[frame_id];
            if matches!(frame.kind, ScopeKind::File | ScopeKind::Module) {
                return Some(frame_id);
            }
            frame_id = frame.parent?;
        }
    }

    fn root_module(&self, mut frame_id: usize) -> usize {
        loop {
            let frame = &self.frames[frame_id];
            if frame.kind == ScopeKind::File {
                return frame_id;
            }
            frame_id = frame
                .parent
                .expect("every scope must descend from the file");
        }
    }

    fn namespace_context(
        &self,
        defining_frame: usize,
        segments: &[String],
    ) -> Option<(usize, usize)> {
        match segments.first().map(String::as_str) {
            Some("self") => Some((self.nearest_module(defining_frame), 1)),
            Some("crate") => Some((self.root_module(defining_frame), 1)),
            Some("super") => {
                let mut module = self.nearest_module(defining_frame);
                let mut consumed = 0;
                while segments.get(consumed).is_some_and(|part| part == "super") {
                    module = self.parent_module(module).unwrap_or(module);
                    consumed += 1;
                }
                Some((module, consumed))
            }
            _ => None,
        }
    }

    fn resolve_binding(
        &self,
        alias: &str,
        binding: &AliasBinding,
        suffix: &[String],
        seen: &mut BTreeSet<(usize, String)>,
    ) -> Vec<String> {
        let key = (binding.defining_frame, alias.to_owned());
        if !seen.insert(key) {
            let mut unresolved = vec![alias.to_owned()];
            unresolved.extend_from_slice(suffix);
            return unresolved;
        }

        let mut resolved = if binding.target.absolute {
            binding.target.segments.clone()
        } else {
            self.resolve_from_frame(&binding.target.segments, binding.defining_frame, seen)
        };
        resolved.extend_from_slice(suffix);
        resolved
    }

    fn resolve_from_frame(
        &self,
        segments: &[String],
        context_frame: usize,
        seen: &mut BTreeSet<(usize, String)>,
    ) -> Vec<String> {
        if segments.is_empty() {
            return Vec::new();
        }

        if let Some((module_frame, consumed)) = self.namespace_context(context_frame, segments) {
            let remaining = &segments[consumed..];
            let Some(first) = remaining.first() else {
                return vec!["crate".into()];
            };
            if let Some(binding) = self.lookup_alias(module_frame, first) {
                return self.resolve_binding(first, binding, &remaining[1..], seen);
            }
            let mut local = vec!["crate".into()];
            local.extend_from_slice(remaining);
            return local;
        }

        let first = &segments[0];
        if let Some(binding) = self.lookup_alias(context_frame, first) {
            return self.resolve_binding(first, binding, &segments[1..], seen);
        }

        segments.to_vec()
    }

    fn resolve_path(&self, segments: &[String], leading_colon: bool) -> Vec<String> {
        if leading_colon {
            return segments.to_vec();
        }
        self.resolve_from_frame(segments, self.current_frame(), &mut BTreeSet::new())
    }

    fn check_path(&mut self, path: &SynPath) {
        let segments = path
            .segments
            .iter()
            .map(|segment| ident_text(&segment.ident))
            .collect::<Vec<_>>();
        self.check_segments(&segments, false, path.leading_colon.is_some());
    }

    fn check_segments(&mut self, segments: &[String], external_import: bool, leading_colon: bool) {
        let expanded = self.resolve_path(segments, leading_colon);
        let std_module = expanded.first().is_some_and(|segment| segment == "std")
            && expanded.get(1).is_some_and(|segment| {
                matches!(
                    segment.as_str(),
                    "fs" | "env" | "io" | "net" | "thread" | "process"
                )
            });
        let clock = expanded.first().is_some_and(|segment| segment == "std")
            && expanded.get(1).is_some_and(|segment| segment == "time")
            && expanded.get(2).is_some_and(|segment| {
                matches!(segment.as_str(), "SystemTime" | "Instant" | "UNIX_EPOCH")
            });
        let entropy = (external_import || leading_colon)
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

    fn check_use_tree(&mut self, item: &ItemUse) {
        let mut prefix = Vec::new();
        walk_use_tree(
            &mut prefix,
            &item.tree,
            item.leading_colon.is_some(),
            &mut |target, _| {
                self.check_segments(&target.segments, true, target.absolute);
            },
        );
    }

    fn consume_punct<'a>(cursor: Cursor<'a>, expected: char) -> Option<Cursor<'a>> {
        let (punct, rest) = cursor.punct()?;
        (punct.as_char() == expected).then_some(rest)
    }

    fn consume_double_colon<'a>(cursor: Cursor<'a>) -> Option<Cursor<'a>> {
        let rest = Self::consume_punct(cursor, ':')?;
        Self::consume_punct(rest, ':')
    }

    fn token_path<'a>(cursor: Cursor<'a>) -> Option<(Vec<String>, bool, Cursor<'a>)> {
        let (leading_colon, cursor) = if let Some(rest) = Self::consume_double_colon(cursor) {
            (true, rest)
        } else {
            (false, cursor)
        };
        let (first, mut rest) = cursor.ident()?;
        let mut segments = vec![ident_text(&first)];
        while let Some(after_colons) = Self::consume_double_colon(rest) {
            let Some((ident, after_ident)) = after_colons.ident() else {
                break;
            };
            segments.push(ident_text(&ident));
            rest = after_ident;
        }
        Some((segments, leading_colon, rest))
    }

    fn reject_macro_name(&mut self, name: &str) {
        if matches!(
            name,
            "env"
                | "option_env"
                | "include"
                | "include_bytes"
                | "include_str"
                | "macro_rules"
                | "print"
                | "println"
                | "eprint"
                | "eprintln"
                | "dbg"
        ) {
            self.findings.push(format!("{name}!"));
        }
    }

    fn scan_macro_cursor(&mut self, mut cursor: Cursor<'_>, definition: bool) {
        while !cursor.eof() {
            if let Some((inside, _, _, rest)) = cursor.any_group() {
                self.scan_macro_cursor(inside, definition);
                cursor = rest;
                continue;
            }

            if let Some((segments, leading_colon, after_path)) = Self::token_path(cursor) {
                if !definition && segments.first().is_some_and(|segment| segment == "use") {
                    self.findings.push("macro-token:use".into());
                }
                if !definition
                    && segments.first().is_some_and(|segment| segment == "extern")
                    && after_path
                        .ident()
                        .is_some_and(|(ident, _)| ident_text(&ident) == "crate")
                {
                    self.findings.push("macro-token:extern crate".into());
                }

                if leading_colon || segments.len() > 1 {
                    self.check_segments(&segments, false, leading_colon);
                }

                if let Some(after_bang) = Self::consume_punct(after_path, '!') {
                    if let Some(name) = segments.last() {
                        self.reject_macro_name(name);
                    }
                    if let Some((inside, _, _, rest)) = after_bang.any_group() {
                        self.scan_macro_cursor(inside, definition);
                        cursor = rest;
                    } else {
                        cursor = after_bang;
                    }
                } else {
                    cursor = after_path;
                }
                continue;
            }

            if let Some((_, _, _, rest)) = cursor.any_group() {
                cursor = rest;
            } else if let Some((_, rest)) = cursor.token_tree() {
                cursor = rest;
            } else {
                break;
            }
        }
    }

    fn inspect_macro(&mut self, mac: &Macro, definition: bool) {
        self.check_path(&mac.path);
        if let Some(name) = mac.path.segments.last() {
            self.reject_macro_name(&ident_text(&name.ident));
        }
        let tokens = TokenBuffer::new2(mac.tokens.clone());
        self.scan_macro_cursor(tokens.begin(), definition);
    }
}

impl<'ast> Visit<'ast> for SideEffectScanner {
    fn visit_file(&mut self, file: &'ast File) {
        let aliases = Self::collect_scope_aliases(&file.items);
        self.with_alias_scope(ScopeKind::File, aliases, |scanner| {
            visit::visit_file(scanner, file)
        });
    }

    fn visit_item(&mut self, item: &'ast Item) {
        if !cfg_requires_test(item_attrs(item)) {
            visit::visit_item(self, item);
        }
    }

    fn visit_item_mod(&mut self, item: &'ast ItemMod) {
        if let Some((_, items)) = &item.content {
            let aliases = Self::collect_scope_aliases(items);
            self.with_alias_scope(ScopeKind::Module, aliases, |scanner| {
                visit::visit_item_mod(scanner, item)
            });
        } else {
            visit::visit_item_mod(self, item);
        }
    }

    fn visit_block(&mut self, block: &'ast Block) {
        let aliases = Self::collect_scope_aliases(block.stmts.iter().filter_map(|statement| {
            if let Stmt::Item(item) = statement {
                Some(item)
            } else {
                None
            }
        }));
        self.with_alias_scope(ScopeKind::Block, aliases, |scanner| {
            visit::visit_block(scanner, block)
        });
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
        self.inspect_macro(mac, false);
    }

    fn visit_item_macro(&mut self, item: &'ast ItemMacro) {
        self.inspect_macro(&item.mac, path_is_ident(&item.mac.path, "macro_rules"));
    }

    fn visit_item_use(&mut self, item: &'ast ItemUse) {
        self.check_use_tree(item);
    }

    fn visit_item_extern_crate(&mut self, item: &'ast ItemExternCrate) {
        self.check_segments(&[ident_text(&item.ident)], true, true);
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

fn assert_only_findings(source: &str, expected: &[&str]) {
    let findings = SideEffectScanner::scan(source).expect("synthetic source must parse");
    assert_eq!(
        findings.into_iter().collect::<BTreeSet<_>>(),
        expected
            .iter()
            .map(|finding| (*finding).to_owned())
            .collect::<BTreeSet<_>>()
    );
}

#[test]
fn test_gate_review_sources_exclude_side_effect_apis() {
    assert_rejected(
        r#"fn bad() { let _ = std::io::stdin(); }"#,
        "std::io::stdin",
    );
    assert_rejected(
        r#"use std::io as io; fn bad() { let _ = io::stdout(); }"#,
        "std::io::stdout",
    );
    assert_rejected(r#"fn bad() { println!("x"); }"#, "println!");
    assert_rejected(r#"fn bad() { eprintln!("x"); }"#, "eprintln!");
    assert_rejected(r#"fn bad() { serde_json::json!({"x": dbg!(1)}); }"#, "dbg!");
    assert_rejected(
        r#"fn bad() { serde_json::json!({"x": r#print!("x")}); }"#,
        "print!",
    );
    assert_rejected(
        r#"fn bad() { let _ = r#std::fs::read("x"); }"#,
        "std::fs::read",
    );
    assert_rejected(
        r#"use r#std as r#io; fn bad() { let _ = r#io::fs::read("x"); }"#,
        "std::fs::read",
    );
    assert_rejected(
        r#"extern crate r#std as r#io; fn bad() { let _ = r#io::env::var("HOME"); }"#,
        "std::env",
    );
    assert_rejected(
        r#"fn bad() { serde_json::json!({"x": r#std::fs::read("x")}); }"#,
        "std::fs::read",
    );
    assert_rejected(
        r#"fn bad() { serde_json::json!({"x": r#env!("HOME")}); }"#,
        "env!",
    );
    assert_rejected(r#"const X: () = r#include!("x.rs");"#, "include!");
    assert_only_findings(
        r#"
            use crate::safe_api as r#std;
            fn allowed() {
                r#std::allowed();
                let r#getrandom = 1;
                let r#SystemTime = r#getrandom;
                let _ = r#SystemTime;
            }
        "#,
        &[],
    );
    assert_rejected(
        r#"fn bad() { serde_json::json!({"x": std::fs::read("x")}); }"#,
        "std::fs::read",
    );
    assert_rejected(
        r#"use std as io; fn bad() { serde_json::json!({"x": io::fs::read("x")}); }"#,
        "std::fs::read",
    );
    assert_rejected(
        r#"fn bad() { serde_json::json!({"x": env!("HOME")}); }"#,
        "env!",
    );
    assert_rejected(
        r#"macro_rules! generated { () => { use std as io; io::fs::read("x"); } }"#,
        "macro_rules!",
    );
    assert_rejected(
        r#"fn bad() { generator!({ use std as io; io::fs::read("x"); }); }"#,
        "macro-token:use",
    );
    assert_rejected(
        r#"fn bad() { generator!({ extern crate std as io; io::fs::read("x"); }); }"#,
        "macro-token:extern crate",
    );
    assert_rejected(r#"const X: () = include!("x.rs");"#, "include!");
    assert_rejected(
        r#"const X: &[u8] = include_bytes!("x.bin");"#,
        "include_bytes!",
    );
    assert_rejected(r#"const X: &str = include_str!("x.txt");"#, "include_str!");
    assert_only_findings(
        r#"
            fn allowed(local: i32) {
                serde_json::json!({"text": "std::fs::read", "local": local});
                serde_json::json!({"map": std::collections::BTreeMap::<String, String>::new()});
                format!("std::fs::read({})", local);
            }
        "#,
        &[],
    );
    assert_only_findings(
        r#"
            use std as io;
            use self::io as s;
            fn load() { let _ = s::fs::read("x"); }
        "#,
        &["std::fs::read"],
    );
    assert_only_findings(
        r#"
            mod parent {
                use std as io;
                mod child {
                    use super::io as s;
                    fn load() { let _ = s::fs::read("x"); }
                }
            }
        "#,
        &["std::fs::read"],
    );
    assert_only_findings(
        r#"
            use std as io;
            mod nested {
                use crate::io as s;
                fn load() { let _ = s::fs::read("x"); }
            }
        "#,
        &["std::fs::read"],
    );
    assert_only_findings(
        r#"
            use std as io;
            use self::io as s;
            fn load() {
                use crate::safe_api as io;
                let _ = s::fs::read("x");
                io::fs::allowed();
            }
        "#,
        &["std::fs::read"],
    );
    assert_only_findings(
        r#"
            mod safe_self {
                use crate::safe_api as io;
                use self::io as s;
                fn call() { s::fs::allowed(); }
            }
            mod safe_parent {
                use crate::safe_api as io;
                mod child {
                    use super::io as s;
                    fn call() { s::fs::allowed(); }
                }
            }
            use crate::safe_api as root_io;
            mod safe_crate {
                use crate::root_io as s;
                fn call() { s::fs::allowed(); }
            }
        "#,
        &[],
    );
    assert_only_findings(
        r#"
            fn load() { let _ = io::fs::read("x"); }
            use std as io;
        "#,
        &["std::fs::read"],
    );
    assert_only_findings(
        r#"
            mod danger {
                fn load() { let _ = io::fs::read("x"); }
                use std as io;
            }
            mod safe {
                use crate::safe_api as io;
                fn call() { io::fs::allowed(); }
            }
        "#,
        &["std::fs::read"],
    );
    assert_only_findings(
        r#"
            mod safe {
                use crate::safe_api as io;
                fn call() { io::fs::allowed(); }
            }
            mod danger {
                fn load() { let _ = io::fs::read("x"); }
                use std as io;
            }
        "#,
        &["std::fs::read"],
    );
    assert_only_findings(
        r#"
            fn scoped() {
                use crate::safe_api as io;
                { let _ = io::fs::read("x"); use std as io; }
                io::fs::allowed();
            }
        "#,
        &["std::fs::read"],
    );
    assert_only_findings(
        r#"
            use crate::safe_api as std;
            fn absolute_path() {
                std::allowed();
                let _ = ::std::fs::read("x");
            }
        "#,
        &["std::fs::read"],
    );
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
        "rand",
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
        #[cfg(r#test)]
        fn raw_test_cfg_is_test_only() { let _ = std::fs::read("x"); }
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
        mod rand { pub fn deterministic() {} }
        fn local_rand_is_allowed() { rand::deterministic(); }
        #[cfg(test)]
        use std as test_only_io;
        fn test_alias_does_not_leak() { test_only_io::allowed(); }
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
