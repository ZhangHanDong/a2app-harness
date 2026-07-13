use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use syn::buffer::{Cursor, TokenBuffer};
use syn::ext::IdentExt;
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{
    Attribute, Block, ExprAsync, ExprClosure, ExprUnsafe, Field, File, ForeignItem, Ident,
    ImplItem, Item, ItemExternCrate, ItemMacro, ItemMod, ItemUse, Macro, Meta, Path as SynPath,
    Stmt, Token, TraitItem, UseTree, Variant,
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

fn meta_is_path_override(meta: &Meta) -> bool {
    let path = match meta {
        Meta::Path(path) => path,
        Meta::List(list) => &list.path,
        Meta::NameValue(name_value) => &name_value.path,
    };
    if path_is_ident(path, "path") {
        return true;
    }
    let Meta::List(list) = meta else {
        return false;
    };
    path_is_ident(&list.path, "cfg_attr")
        && list
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            .is_ok_and(|items| items.iter().skip(1).any(meta_is_path_override))
}

fn module_has_path_override(module: &ItemMod) -> bool {
    module
        .attrs
        .iter()
        .any(|attribute| meta_is_path_override(&attribute.meta))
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
    production_modules: BTreeSet<String>,
    production_symbols: BTreeSet<String>,
    strict_internal_paths: bool,
    findings: Vec<String>,
}

impl SideEffectScanner {
    fn scan(source: &str) -> Result<Vec<String>, syn::Error> {
        let file = syn::parse_file(source)?;
        let mut production_modules = BTreeSet::new();
        Self::collect_inline_modules(&file.items, &mut production_modules);
        let mut production_symbols = BTreeSet::new();
        Self::collect_declared_symbols(&file.items, &mut production_symbols);
        Self::scan_file(&file, production_modules, production_symbols, false)
    }

    fn scan_with_boundary(
        source: &str,
        production_modules: &BTreeSet<String>,
        production_symbols: &BTreeSet<String>,
    ) -> Result<Vec<String>, syn::Error> {
        let file = syn::parse_file(source)?;
        let mut production_modules = production_modules.clone();
        Self::collect_inline_modules(&file.items, &mut production_modules);
        let mut production_symbols = production_symbols.clone();
        Self::collect_declared_symbols(&file.items, &mut production_symbols);
        Self::scan_file(&file, production_modules, production_symbols, true)
    }

    fn scan_file(
        file: &File,
        production_modules: BTreeSet<String>,
        production_symbols: BTreeSet<String>,
        strict_internal_paths: bool,
    ) -> Result<Vec<String>, syn::Error> {
        let mut scanner = Self {
            frames: Vec::new(),
            scope_stack: Vec::new(),
            production_modules,
            production_symbols,
            strict_internal_paths,
            findings: Vec::new(),
        };
        scanner.visit_file(file);
        Ok(scanner.findings)
    }

    fn collect_inline_modules(items: &[Item], modules: &mut BTreeSet<String>) {
        for item in items {
            if cfg_requires_test(item_attrs(item)) {
                continue;
            }
            if let Item::Mod(module) = item
                && module.content.is_some()
                && !module_has_path_override(module)
                && ident_text(&module.ident) != "fixtures"
            {
                modules.insert(ident_text(&module.ident));
                if let Some((_, nested)) = &module.content {
                    Self::collect_inline_modules(nested, modules);
                }
            }
        }
    }

    fn collect_declared_symbols(items: &[Item], symbols: &mut BTreeSet<String>) {
        for item in items {
            if cfg_requires_test(item_attrs(item)) {
                continue;
            }
            let ident = match item {
                Item::Const(item) => Some(&item.ident),
                Item::Enum(item) => Some(&item.ident),
                Item::Fn(item) => Some(&item.sig.ident),
                Item::Static(item) => Some(&item.ident),
                Item::Struct(item) => Some(&item.ident),
                Item::Trait(item) => Some(&item.ident),
                Item::TraitAlias(item) => Some(&item.ident),
                Item::Type(item) => Some(&item.ident),
                Item::Union(item) => Some(&item.ident),
                _ => None,
            };
            if let Some(ident) = ident {
                symbols.insert(ident_text(ident));
            }
            if let Item::Mod(module) = item
                && !module_has_path_override(module)
                && let Some((_, nested)) = &module.content
                && ident_text(&module.ident) != "fixtures"
            {
                Self::collect_declared_symbols(nested, symbols);
            }
        }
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
            let mut unresolved = binding.target.segments.clone();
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
        if !self.path_is_allowed(&expanded, external_import, leading_colon) {
            self.findings.push(expanded.join("::"));
        }
    }

    fn path_is_allowed(
        &self,
        expanded: &[String],
        external_import: bool,
        leading_colon: bool,
    ) -> bool {
        let Some(root) = expanded.first().map(String::as_str) else {
            return true;
        };

        if expanded.len() == 1 && external_import {
            return matches!(root, "std" | "serde" | "serde_json" | "blake3")
                || self.production_modules.contains(root);
        }

        match root {
            "std" => {
                expanded.get(1).is_some_and(|part| part == "collections")
                    && expanded
                        .get(2)
                        .is_some_and(|part| matches!(part.as_str(), "BTreeMap" | "BTreeSet"))
            }
            "serde" => {
                expanded.len() == 1
                    || (expanded.len() == 2
                        && expanded.get(1).is_some_and(|part| {
                            matches!(part.as_str(), "Serialize" | "Deserialize")
                        }))
            }
            "serde_json" => expanded.get(1).is_some_and(|part| {
                matches!(
                    part.as_str(),
                    "Value" | "json" | "from_str" | "to_value" | "to_string"
                )
            }),
            "blake3" => expanded.get(1).is_some_and(|part| part == "hash"),
            "crate" => {
                let Some(target) = expanded.get(1) else {
                    return true;
                };
                target != "fixtures"
                    && (!self.strict_internal_paths
                        || self.production_modules.contains(target)
                        || self.production_symbols.contains(target))
            }
            "core" | "alloc" => false,
            _ if self.production_modules.contains(root) => true,
            _ if expanded.len() == 1 && !external_import && !leading_colon => true,
            _ if self.strict_internal_paths => {
                self.production_symbols.contains(root)
                    || matches!(
                        root,
                        "Self"
                            | "String"
                            | "Vec"
                            | "Option"
                            | "Result"
                            | "Into"
                            | "From"
                            | "TryFrom"
                            | "Default"
                            | "Iterator"
                    )
            }
            _ => {
                root.chars().next().is_some_and(char::is_uppercase)
                    && !external_import
                    && !leading_colon
            }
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

    fn check_macro_segments(&mut self, segments: &[String], leading_colon: bool) {
        let expanded = self.resolve_path(segments, leading_colon);
        let allowed = matches!(expanded.as_slice(), [name] if matches!(name.as_str(), "format" | "matches"))
            || matches!(expanded.as_slice(), [root, name] if root == "serde_json" && name == "json");
        if !allowed {
            self.findings.push(format!("{}!", expanded.join("::")));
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

                // A generic associated call like `Type::<T>::new()` is tokenized in
                // macro input as a complete `Type` path followed later by the
                // single-segment fragment `::new`. The AST visitor checks genuine
                // leading-colon paths; only complete multi-segment token paths are
                // meaningful here.
                if segments.len() > 1 {
                    self.check_segments(&segments, false, leading_colon);
                }

                if let Some(after_bang) = Self::consume_punct(after_path, '!') {
                    self.check_macro_segments(&segments, leading_colon);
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
        let segments = mac
            .path
            .segments
            .iter()
            .map(|segment| ident_text(&segment.ident))
            .collect::<Vec<_>>();
        self.check_macro_segments(&segments, mac.path.leading_colon.is_some());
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
        if cfg_requires_test(item_attrs(item)) {
            return;
        }
        match item {
            Item::Static(_) => self.findings.push("static item".into()),
            Item::ForeignMod(_) => self.findings.push("extern block".into()),
            Item::Fn(item) if item.sig.unsafety.is_some() => {
                self.findings.push("unsafe fn".into());
            }
            Item::Fn(item) if item.sig.asyncness.is_some() => {
                self.findings.push("async fn".into());
            }
            Item::Impl(item) if item.unsafety.is_some() => {
                self.findings.push("unsafe impl".into());
            }
            Item::Trait(item) if item.unsafety.is_some() => {
                self.findings.push("unsafe trait".into());
            }
            _ => {}
        }
        visit::visit_item(self, item);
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
        if cfg_requires_test(impl_item_attrs(item)) {
            return;
        }
        if matches!(item, ImplItem::Fn(function) if function.sig.unsafety.is_some()) {
            self.findings.push("unsafe fn".into());
        }
        if matches!(item, ImplItem::Fn(function) if function.sig.asyncness.is_some()) {
            self.findings.push("async fn".into());
        }
        visit::visit_impl_item(self, item);
    }

    fn visit_trait_item(&mut self, item: &'ast TraitItem) {
        if cfg_requires_test(trait_item_attrs(item)) {
            return;
        }
        if matches!(item, TraitItem::Fn(function) if function.sig.unsafety.is_some()) {
            self.findings.push("unsafe fn".into());
        }
        if matches!(item, TraitItem::Fn(function) if function.sig.asyncness.is_some()) {
            self.findings.push("async fn".into());
        }
        visit::visit_trait_item(self, item);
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

    fn visit_expr_unsafe(&mut self, expression: &'ast ExprUnsafe) {
        if !cfg_requires_test(&expression.attrs) {
            self.findings.push("unsafe block".into());
            visit::visit_expr_unsafe(self, expression);
        }
    }

    fn visit_expr_async(&mut self, expression: &'ast ExprAsync) {
        if !cfg_requires_test(&expression.attrs) {
            self.findings.push("async block".into());
            visit::visit_expr_async(self, expression);
        }
    }

    fn visit_expr_closure(&mut self, expression: &'ast ExprClosure) {
        if expression.asyncness.is_some() && !cfg_requires_test(&expression.attrs) {
            self.findings.push("async closure".into());
        }
        if !cfg_requires_test(&expression.attrs) {
            visit::visit_expr_closure(self, expression);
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

#[derive(Clone, Debug)]
struct SourceUnit {
    path: PathBuf,
    source: String,
}

impl SourceUnit {
    fn new(path: impl Into<PathBuf>, source: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            source: source.into(),
        }
    }
}

fn module_search_base(source_path: &Path) -> PathBuf {
    let parent = source_path.parent().unwrap_or_else(|| Path::new(""));
    match source_path.file_name().and_then(|name| name.to_str()) {
        Some("lib.rs" | "main.rs" | "mod.rs") => parent.to_path_buf(),
        _ => parent.join(
            source_path
                .file_stem()
                .expect("Rust source path must have a file stem"),
        ),
    }
}

fn discover_modules_in_items(
    items: &[Item],
    source_path: &Path,
    search_base: &Path,
    scanned_paths: &BTreeSet<PathBuf>,
    modules: &mut BTreeSet<String>,
    findings: &mut Vec<String>,
) {
    for item in items {
        let Item::Mod(module) = item else {
            continue;
        };
        let name = ident_text(&module.ident);
        if module_has_path_override(module) {
            findings.push(format!("{}: #[path] module {name}", source_path.display()));
            continue;
        }
        if cfg_requires_test(item_attrs(item)) {
            continue;
        }

        if let Some((_, nested)) = &module.content {
            if name == "fixtures" {
                findings.push(format!(
                    "{}: reserved module fixtures",
                    source_path.display()
                ));
                continue;
            }
            modules.insert(name.clone());
            discover_modules_in_items(
                nested,
                source_path,
                &search_base.join(&name),
                scanned_paths,
                modules,
                findings,
            );
            continue;
        }

        let canonical_fixture = source_path == Path::new("lib.rs")
            && search_base.as_os_str().is_empty()
            && name == "fixtures";
        if canonical_fixture {
            continue;
        }

        let candidates = [
            search_base.join(format!("{name}.rs")),
            search_base.join(&name).join("mod.rs"),
        ];
        let resolved = candidates
            .iter()
            .filter(|candidate| scanned_paths.contains(*candidate))
            .collect::<Vec<_>>();
        if resolved.len() == 1 {
            modules.insert(name);
        } else {
            findings.push(format!(
                "{}: unresolved module {name} (expected {} or {})",
                source_path.display(),
                candidates[0].display(),
                candidates[1].display()
            ));
        }
    }
}

fn source_boundary(sources: &[SourceUnit]) -> (BTreeSet<String>, BTreeSet<String>, Vec<String>) {
    let scanned_paths = sources
        .iter()
        .map(|unit| unit.path.clone())
        .collect::<BTreeSet<_>>();
    let mut modules = BTreeSet::new();
    let mut symbols = BTreeSet::new();
    let mut findings = Vec::new();
    for unit in sources {
        let file = syn::parse_file(&unit.source).unwrap_or_else(|error| {
            panic!(
                "source {} must parse before purity scanning: {error}",
                unit.path.display()
            )
        });
        SideEffectScanner::collect_declared_symbols(&file.items, &mut symbols);
        discover_modules_in_items(
            &file.items,
            &unit.path,
            &module_search_base(&unit.path),
            &scanned_paths,
            &mut modules,
            &mut findings,
        );
    }
    (modules, symbols, findings)
}

fn scan_source_set(sources: &[SourceUnit]) -> Vec<String> {
    let (modules, symbols, mut findings) = source_boundary(sources);
    for unit in sources {
        let unit_findings = SideEffectScanner::scan_with_boundary(&unit.source, &modules, &symbols)
            .unwrap_or_else(|error| {
                panic!(
                    "source {} must parse before purity scanning: {error}",
                    unit.path.display()
                )
            });
        findings.extend(
            unit_findings
                .into_iter()
                .map(|finding| format!("{}: {finding}", unit.path.display())),
        );
    }
    findings
}

fn rust_source_paths(root: &Path) -> Vec<PathBuf> {
    fn recurse(directory: &Path, paths: &mut Vec<PathBuf>) {
        let entries = fs::read_dir(directory)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", directory.display()));
        for entry in entries {
            let entry = entry.expect("source directory entry must be readable");
            let file_type = entry
                .file_type()
                .unwrap_or_else(|error| panic!("failed to inspect {:?}: {error}", entry.path()));
            if file_type.is_dir() {
                recurse(&entry.path(), paths);
            } else if file_type.is_file()
                && entry
                    .path()
                    .extension()
                    .is_some_and(|extension| extension == "rs")
            {
                paths.push(entry.path());
            }
        }
    }

    let mut paths = Vec::new();
    recurse(root, &mut paths);
    paths.sort();
    paths
}

fn production_sources() -> Vec<SourceUnit> {
    let source_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let paths = rust_source_paths(&source_dir);
    let discovered = paths
        .iter()
        .map(|path| {
            path.strip_prefix(&source_dir)
                .expect("discovered source must be below src")
                .to_path_buf()
        })
        .collect::<BTreeSet<_>>();
    let expected = [
        "envelope.rs",
        "event.rs",
        "execution.rs",
        "gate.rs",
        "ingress.rs",
        "intent.rs",
        "legacy.rs",
        "lib.rs",
        "manifest.rs",
        "redaction.rs",
        "review.rs",
    ];
    for module in expected {
        assert!(
            discovered.contains(Path::new(module)),
            "purity gate source discovery must include {module}; got {discovered:?}"
        );
    }
    let canonical_fixture = Path::new("fixtures.rs");
    assert!(
        discovered.contains(canonical_fixture),
        "the sole excluded read-only embed module must remain explicit"
    );

    let sources = paths
        .into_iter()
        .map(|path| {
            let logical_path = path
                .strip_prefix(&source_dir)
                .expect("discovered source must be below src")
                .to_path_buf();
            (logical_path, path)
        })
        .filter(|(logical_path, _)| logical_path != canonical_fixture)
        .map(|(logical_path, path)| {
            let source = fs::read_to_string(&path)
                .unwrap_or_else(|error| panic!("failed to read {}: {error}", path.display()));
            SourceUnit::new(logical_path, source)
        })
        .collect::<Vec<_>>();
    assert!(
        sources.len() >= expected.len(),
        "the production scan must include every known module"
    );
    assert!(
        sources.iter().all(|unit| unit.path != canonical_fixture),
        "canonical src/fixtures.rs must be the sole excluded source"
    );
    sources
}

#[test]
fn test_runtime_event_module_preserves_pure_hash_only_authority_boundary() {
    let production = production_sources();
    let event_source = &production
        .iter()
        .find(|unit| unit.path == Path::new("event.rs"))
        .expect("runtime event production source must be discovered")
        .source;

    assert_eq!(
        scan_source_set(&production),
        Vec::<String>::new(),
        "the production superset containing RuntimeEvent must remain pure and deterministic"
    );
    for forbidden in [
        "crate::gate",
        "crate::manifest",
        "crate::review",
        "evaluate_gate",
        "ReviewChain",
        "dispatch_action",
        "payload_json",
        "prompt",
        "splash",
        "model_output",
        "debug_params",
        "secret",
        "error_stack",
        "std::fs",
        "std::time",
        "std::thread",
        "tokio",
        "rand::",
        "SystemTime",
    ] {
        assert!(
            !event_source.contains(forbidden),
            "the V3 event authority boundary contains forbidden data/runtime vocabulary {forbidden}"
        );
    }
    assert!(
        event_source.contains("pub const RUNTIME_EVENT_SCHEMA_VERSION: u32 = 3;")
            && event_source.contains("pub const RUNTIME_PROJECTION_SCHEMA_VERSION: u32 = 3;")
            && event_source.contains("pub const RUNTIME_REDUCER_VERSION: u32 = 3;")
            && event_source.contains("pub enum RuntimeEventBodyV2")
            && event_source.contains("pub struct RuntimeEvent")
            && event_source.contains("pub struct RuntimeProjection")
            && event_source.contains("pub struct RuntimeGateProjection")
            && event_source.contains("pub struct RuntimeExecutionProjection")
            && event_source.contains("pub struct RuntimeReviewProjection")
            && !event_source.contains("pub struct ExecutionLedgerEntry")
            && !event_source.contains("pub struct ExecutionOutboxItem"),
        "the event module must expose only versioned facts and hash-only projections"
    );
    assert!(
        event_source.contains("binding: &GateBindingV1")
            && event_source.contains("book: &ExecutionBook")
            && event_source.contains("outcome: &ExecutionOutcome")
            && !event_source.contains("pub fn from_parts(")
            && !event_source.contains("pub fn unchecked"),
        "authoritative constructors must consume validated execution-domain values"
    );
    let terminal_fact_start = event_source
        .find("fn validate_execution_result_fact(")
        .expect("terminal event validator must exist");
    let terminal_fact_end = event_source[terminal_fact_start..]
        .find("fn validate_execution_identity(")
        .map(|offset| terminal_fact_start + offset)
        .expect("terminal event validator boundary must exist");
    let terminal_projection_start = event_source
        .find("fn validate_runtime_execution_projection(")
        .expect("terminal projection validator must exist");
    let terminal_projection_end = event_source[terminal_projection_start..]
        .find("fn projection_hash(")
        .map(|offset| terminal_projection_start + offset)
        .expect("terminal projection validator boundary must exist");
    for validator in [
        &event_source[terminal_fact_start..terminal_fact_end],
        &event_source[terminal_projection_start..terminal_projection_end],
    ] {
        assert!(
            validator.contains("validate_redacted_result_ref(")
                && validator.contains("validate_redacted_error_ref("),
            "event and projection terminal values must use execution-domain reference validation"
        );
        assert!(
            !validator.contains("validate_optional_bounded("),
            "terminal persisted values must not accept arbitrary bounded raw strings"
        );
    }
    let dispatch_start = event_source
        .find("fn apply_execution_dispatch_started(")
        .expect("projection dispatch reducer must exist");
    let result_start = event_source
        .find("fn apply_execution_result(")
        .expect("projection result reducer must exist");
    let source_start = event_source
        .find("fn validate_execution_source(")
        .expect("projection source validator must exist");
    for reducer in [
        &event_source[dispatch_start..result_start],
        &event_source[result_start..source_start],
    ] {
        assert!(
            reducer.contains("validate_execution_state_transition("),
            "projection execution edges must delegate to the Task 1 transition validator"
        );
        assert!(
            !reducer.contains("execution.state !=")
                && !reducer.contains("body.state == ExecutionState::ReconcileRequired"),
            "projection reducers must not retain a parallel execution-state matrix"
        );
    }
    assert!(
        event_source.contains("pub fn verify_snapshot(")
            && event_source.contains("history: &[RuntimeEvent]")
            && !event_source.contains("pub fn recompute_hash(")
            && !event_source.contains("pub fn try_from_snapshot("),
        "untrusted projection bytes must only become a projection by exact verified-log replay"
    );

    let projection_offset = event_source
        .find("pub struct RuntimeProjection {")
        .expect("runtime projection declaration must exist");
    let projection_derive = &event_source[projection_offset.saturating_sub(120)..projection_offset];
    assert!(
        !projection_derive.contains("Deserialize"),
        "validated runtime projections must not gain unchecked Deserialize"
    );
}

#[test]
fn test_execution_module_preserves_pure_opaque_snapshot_boundary() {
    let production = production_sources();
    let execution_source = &production
        .iter()
        .find(|unit| unit.path == Path::new("execution.rs"))
        .expect("execution production source must be discovered")
        .source;

    assert_eq!(
        scan_source_set(&production),
        Vec::<String>::new(),
        "the production superset containing execution must remain pure and deterministic"
    );
    for forbidden in [
        "std::fs",
        "std::time",
        "std::thread",
        "tokio",
        "rand::",
        "SystemTime",
        "dispatch_action",
    ] {
        assert!(
            !execution_source.contains(forbidden),
            "execution module contains side-effect/runtime vocabulary {forbidden}"
        );
    }
    assert!(
        execution_source.contains("cfp-lite/execution-id/v1")
            && execution_source.contains("cfp-lite/redacted-result-ref/v1")
            && execution_source.contains("cfp-lite/redacted-error-ref/v1")
            && execution_source.contains("pub fn validate_redacted_result_ref(")
            && execution_source.contains("pub fn validate_redacted_error_ref(")
            && execution_source.contains("pub struct GateBindingSnapshotV1")
            && execution_source.contains("pub struct ExecutionBookSnapshotV1")
            && execution_source.contains("pub fn try_from_snapshot("),
        "execution identity and persistence must remain domain-separated and validation-gated"
    );
    for (method, next_method) in [
        ("fn dispatch_started(", "fn result_observed("),
        ("fn result_observed(", "fn failed("),
        ("fn failed(", "fn reconcile_required("),
        ("fn reconcile_required(", "fn entry_mut("),
    ] {
        let start = execution_source
            .find(method)
            .unwrap_or_else(|| panic!("missing execution reducer {method}"));
        let end = execution_source[start..]
            .find(next_method)
            .map(|offset| start + offset)
            .unwrap_or_else(|| panic!("missing execution reducer boundary {next_method}"));
        assert!(
            execution_source[start..end].contains("validate_execution_state_transition("),
            "execution reducer {method} must use the shared transition validator"
        );
    }
    assert!(
        !execution_source.contains("fn require_state("),
        "the private parallel state validator must be removed"
    );

    for declaration in [
        "pub struct GateBindingV1 {",
        "pub struct ExecutionLedgerEntry {",
        "pub struct ExecutionOutboxItem {",
        "pub struct ExecutionBook {",
    ] {
        let offset = execution_source
            .find(declaration)
            .unwrap_or_else(|| panic!("missing runtime declaration {declaration}"));
        let derive = &execution_source[offset.saturating_sub(120)..offset];
        assert!(
            !derive.contains("Deserialize"),
            "runtime domain type {declaration} must not gain unchecked Deserialize"
        );
        let body_start = offset + declaration.len();
        let body_end = execution_source[body_start..]
            .find("}\n")
            .map(|relative| body_start + relative)
            .expect("runtime declaration must have a closing brace");
        assert!(
            !execution_source[body_start..body_end].contains("pub "),
            "runtime domain type {declaration} fields must remain private"
        );
    }
}

fn core_production_dependency_names() -> BTreeSet<String> {
    let manifest_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let output = Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--format-version",
            "1",
            "--no-deps",
            "--manifest-path",
        ])
        .arg(&manifest_path)
        .output()
        .expect("cargo metadata must be executable");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let metadata: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("cargo metadata must return JSON");
    let package = metadata["packages"]
        .as_array()
        .expect("cargo metadata packages must be an array")
        .iter()
        .find(|package| package["name"] == "cfp-lite-core")
        .expect("cargo metadata must contain the cfp-lite-core package");

    package["dependencies"]
        .as_array()
        .expect("package dependencies must be an array")
        .iter()
        .filter(|dependency| match dependency.get("kind") {
            None | Some(serde_json::Value::Null) => true,
            Some(serde_json::Value::String(kind)) => kind == "normal",
            _ => false,
        })
        .map(|dependency| {
            dependency["name"]
                .as_str()
                .expect("dependency name must be a string")
                .to_owned()
        })
        .collect()
}

#[test]
fn test_ingress_module_preserves_core_purity() {
    assert_eq!(
        core_production_dependency_names(),
        BTreeSet::from([
            "blake3".to_owned(),
            "serde".to_owned(),
            "serde_json".to_owned(),
        ]),
        "cfp-lite-core production dependencies must remain exactly allowlisted"
    );

    let production = production_sources();
    assert!(
        production
            .iter()
            .any(|unit| unit.path == Path::new("ingress.rs")),
        "the production purity set must contain the ingress root"
    );

    // Scanning every recursively discovered production source is deliberately
    // conservative: it is a strict superset of all modules reachable from ingress.
    // This avoids claiming an exact Rust module graph while still failing closed if
    // ingress gains any forbidden transitive dependency.
    assert_eq!(
        scan_source_set(&production),
        Vec::<String>::new(),
        "the production superset containing ingress must remain pure and deterministic"
    );

    let ingress_source = &production
        .iter()
        .find(|unit| unit.path == Path::new("ingress.rs"))
        .expect("ingress production source must be discovered")
        .source;
    let state_offset = ingress_source
        .find("pub struct IngressState {")
        .expect("IngressState declaration must remain explicit");
    let state_derive = &ingress_source[state_offset.saturating_sub(160)..state_offset];
    assert!(
        !state_derive.contains("Deserialize"),
        "IngressState must not gain unchecked Deserialize; restore through the validated DTO"
    );
    assert!(
        ingress_source.contains("pub struct IngressStateSnapshotV1")
            && ingress_source.contains("pub fn try_from_snapshot("),
        "ingress persistence must remain versioned and validation-gated"
    );
    assert!(
        !ingress_source.contains("1..=stream_snapshot.ack_cursor"),
        "snapshot cursor validation must iterate the bounded entry set, never the claimed cursor range"
    );

    let forbidden_oracle = vec![
        SourceUnit::new("lib.rs", "mod ingress;"),
        SourceUnit::new(
            "ingress.rs",
            r#"
                mod helper;
                pub fn plan() { helper::reject(); }
            "#,
        ),
        SourceUnit::new(
            "ingress/helper.rs",
            r#"
                pub async fn reject() {
                    let _ = std::fs::read("nested-oracle-only");
                }
            "#,
        ),
    ];
    assert!(
        forbidden_oracle
            .iter()
            .any(|unit| unit.path == Path::new("ingress/helper.rs")),
        "the conservative oracle set must include the nested ingress source"
    );
    let oracle_findings = scan_source_set(&forbidden_oracle);
    assert!(
        oracle_findings
            .iter()
            .any(|finding| finding.contains("std::fs::read")),
        "the conservative ingress superset must reject nested filesystem I/O: {oracle_findings:?}"
    );
    assert!(
        oracle_findings
            .iter()
            .any(|finding| finding.contains("async fn")),
        "the conservative ingress superset must fail closed on nested async syntax: {oracle_findings:?}"
    );
    assert!(
        production
            .iter()
            .all(|unit| !unit.source.contains("oracle-only")),
        "the negative oracle must not be scanned as production"
    );
}

#[test]
fn test_gate_review_sources_exclude_side_effect_apis() {
    assert_rejected(
        r#"fn bad(path: &std::path::Path) { let _ = path.exists(); }"#,
        "std::path::Path",
    );
    assert_rejected(
        r#"fn bad() { let _ = std::fs::metadata("x"); let _ = std::fs::read_dir("."); }"#,
        "std::fs::metadata",
    );
    assert_rejected(
        r#"fn bad(counter: &std::sync::atomic::AtomicUsize) { counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }"#,
        "std::sync::atomic",
    );
    assert_rejected(r#"static COUNTER: usize = 0;"#, "static item");
    assert_rejected(
        r#"thread_local! { static COUNTER: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }"#,
        "thread_local!",
    );
    assert_rejected(
        r#"fn bad() { unsafe { core::ptr::read(0 as *const u8); } }"#,
        "unsafe block",
    );
    assert_rejected(r#"extern "C" { fn mutate_world(); }"#, "extern block");
    assert_rejected(
        r#"fn bad(reader: impl std::io::Read) { let _: serde_json::Value = serde_json::from_reader(reader).unwrap(); }"#,
        "serde_json::from_reader",
    );
    assert_rejected(
        r#"use serde_json::from_reader as decode; fn bad(reader: impl std::io::Read) { let _: serde_json::Value = decode(reader).unwrap(); }"#,
        "serde_json::from_reader",
    );
    assert_rejected(r#"fn bad() { surprise!(42); }"#, "surprise!");
    assert_rejected(
        r#"fn bad() { crate::fixtures::fixture_text(); }"#,
        "crate::fixtures",
    );
    assert_rejected(r#"fn bad() { tokio::spawn(async {}); }"#, "tokio::spawn");
    assert_rejected(r#"fn bad() { ::UnknownCrate::mutate(); }"#, "UnknownCrate");
    assert_rejected(r#"unsafe fn bad() {}"#, "unsafe fn");
    assert_rejected(r#"unsafe trait Bad {}"#, "unsafe trait");
    assert_rejected(
        r#"struct Value; unsafe impl Send for Value {}"#,
        "unsafe impl",
    );
    assert_rejected(r#"fn bad() { asm!("nop"); }"#, "asm!");
    assert_rejected(r#"global_asm!("nop");"#, "global_asm!");
    assert_rejected(r#"macro_rules! generated { () => {} }"#, "macro_rules!");
    assert_only_findings(
        r#"
            const LIMIT: usize = 4;
            #[cfg(test)] static COUNTER: usize = 0;
            #[cfg(test)] unsafe fn test_only_unsafe() {}
            #[cfg(test)] unsafe trait TestOnlyUnsafe {}
            #[cfg(test)] extern "C" { fn test_only_foreign(); }
            #[cfg(test)] thread_local! { static TEST_ONLY: usize = 0; }
        "#,
        &[],
    );
    let unscanned_module_findings = scan_source_set(&[SourceUnit::new(
        "lib.rs",
        r#"fn bad() { crate::unscanned::mutate(); }"#,
    )]);
    assert!(
        unscanned_module_findings
            .iter()
            .any(|finding| finding.contains("crate::unscanned")),
        "an internal-looking path must still target scanned code: {unscanned_module_findings:?}"
    );
    let path_override_findings = scan_source_set(&[
        SourceUnit::new(
            "lib.rs",
            r#"#[path = "hidden/side.rs"] mod helper; fn run() { helper::pure(); }"#,
        ),
        SourceUnit::new("hidden/side.rs", "pub fn pure() {}"),
    ]);
    assert!(
        path_override_findings
            .iter()
            .any(|finding| finding.contains("#[path]")),
        "path-overridden modules must fail closed: {path_override_findings:?}"
    );
    for source in [
        r#"#[r#path = "hidden/side.rs"] mod helper;"#,
        r#"#[cfg_attr(feature = "hidden", path = "hidden/side.rs")] mod helper;"#,
        r#"#[cfg_attr(test, r#path = "hidden/side.rs")] mod helper;"#,
    ] {
        let findings = scan_source_set(&[SourceUnit::new("lib.rs", source)]);
        assert!(
            findings.iter().any(|finding| finding.contains("#[path]")),
            "raw or conditional path overrides must fail closed: {findings:?}"
        );
    }
    let unresolved_nested_findings = scan_source_set(&[SourceUnit::new(
        "lib.rs",
        r#"mod parent { mod helper; fn run() { helper::pure(); } }"#,
    )]);
    assert!(
        unresolved_nested_findings
            .iter()
            .any(|finding| finding.contains("unresolved module")),
        "contentless modules must resolve to scanned source: {unresolved_nested_findings:?}"
    );
    let misplaced_module_findings = scan_source_set(&[
        SourceUnit::new("lib.rs", "mod helper;"),
        SourceUnit::new("hidden/helper.rs", "pub fn pure() {}"),
    ]);
    assert!(
        misplaced_module_findings
            .iter()
            .any(|finding| finding.contains("unresolved module helper")),
        "a matching file stem at the wrong logical path must not satisfy mod resolution: {misplaced_module_findings:?}"
    );
    assert!(
        scan_source_set(&[
            SourceUnit::new("lib.rs", "mod directory; fn run() { directory::pure(); }"),
            SourceUnit::new("directory/mod.rs", "pub fn pure() {}"),
        ])
        .is_empty(),
        "the default x/mod.rs module form must resolve when scanned"
    );
    let unqualified_fixtures_findings = scan_source_set(&[SourceUnit::new(
        "lib.rs",
        r#"pub mod fixtures; fn bad() { fixtures::fixture_text(); }"#,
    )]);
    assert!(
        unqualified_fixtures_findings
            .iter()
            .any(|finding| finding.contains("fixtures::fixture_text")),
        "the excluded fixture module must not become an allowed symbol: {unqualified_fixtures_findings:?}"
    );
    assert!(
        scan_source_set(&[SourceUnit::new("lib.rs", "pub mod fixtures; fn pure() {}")]).is_empty(),
        "the canonical fixture declaration itself must remain allowed"
    );
    let test_only_path_override = scan_source_set(&[SourceUnit::new(
        "lib.rs",
        r#"#[cfg(test)] #[path = "hidden/test.rs"] mod helper; fn pure() {}"#,
    )]);
    assert!(
        test_only_path_override
            .iter()
            .any(|finding| finding.contains("#[path]")),
        "all path-overridden modules must fail closed, including cfg-test declarations: {test_only_path_override:?}"
    );
    let hidden_helper_findings = scan_source_set(&[
        SourceUnit::new(
            "lib.rs",
            r#"mod helper; fn bad() { crate::helper::hidden(); }"#,
        ),
        SourceUnit::new(
            "helper.rs",
            r#"pub fn hidden() { let _ = std::path::Path::new("x").exists(); }"#,
        ),
    ]);
    assert!(
        hidden_helper_findings
            .iter()
            .any(|finding| finding.contains("std::path::Path")),
        "a side effect hidden in another scanned module must be rejected: {hidden_helper_findings:?}"
    );
    let nested_hidden_helper_findings = scan_source_set(&[
        SourceUnit::new("lib.rs", "mod parent; fn run() { crate::parent::run(); }"),
        SourceUnit::new(
            "parent.rs",
            "mod helper; pub fn run() { helper::hidden(); }",
        ),
        SourceUnit::new(
            "parent/helper.rs",
            r#"pub fn hidden() { let _ = std::path::Path::new("x").exists(); }"#,
        ),
    ]);
    assert!(
        nested_hidden_helper_findings
            .iter()
            .any(|finding| finding.contains("std::path::Path")),
        "nested resolved modules must also be scanned: {nested_hidden_helper_findings:?}"
    );
    assert!(
        scan_source_set(&[
            SourceUnit::new("lib.rs", "mod parent; fn run() { crate::parent::run(); }"),
            SourceUnit::new("parent.rs", "mod helper; pub fn run() { helper::pure(); }",),
            SourceUnit::new("parent/helper.rs", "pub fn pure() {}"),
        ])
        .is_empty(),
        "nested modules resolved by Rust's default paths must remain usable"
    );
    let recursive_fixture =
        std::env::temp_dir().join(format!("cfp-lite-source-discovery-{}", std::process::id()));
    let _ = fs::remove_dir_all(&recursive_fixture);
    fs::create_dir_all(recursive_fixture.join("nested/deeper"))
        .expect("recursive discovery fixture directory must be created");
    fs::write(recursive_fixture.join("root.rs"), "fn root() {}")
        .expect("root discovery fixture must be written");
    fs::write(
        recursive_fixture.join("nested/deeper/future.rs"),
        "fn future() {}",
    )
    .expect("nested discovery fixture must be written");
    let recursively_discovered = rust_source_paths(&recursive_fixture)
        .into_iter()
        .map(|path| {
            path.strip_prefix(&recursive_fixture)
                .expect("fixture source must remain below fixture root")
                .to_path_buf()
        })
        .collect::<BTreeSet<_>>();
    fs::remove_dir_all(&recursive_fixture).expect("recursive discovery fixture must be removed");
    assert_eq!(
        recursively_discovered,
        BTreeSet::from([
            PathBuf::from("nested/deeper/future.rs"),
            PathBuf::from("root.rs"),
        ]),
        "future nested Rust sources must enter the recursive scan automatically"
    );
    assert!(
        scan_source_set(&[
            SourceUnit::new(
                "lib.rs",
                r#"mod helper; fn run() { let _ = helper::canonical_json("null"); }"#,
            ),
            SourceUnit::new(
                "helper.rs",
                r#"
                    use serde::{Deserialize, Serialize};
                    use serde_json::Value;
                    use std::collections::{BTreeMap, BTreeSet};

                    #[derive(Deserialize, Serialize)]
                    struct Record { value: Value }

                    pub fn canonical_json(input: &str) -> String {
                        let value: Value = serde_json::from_str(input).unwrap();
                        let mut map = BTreeMap::new();
                        map.insert("value", serde_json::to_value(&value).unwrap());
                        let mut keys = BTreeSet::new();
                        keys.insert("value");
                        let normalized = serde_json::json!({"map": map, "keys": keys});
                        let encoded = serde_json::to_string(&normalized).unwrap();
                        let digest = blake3::hash(encoded.as_bytes());
                        let mut output = format!("{digest}");
                        if matches!(value, Value::Null) { output.push_str("null"); }
                        output
                    }
                "#,
            ),
        ])
        .is_empty(),
        "the explicit deterministic API boundary must stay usable"
    );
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
        #[cfg(test)]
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
        mod local_a { pub struct Value; }
        mod local_b { pub struct Value; }
        use local_a as local_b;
        use local_b as local_a;
        fn alias_cycle_is_bounded() { let _ = local_a::Value; }
        mod rand { pub fn deterministic() {} }
        fn local_rand_is_allowed() { rand::deterministic(); }
        #[cfg(test)]
        use std as test_only_io;
        mod test_only_io { pub fn allowed() {} }
        fn test_alias_does_not_leak() { test_only_io::allowed(); }
    "#;
    assert_eq!(
        SideEffectScanner::scan(allowed).expect("allowed synthetic source must parse"),
        Vec::<String>::new(),
        "comments, strings, and cfg(test) items must not be reported"
    );

    let sources = production_sources();
    let review_source = sources
        .iter()
        .find(|unit| unit.path == Path::new("review.rs"))
        .expect("review.rs must be part of the production source closure");
    for required_symbol in [
        "BoundReviewProposalV1",
        "PersistentReviewChain",
        "PersistentReviewEvent",
        "REVIEW_LIFETIME_MS",
    ] {
        assert!(
            review_source.source.contains(required_symbol),
            "persistent review boundary must keep {required_symbol} in the scanned pure module"
        );
    }
    assert_eq!(
        scan_source_set(&sources),
        Vec::<String>::new(),
        "every recursively discovered production source must remain pure and deterministic"
    );
}
