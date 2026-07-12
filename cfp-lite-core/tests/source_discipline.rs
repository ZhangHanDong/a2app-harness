use std::fs;
use std::path::Path;

use syn::visit::{self, Visit};
use syn::{
    Attribute, ExprMacro, ExprPath, ImplItemFn, Item, ItemMod, ItemUse, Macro, Path as SynPath,
    UseTree,
};

#[derive(Default)]
struct SideEffectScanner {
    findings: Vec<String>,
}

impl SideEffectScanner {
    fn scan(source: &str) -> Result<Vec<String>, syn::Error> {
        let file = syn::parse_file(source)?;
        let mut scanner = Self::default();
        scanner.visit_file(&file);
        Ok(scanner.findings)
    }

    fn check_path(&mut self, path: &SynPath) {
        let segments = path
            .segments
            .iter()
            .map(|segment| segment.ident.to_string())
            .collect::<Vec<_>>();
        self.check_segments(&segments);
    }

    fn check_segments(&mut self, segments: &[String]) {
        let joined = segments.join("::");
        let std_module = segments.first().is_some_and(|segment| segment == "std")
            && segments.get(1).is_some_and(|segment| {
                matches!(
                    segment.as_str(),
                    "fs" | "env" | "net" | "thread" | "process"
                )
            });
        let clock = segments
            .iter()
            .any(|segment| matches!(segment.as_str(), "SystemTime" | "Instant" | "UNIX_EPOCH"));
        let entropy = segments.first().is_some_and(|segment| segment == "rand")
            || segments.iter().any(|segment| {
                matches!(
                    segment.as_str(),
                    "getrandom" | "thread_rng" | "OsRng" | "rand_core" | "rand_chacha"
                )
            });

        if std_module || clock || entropy {
            self.findings.push(joined);
        }
    }

    fn check_use_tree(&mut self, prefix: &mut Vec<String>, tree: &UseTree) {
        match tree {
            UseTree::Path(path) => {
                prefix.push(path.ident.to_string());
                self.check_use_tree(prefix, &path.tree);
                prefix.pop();
            }
            UseTree::Name(name) => {
                prefix.push(name.ident.to_string());
                self.check_segments(prefix);
                prefix.pop();
            }
            UseTree::Rename(rename) => {
                prefix.push(rename.ident.to_string());
                self.check_segments(prefix);
                prefix.pop();
            }
            UseTree::Glob(_) => {
                prefix.push("*".into());
                self.check_segments(prefix);
                prefix.pop();
            }
            UseTree::Group(group) => {
                for item in &group.items {
                    self.check_use_tree(prefix, item);
                }
            }
        }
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

fn is_cfg_test(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attribute| {
        if !attribute.path().is_ident("cfg") {
            return false;
        }
        let syn::Meta::List(list) = &attribute.meta else {
            return false;
        };
        list.tokens.to_string().replace(' ', "") == "test"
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

impl<'ast> Visit<'ast> for SideEffectScanner {
    fn visit_item(&mut self, item: &'ast Item) {
        if !is_cfg_test(item_attrs(item)) {
            visit::visit_item(self, item);
        }
    }

    fn visit_path(&mut self, path: &'ast SynPath) {
        self.check_path(path);
        visit::visit_path(self, path);
    }

    fn visit_expr_path(&mut self, expression: &'ast ExprPath) {
        self.check_path(&expression.path);
        visit::visit_expr_path(self, expression);
    }

    fn visit_expr_macro(&mut self, expression: &'ast ExprMacro) {
        self.check_macro(&expression.mac);
        visit::visit_expr_macro(self, expression);
    }

    fn visit_item_use(&mut self, item: &'ast ItemUse) {
        if !is_cfg_test(&item.attrs) {
            self.check_use_tree(&mut Vec::new(), &item.tree);
        }
    }

    fn visit_item_mod(&mut self, item: &'ast ItemMod) {
        if !is_cfg_test(&item.attrs) {
            visit::visit_item_mod(self, item);
        }
    }

    fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
        if !is_cfg_test(&item.attrs) {
            visit::visit_impl_item_fn(self, item);
        }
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
    assert_rejected("fn entropy() { let _ = getrandom(); }", "getrandom");
    assert_rejected(
        "use rand::{thread_rng, rngs::OsRng}; fn entropy() { let _ = thread_rng(); }",
        "rand::thread_rng",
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
