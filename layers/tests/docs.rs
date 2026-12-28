use cray_layers::{Docs, register_docs, submit_docs};

submit_docs!("submit-docs-test", "eng", "English docs");
submit_docs!("submit-docs-test", "ru", "Русские доки");
submit_docs!("submit-docs-other", "eng", "Other docs");

#[test]
fn submit_docs_registers_into_docs_registry() {
    let mut docs = Docs::new();
    register_docs(&mut docs);
    assert_eq!(docs.get("submit-docs-test", "eng"), Some("English docs"));
    assert_eq!(docs.get("submit-docs-test", "ru"), Some("Русские доки"));
    assert_eq!(docs.get("submit-docs-other", "eng"), Some("Other docs"));
}

#[test]
fn docs_get_missing_is_none() {
    let mut docs = Docs::new();
    register_docs(&mut docs);
    assert_eq!(docs.get("does-not-exist", "eng"), None);
    assert_eq!(docs.get("submit-docs-test", "de"), None);
}

#[test]
#[should_panic(expected = "duplicate layer name")]
fn docs_rejects_duplicate_key() {
    let mut docs = Docs::new();
    docs.add("dup", "eng", "first");
    docs.add("dup", "eng", "second");
}

#[test]
fn docs_names_lists_unique_sorted_names() {
    let mut docs = Docs::new();
    docs.add("udp", "eng", "udp en");
    docs.add("tcp", "ru", "tcp ru");
    docs.add("tcp", "eng", "tcp en");
    docs.add("auth", "eng", "auth en");
    assert_eq!(docs.names(), vec!["auth", "tcp", "udp"]);
}

#[test]
fn docs_names_with_langs_groups_languages_by_name() {
    let mut docs = Docs::new();
    docs.add("udp", "ru", "udp ru");
    docs.add("tcp", "ru", "tcp ru");
    docs.add("tcp", "eng", "tcp en");
    docs.add("udp", "eng", "udp en");
    docs.add("auth", "eng", "auth en");
    assert_eq!(
        docs.names_with_langs(),
        vec![
            ("auth", vec!["eng"]),
            ("tcp", vec!["eng", "ru"]),
            ("udp", vec!["eng", "ru"]),
        ]
    );
}
