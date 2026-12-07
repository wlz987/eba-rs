use eba_rs::*;

#[test]
fn parse_pattern_exact() {
    let p = parse_pattern("a.b.c").unwrap();
    assert_eq!(p.literal, vec!["a", "b", "c"]);
    assert!(matches!(p.wildcard, Wildcard::None));
}

#[test]
fn parse_pattern_star_only_at_tail() {
    let p = parse_pattern("a.b.*").unwrap();
    assert_eq!(p.literal, vec!["a", "b"]);
    assert!(matches!(p.wildcard, Wildcard::Star));

    let bare = parse_pattern("*").unwrap();
    assert_eq!(bare.literal, Vec::<String>::new());
    assert!(matches!(bare.wildcard, Wildcard::Star));
}

#[test]
fn parse_pattern_globstar_only_at_tail() {
    let p = parse_pattern("a.**").unwrap();
    assert_eq!(p.literal, vec!["a"]);
    assert!(matches!(p.wildcard, Wildcard::Globstar));

    let bare = parse_pattern("**").unwrap();
    assert_eq!(bare.literal, Vec::<String>::new());
    assert!(matches!(bare.wildcard, Wildcard::Globstar));
}

#[test]
fn parse_pattern_mid_wildcard_is_literal() {
    let p = parse_pattern("a.*.c").unwrap();
    assert_eq!(p.literal, vec!["a", "*", "c"]);
    assert!(matches!(p.wildcard, Wildcard::None));

    let g = parse_pattern("a.**.c").unwrap();
    assert_eq!(g.literal, vec!["a", "**", "c"]);
    assert!(matches!(g.wildcard, Wildcard::None));
}

#[test]
fn pattern_matches_iff_pattern_matches_topic() {
    let cases = [
        ("a.b", "a.b", true),
        ("a.b", "a.b.c", false),
        ("a.*", "a.x", true),
        ("a.*", "a.x.y", false),
        ("a.**", "a", true),
        ("a.**", "a.x.y.z", true),
        ("*", "a", true),
        ("*", "a.b", false),
        ("**", "a.b.c", true),
        ("a.*.c", "a.*.c", true),
        ("a.*.c", "a.b.c", false),
    ];
    for (pattern, topic, expected) in cases {
        let p = parse_pattern(pattern).unwrap();
        assert_eq!(p.matches(topic), expected, "{pattern} ↔ {topic}");
    }
}

#[test]
fn split_topic_validates_then_splits() {
    assert_eq!(split_topic("a.b.c").unwrap(), vec!["a", "b", "c"]);
    assert_eq!(split_topic("a").unwrap(), vec!["a"]);
    assert!(split_topic("").is_err());
    assert!(split_topic("A").is_err());
}

#[test]
fn validate_topic_segment_rules() {
    assert!(validate_topic("a").is_ok());
    assert!(validate_topic("a.b_c.d1").is_ok());
    assert!(validate_topic("a_1.b2").is_ok());
    assert!(validate_topic("").is_err());
    assert!(validate_topic("a..b").is_err());
    assert!(validate_topic("A.b").is_err());
    assert!(validate_topic("a.-b").is_err());
    assert!(validate_topic("1d").is_err());
}
