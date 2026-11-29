use super::{first_key, level};

#[test]
fn a_levels_first_key_is_the_first_key_of_the_column_path_it_names() {
    let cases: [(&[&str], &str, &str); 4] = [
        (&["a"], "a", "a"),
        (&["a", "b"], "a.b", "a"),
        (&["a.b", "c"], "a\\.b.c", "a.b"),
        (&["a\\", "b"], "a\\\\.b", "a\\"),
    ];
    for (path, segment, first) in cases {
        let path: Vec<String> = path.iter().map(|key| (*key).to_owned()).collect();
        assert_eq!(
            (level(&path).as_str(), first_key(segment)),
            (segment, first.to_owned())
        );
    }
}
