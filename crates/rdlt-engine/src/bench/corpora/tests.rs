use std::num::NonZeroU64;

use super::{CHUNK_BYTES, CORPUS_BYTES, Corpus, PUSH_BYTES, arrays, corpus};
use crate::config::BatchPolicy;

#[test]
fn each_corpus_is_the_rows_its_seed_draws() {
    for (corpus, digest) in [
        (
            Corpus::Nested,
            "1ae2fbeb9aefb2ffbb5532e67f09adb6ac617bf275f8fef636fc5668568c225e",
        ),
        (
            Corpus::Sparse,
            "22a8050e3c812561d4df5425dbb52c19bcfab5ba8b1b6a618439e9b465501f8f",
        ),
        (
            Corpus::FlatNarrow,
            "7a43f6f71714132dbc881509e2aaa252153e049450f3c6728000fe5f6222ed15",
        ),
        (
            Corpus::Wide(200),
            "5ff96274cc6746321b28112eaa0230a9b5324de02033266724adcfcd1e84d8e4",
        ),
        (
            Corpus::StringHeavy,
            "bbd413d399caa86ccfb76e4be2733150f82e918d77d091e5c2693b2d6f33f32b",
        ),
        (
            Corpus::WithArrays,
            "eed42de58b12801c2a4728190e6cf45ae53b0fd69fd4c5da026b01550f026370",
        ),
        (
            Corpus::Orders,
            "5b2f71fd1b69c55e9a9dd72a06c7a0746620b2a78020768b3ae2e91d7b0389ab",
        ),
    ] {
        let mut hasher = blake3::Hasher::new();
        for push in corpus.pushes(1 << 18) {
            hasher.update(&push);
        }
        assert_eq!(hasher.finalize().to_hex().as_str(), digest, "{corpus:?}");
    }
}

#[test]
fn each_cliff_corpus_is_the_rows_its_seed_draws() {
    for (corpus, digest) in [
        (
            Corpus::ArrayForm,
            "68ebe681ed27c5870a889954c3d98734c6de8bc4fc1c51a5ae90df35ba81fdbe",
        ),
        (
            Corpus::DriftJson,
            "db1549339ff49a8dbe42d2337798432ebe9874cd91ae1482037ecda2d0f292e1",
        ),
        (
            Corpus::DriftScalar,
            "ddb6852fdd8e7f0ac0dc3449f6fdf14177d3bf9cb72ef616b0a2954f261e98d1",
        ),
        (
            Corpus::IntArrays,
            "6e215153f6fb2dfe90246be17132441d38261b45fc69b9a424284489d91647db",
        ),
        (
            Corpus::BigNumbers,
            "80d2eaab9fb4abb3898e37b90910f4481febc6f681d3bf10f63a6b064ae888bf",
        ),
        (
            Corpus::Pretty,
            "f50c45301e6e9eaa09f8acb1488a6036ad92b79c254a3742a3620d031646dc0c",
        ),
    ] {
        let mut hasher = blake3::Hasher::new();
        for push in corpus.pushes(1 << 18) {
            hasher.update(&push);
        }
        assert_eq!(hasher.finalize().to_hex().as_str(), digest, "{corpus:?}");
    }
}

#[test]
fn an_array_form_push_is_one_json_array_of_whole_rows() {
    for corpus in [Corpus::ArrayForm, Corpus::Pretty] {
        for push in corpus.pushes(1 << 18) {
            let rows: Vec<serde_json::Value> = serde_json::from_slice(&push).unwrap();
            assert!(rows.iter().all(serde_json::Value::is_object), "{corpus:?}");
        }
    }
}

#[test]
fn a_pretty_push_prints_its_rows_over_several_lines() {
    for push in Corpus::Pretty.pushes(1 << 18) {
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&push).unwrap();
        let lines = std::str::from_utf8(&push).unwrap().lines().count();
        assert!(
            lines >= rows.len() * 4,
            "{lines} lines for {} rows",
            rows.len()
        );
    }
}

#[test]
fn each_cliff_corpus_reaches_its_cliff() {
    let counts =
        |corpus: Corpus| crate::bench::shred_counted(&corpus.pushes(4 << 20), CHUNK_BYTES).unwrap();
    assert!(counts(Corpus::DriftJson).rebuilt > 0);
    assert!(counts(Corpus::DriftJson).exact > 0);
    assert!(counts(Corpus::IntArrays).tripped > 0);
    assert!(counts(Corpus::BigNumbers).exact > 0);
}

#[test]
fn a_drifting_corpus_drifts_in_one_row_of_four_thousand() {
    let per_push = NonZeroU64::new(8_000).unwrap();
    for (corpus, field) in [
        (Corpus::DriftScalar, "code"),
        (Corpus::DriftJson, "payload"),
    ] {
        let rows = corpus.rows(8_000, per_push).concat();
        for (index, line) in std::str::from_utf8(&rows).unwrap().lines().enumerate() {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            let drifted = !row[field].is_u64();
            assert_eq!(
                drifted,
                index % 4_000 == 3_999,
                "{corpus:?} row {index}: {line}"
            );
        }
    }
}

#[test]
fn a_sparse_corpus_carries_its_optional_key_third_in_one_row_of_ten_thousand() {
    let per_push = NonZeroU64::new(10_000).unwrap();
    let rows = Corpus::Sparse.rows(100_000, per_push).concat();
    let mut tagged = Vec::new();
    for (index, line) in std::str::from_utf8(&rows).unwrap().lines().enumerate() {
        let row: serde_json::Value = serde_json::from_str(line).unwrap();
        let Some(tag) = row.get("tag") else {
            continue;
        };
        // After the row's id and name, before the rest of its columns.
        let third = format!(r#"{{"id":{index},"name":"user-{index:07}","tag":""#);
        assert!(line.starts_with(&third), "row {index}: {line}");
        tagged.push((index, tag.as_str().unwrap().to_owned()));
    }
    let drawn = [
        (43_547, "t96"),
        (80_173, "t56"),
        (81_169, "t89"),
        (87_802, "t17"),
        (90_384, "t63"),
        (95_320, "t81"),
        (95_902, "t44"),
    ];
    assert_eq!(tagged, drawn.map(|(index, tag)| (index, tag.to_owned())));
}

#[test]
fn a_column_of_integers_drifting_to_strings_is_fitted_without_a_second_parse() {
    let pushes = Corpus::DriftScalar.pushes(4 << 20);
    let counts = crate::bench::shred_counted(&pushes, CHUNK_BYTES).unwrap();
    assert_eq!(counts.rebuilt, 0, "{counts:?}");
}

#[test]
fn a_corpus_is_cut_into_pushes_of_whole_lines_once_it_holds_its_bytes() {
    let row = |index: u64| format!(r#"{{"id":{index}}}"#);
    let pushes = corpus(10_000, 1_000, |index, _| row(index));
    let (last, full) = pushes.split_last().unwrap();
    assert!(full.iter().all(|push| (1_000..1_016).contains(&push.len())));
    assert!(!last.is_empty());
    assert!(pushes.iter().all(|push| push.ends_with(b"\n")));
    let text = String::from_utf8(pushes.concat()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert!(
        lines
            .iter()
            .zip(0..)
            .all(|(line, index)| *line == row(index))
    );
    let before_last = text.len() - lines.last().unwrap().len() - 1;
    assert!(
        before_last < 10_000 && text.len() >= 10_000,
        "{}",
        text.len()
    );
}

#[test]
fn a_corpus_whose_bytes_end_on_a_row_holds_no_row_more() {
    let pushes = corpus(50, 1_000, |_, _| "row!".to_owned());
    assert_eq!(pushes.concat(), b"row!\n".repeat(10));
}

/// An element of four bytes, of which a corpus of 60 bytes holds ten, refused past the
/// eleventh so a corpus that never holds its bytes ends.
fn element(index: u64) -> String {
    assert!(index <= 10, "element {index} of a corpus of ten");
    "row!".to_owned()
}

#[test]
fn an_array_corpus_whose_bytes_end_on_an_element_holds_no_element_more() {
    let pushes = arrays(60, 1_000, |index, _| element(index));
    assert_eq!(pushes, [format!("[{}]", ["row!"; 10].join(",\n"))]);
}

#[test]
fn an_array_corpus_whose_last_element_fills_a_push_ends_on_that_push() {
    let pushes = arrays(60, 5, |index, _| element(index));
    assert_eq!(pushes, vec![&b"[row!]"[..]; 10]);
}

#[test]
fn the_corpora_shredded_on_one_core_are_named_as_their_benchmarks() {
    let names: Vec<String> = Corpus::SHREDDED.into_iter().map(Corpus::name).collect();
    assert_eq!(
        names,
        [
            "nested",
            "sparse",
            "flat_narrow",
            "wide_200",
            "string_heavy"
        ]
    );
    assert_eq!(Corpus::WithArrays.name(), "with_arrays");
}

#[test]
fn a_corpus_s_first_rows_are_cut_into_pushes_of_a_count_of_lines() {
    let pushes = Corpus::Nested.rows(10, NonZeroU64::new(4).unwrap());
    let lines = |push: &bytes::Bytes| String::from_utf8(push.to_vec()).unwrap().lines().count();
    assert_eq!(pushes.iter().map(lines).collect::<Vec<_>>(), [4, 4, 2]);
    assert!(pushes.iter().all(|push| push.ends_with(b"\n")));
    let cut = pushes.concat();
    let whole = Corpus::Nested.pushes(1 << 12).concat();
    assert!(whole.starts_with(&cut));
    assert!(Corpus::Nested.rows(0, NonZeroU64::MIN).is_empty());
}

#[test]
fn an_order_holds_as_many_items_as_its_id_modulo_four_each_of_two_tags() {
    let pushes = Corpus::Orders.rows(8, NonZeroU64::new(8).unwrap());
    let text = String::from_utf8(pushes.concat()).unwrap();
    for (id, line) in text.lines().enumerate() {
        let row: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(row["id"], id);
        let items = row["items"].as_array().unwrap();
        assert_eq!(items.len(), id % 4);
        assert!(
            items
                .iter()
                .all(|item| item["tags"].as_array().unwrap().len() == 2)
        );
    }
    assert_eq!(Corpus::Orders.name(), "orders");
}

#[test]
fn a_wide_row_holds_its_columns_integers_and_strings_by_turns() {
    let pushes = Corpus::Wide(5_000).rows(2, NonZeroU64::MIN);
    let row: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&pushes[0]).unwrap();
    assert_eq!(row.len(), 5_000);
    assert!(row["c4998"].is_u64() && row["c4999"].is_string());
    assert_eq!(Corpus::Wide(5_000).name(), "wide_5000");
}

#[test]
fn the_benches_shred_four_pushes_of_the_engine_s_default_sizes() {
    let policy = BatchPolicy::default();
    assert_eq!(PUSH_BYTES as u64, policy.target_bytes().get());
    assert_eq!(CHUNK_BYTES, policy.chunk_bytes().get());
    assert_eq!(CORPUS_BYTES.div_ceil(PUSH_BYTES), 4);
}

#[test]
fn nested_rows_are_about_180_bytes() {
    let pushes = Corpus::Nested.pushes(CORPUS_BYTES);
    let bytes: usize = pushes.iter().map(bytes::Bytes::len).sum();
    let rows: usize = pushes
        .iter()
        .map(|push| String::from_utf8(push.to_vec()).unwrap().lines().count())
        .sum();
    let mean = (bytes - rows) / rows;
    assert!((178..=182).contains(&mean), "{mean} bytes a row");
}
