//! A child table's path below its stream's table: a segment for each table level, the column
//! path, within the row of the level above, of the array whose items the level's rows are.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use rdlt_connector::limits::MAX_TABLE_PATH_KEY_BYTES;

/// The segment of the table level whose rows are the items of the array at `path` within its
/// parent row: the path's keys joined by `.`, each `.` and `\` within a key escaped by `\`, so
/// no two paths share a segment.
pub(crate) fn segment<S: AsRef<str> + Clone + Into<Arc<str>>>(path: &[S]) -> Arc<str> {
    // A level of one key that holds no `.` or `\` is that key, shared where it is an `Arc`.
    if let [key] = path
        && !key.as_ref().contains(['.', '\\'])
    {
        return key.clone().into();
    }
    let mut segment = String::new();
    for (index, key) in path.iter().enumerate() {
        if index > 0 {
            segment.push('.');
        }
        for character in key.as_ref().chars() {
            if matches!(character, '.' | '\\') {
                segment.push('\\');
            }
            segment.push(character);
        }
    }
    Arc::from(segment)
}

/// The keys of the column path a level's `segment` names, each as the source wrote it.
pub(crate) fn keys(segment: &str) -> Vec<String> {
    let mut keys = vec![String::new()];
    let mut escaped = false;
    for character in segment.chars() {
        let key = keys.last_mut().expect("a segment names a key at least");
        match character {
            _ if escaped => {
                key.push(character);
                escaped = false;
            }
            '\\' => escaped = true,
            '.' => keys.push(String::new()),
            _ => key.push(character),
        }
    }
    keys
}

/// Whether a table can be named after the level `segment`: each key it names holds 1 to
/// [`MAX_TABLE_PATH_KEY_BYTES`] bytes, so an array whose key does not names no table, whatever
/// its level.
pub(crate) fn nameable(segment: &str) -> bool {
    keys(segment)
        .iter()
        .all(|key| !key.is_empty() && key.len() <= MAX_TABLE_PATH_KEY_BYTES)
}
