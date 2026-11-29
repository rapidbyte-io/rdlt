//! A child table's levels as the model names them: each level a segment of its table's path, the
//! column path, within the row above, of the array whose items the level's rows are.

#[cfg(test)]
mod tests;

/// The segment of a child table's level, whose rows are the items of the array at `path` in the
/// row above: the path's keys joined by `.`, each `.` and `\` within a key escaped by `\`, so a
/// table's path names its parent's table, one level up.
pub(super) fn level(path: &[String]) -> String {
    let escaped: Vec<String> = path
        .iter()
        .map(|key| key.replace('\\', "\\\\").replace('.', "\\."))
        .collect();
    escaped.join(".")
}

/// The first key of the column path a child table's `level` names: up to its first `.` that no
/// `\` escapes, unescaped.
pub(crate) fn first_key(level: &str) -> String {
    let mut key = String::new();
    let mut escaped = false;
    for character in level.chars() {
        match character {
            _ if escaped => {
                key.push(character);
                escaped = false;
            }
            '\\' => escaped = true,
            '.' => break,
            _ => key.push(character),
        }
    }
    key
}
