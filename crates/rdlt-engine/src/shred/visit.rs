//! The parse itself: serde seeds that walk a chunk's records as sonic-rs parses them, appending
//! each value to its column.

mod shared;
mod skip;
#[cfg(test)]
mod tests;

use std::cell::{Cell, RefCell, RefMut};
use std::fmt;

use rdlt_connector::Exclusion;
use serde::de::{self, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};

use super::ShredError;
use super::build::{Column, List, Record, Scalar};
use super::meter::{Columns, KEY, Meter, Over};
use super::observe::{Observed, Shape};
use super::render::{Render, Rendering};
pub(crate) use shared::{Fields, RecordSeed, Skipped, digits, scalar_of_digits, within_depth};
pub(crate) use skip::Skip;

/// Stack a nesting level may use before [`nest`] grows the stack, 128 KiB: more than any one level
/// of the parse uses, in every build.
const RED_ZONE: usize = 131_072;

/// Stack [`nest`] adds when it grows it, 1 MiB.
const SEGMENT: usize = 1_048_576;

/// Runs `parse`, one nesting level of a value, on more stack when little is left: a value at the
/// nesting limit needs more than a thread's stack in unoptimized builds.
pub(crate) fn nest<T>(parse: impl FnOnce() -> T) -> T {
    stacker::maybe_grow(RED_ZONE, SEGMENT, parse)
}

/// What a parse carries besides its columns: what its builders may take and the columns its
/// records may hold, why it stopped, and what it found that a later parse needs.
pub(crate) struct Context {
    fault: Cell<Option<ShredError>>,
    spoiled: Cell<bool>,
    /// Whether the chunk must be parsed again exactly.
    imprecise: Cell<bool>,
    /// Whether the fast parse read a float of zero since the last record was confirmed.
    zeroed: Cell<bool>,
    /// Whether the fast parse read a whole float of magnitude [`ROUNDED_FROM`] or more since the
    /// last record was confirmed.
    rounded: Cell<bool>,
    /// Whether the fast parse read a float since the last record was confirmed.
    floated: Cell<bool>,
    /// Whether a value of a column that stopped building held a float.
    json_floats: Cell<bool>,
    /// The text of the float the exact parse noted last, which JSON text renders as it was
    /// written.
    number: RefCell<String>,
    /// Whether `number` holds a note not yet handed out.
    noted: Cell<bool>,
    /// What the values of columns of JSON are rendered into, one after another.
    rendering: RefCell<Rendering>,
    /// How many objects the observing parse has opened.
    objects: Cell<u64>,
    pub(crate) meter: Meter,
    pub(crate) columns: Columns,
}

/// The smallest magnitude of a float the fast parse may have read from an integer beyond 64 bits,
/// rounding it: 2⁶³, below which every integer parses exactly.
const ROUNDED_FROM: f64 = 9_223_372_036_854_775_808.0;

/// Digits: the most significant digits of an exponent the fast parse reads, which stops adding
/// digits once the exponent is a thousand or more, so it reads `1e12345` as `1e1234`.
const READ_EXPONENT_DIGITS: usize = 4;

/// Bytes: fewer than any record takes that holds a number whose exponent the fast parse misreads
/// to another value, as only a mantissa of 650 digits or more brings an exponent of a thousand or
/// more within a float's range.
const MISREAD_RECORD_BYTES: usize = 512;

/// The integers a 38-digit decimal holds are below this in magnitude.
pub(crate) const DECIMAL_LIMIT: u128 = 100_000_000_000_000_000_000_000_000_000_000_000_000;

impl Context {
    /// A parse whose builders take what `meter` lets them, of records holding `columns`.
    pub(crate) fn new(meter: Meter, columns: Columns) -> Self {
        Self {
            fault: Cell::new(None),
            spoiled: Cell::new(false),
            imprecise: Cell::new(false),
            zeroed: Cell::new(false),
            rounded: Cell::new(false),
            floated: Cell::new(false),
            json_floats: Cell::new(false),
            number: RefCell::new(String::new()),
            noted: Cell::new(false),
            rendering: RefCell::new(Rendering::default()),
            objects: Cell::new(0),
            meter,
            columns,
        }
    }

    /// Stops the parse with `error`.
    pub(crate) fn fail<E: de::Error>(&self, error: ShredError) -> E {
        let message = error.to_string();
        self.fault.set(Some(error));
        E::custom(message)
    }

    /// Why the parse stopped, when it was the shredder that stopped it.
    pub(crate) fn fault(&self) -> Option<ShredError> {
        self.fault.take()
    }

    /// Whether a column stopped building.
    pub(crate) fn spoiled(&self) -> bool {
        self.spoiled.get()
    }

    /// Notes that a column stopped building.
    pub(crate) fn spoil(&self) {
        self.spoiled.set(true);
    }

    /// Notes `value`, a float the parse read, which may be an integer beyond 64 bits rounded to
    /// the float nearest it when it is whole and that large.
    ///
    /// A zero may be a number whose exponent is too long for a canonical text, which the fast
    /// parse reads as zero.
    pub(crate) fn float(&self, value: f64) {
        self.floated.set(true);
        if value.abs() >= ROUNDED_FROM && value.fract() == 0.0 {
            self.rounded.set(true);
        }
        if value == 0.0 {
            self.zeroed.set(true);
        }
    }

    /// Notes that the chunk must be parsed again exactly where the fast parse may have misread a
    /// number of the record `bytes`, which it has just read, and forgets the floats it read.
    ///
    /// It reads a float of a vast negative exponent as zero, as it reads `0.0`, and an integer
    /// beyond 64 bits as a whole float, as it reads `1.5e30`: the record must hold such a
    /// number's digits too. A zero, common in data, is confirmed fast where no exponent follows a
    /// digit. It reads an exponent of more than [`READ_EXPONENT_DIGITS`] significant digits as
    /// its first ones, which a long mantissa can bring within a float's range: a float of a
    /// record that long is confirmed where it holds no such exponent.
    pub(crate) fn confirm(&self, bytes: &[u8]) {
        let zeroed = self.zeroed.replace(false) && crate::json::may_hold_exponent(bytes);
        let rounded = self.rounded.replace(false);
        let floated = self.floated.replace(false);
        if zeroed || rounded {
            let long = crate::json::long_numbers(bytes);
            if zeroed && long.exponent || rounded && long.integer {
                self.reparse();
            }
        }
        if floated && bytes.len() >= MISREAD_RECORD_BYTES && misread_exponent(bytes) {
            self.reparse();
        }
    }

    /// Charges an observation `bytes` it holds: within its chunk's allowance, or beyond it as far
    /// as the flush's room beyond allows.
    ///
    /// # Errors
    ///
    /// [`ShredError::ColumnsBeyondText`] where neither has room.
    pub(crate) fn held<E: de::Error>(&self, bytes: u64) -> Result<(), E> {
        self.meter.charge(bytes).map_err(|Over| {
            let limit = self.meter.beyond_limit();
            self.fail(ShredError::ColumnsBeyondText(limit))
        })
    }

    /// Opens an object of the observing parse: its number, never 0 before 2^64 objects.
    pub(crate) fn object(&self) -> u64 {
        let object = self.objects.get().wrapping_add(1);
        self.objects.set(object);
        object
    }

    /// Notes that the chunk must be parsed again exactly.
    pub(crate) fn reparse(&self) {
        self.imprecise.set(true);
    }

    /// Whether the chunk must be parsed again exactly.
    pub(crate) fn imprecise(&self) -> bool {
        self.imprecise.get()
    }

    /// Notes that a value of a column that stopped building held a float.
    pub(crate) fn json_float(&self) {
        self.json_floats.set(true);
    }

    /// Whether a value of a column that stopped building held a float: building it again as JSON
    /// text then needs the number as it was written.
    pub(crate) fn json_floats(&self) -> bool {
        self.json_floats.get()
    }

    /// Notes `text`, the float the exact parse visits next, in place of any note before it.
    ///
    /// The exact parse notes every float it visits, so a note a visitor leaves is overwritten
    /// before another float of the parse can be rendered with it.
    pub(crate) fn note_number(&self, text: &str) {
        let mut number = self.number.borrow_mut();
        number.clear();
        number.push_str(text);
        self.noted.set(true);
    }

    /// What a value of a column of JSON is rendered into, readied for it.
    pub(crate) fn rendering(&self) -> RefMut<'_, Rendering> {
        let mut rendering = self.rendering.borrow_mut();
        rendering.clear();
        rendering
    }

    /// Hands `write` the text of the float being visited, where the exact parse noted it, and
    /// forgets the note.
    pub(crate) fn noted_number<T>(&self, write: impl FnOnce(Option<&str>) -> T) -> T {
        let noted = self.noted.replace(false);
        write(noted.then_some(self.number.borrow().as_str()))
    }
}

/// The error that stops a parse whose builders would take more than its meter has room for.
pub(crate) fn over<E: de::Error>(_: Over) -> E {
    E::custom("the chunk's builders would take more than it was admitted for")
}

/// The position of an object key among a record's fields, trying `hint` first; none for a key
/// whose value is `skipped`.
struct Field<'a, S> {
    record: &'a mut Record,
    hint: usize,
    context: &'a Context,
    skipped: S,
}

impl<'de, S: Skipped> DeserializeSeed<'de> for Field<'_, S> {
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Option<usize>, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<S: Skipped> Visitor<'_> for Field<'_, S> {
    type Value = Option<usize>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an object key")
    }

    fn visit_str<E: de::Error>(self, name: &str) -> Result<Option<usize>, E> {
        if self.skipped.skips(name) {
            return Ok(None);
        }
        let context = self.context;
        self.record
            .position(name, self.hint, &context.columns, &context.meter)
            .map_err(|error| context.fail(error))?
            .ok_or_else(|| over(Over))
            .map(Some)
    }
}

/// One record, which is an object, appended as a row of `record`, without the values of the
/// top-level keys `excluded` names.
pub(crate) struct Row<'a> {
    pub(crate) record: &'a mut Record,
    pub(crate) context: &'a Context,
    pub(crate) excluded: Option<&'a Exclusion>,
}

impl Fields for Row<'_> {
    fn context(&self) -> &Context {
        self.context
    }

    fn fields<'de, A: MapAccess<'de>>(self, map: A) -> Result<(), A::Error> {
        match self.excluded {
            Some(excluded) => object(self.record, map, self.context, 1, excluded),
            None => object(self.record, map, self.context, 1, ()),
        }
    }
}

/// Appends the object `map`, `depth` levels deep, as one row of `record`; the value of a key
/// `skipped` names is parsed and checked, and neither observed nor built.
fn object<'de, A: MapAccess<'de>, S: Skipped>(
    record: &mut Record,
    mut map: A,
    context: &Context,
    depth: u64,
    skipped: S,
) -> Result<(), A::Error> {
    nest(move || {
        let capacity = record.capacity();
        let mut fields = 0;
        while let Some(position) = map.next_key_seed(Field {
            record: &mut *record,
            hint: fields,
            context,
            skipped,
        })? {
            let Some(position) = position else {
                map.next_value_seed(Skip {
                    context,
                    depth: depth + 1,
                })?;
                continue;
            };
            let column = record
                .field(position)
                .map_err(|error| context.fail(error))?;
            map.next_value_seed(Value {
                column,
                context,
                depth: depth + 1,
                capacity,
            })?;
            fields += 1;
        }
        record.end_row(fields, &context.meter).map_err(over)
    })
}

/// One value, `depth` levels deep, appended to `column`, which a column made for it is sized for
/// `capacity` rows of.
pub(crate) struct Value<'a> {
    pub(crate) column: &'a mut Column,
    pub(crate) context: &'a Context,
    pub(crate) depth: u64,
    pub(crate) capacity: usize,
}

impl<'a> Value<'a> {
    fn scalar<E: de::Error>(self, value: Scalar<'_>) -> Result<(), E> {
        match self
            .column
            .scalar(value, self.capacity, &self.context.meter)
        {
            Ok(true) => Ok(()),
            Ok(false) if self.column.renders_as_read() && value.observed().renders_as_read() => {
                let meter = &self.context.meter;
                self.column.render(self.capacity, meter).map_err(over)?;
                let mut rendering = self.context.rendering();
                rendering.scalar(value, meter).map_err(over)?;
                self.column.json(&rendering.text, meter).map_err(over)
            }
            Ok(false) => {
                if let Scalar::Float(_) = value {
                    self.context.json_float();
                }
                self.spoil();
                Ok(())
            }
            Err(refused) => Err(over(refused)),
        }
    }

    /// Stops the column building, since its values joined to `Json`, and checks the rest of this
    /// value instead; the floats it held are then rendered as JSON text, and the columns below it
    /// are no longer counted.
    fn spoil(self) -> Skip<'a> {
        let observed = self.column.observed();
        if observed.floats() {
            self.context.json_float();
        }
        self.context.columns.remove(observed.below());
        self.column.spoil();
        self.context.spoil();
        Skip {
            context: self.context,
            depth: self.depth,
        }
    }

    /// Makes the column, holding nulls only, one of what `observed` builds, sized as a value of it
    /// is; `observed` runs only for such a column.
    fn make<E: de::Error>(&mut self, observed: impl FnOnce() -> Observed) -> Result<(), E> {
        if let Column::Null(nulls) = *self.column {
            let observed = observed();
            if let Observed::Array(..) = observed {
                self.context
                    .columns
                    .add()
                    .map_err(|error| self.context.fail(error))?;
                self.context.meter.charge(KEY).map_err(over)?;
            }
            *self.column =
                Column::new(&observed, nulls, self.capacity, &self.context.meter).map_err(over)?;
        }
        Ok(())
    }
}

impl<'de> DeserializeSeed<'de> for Value<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        within_depth(self.depth, self.context)?;
        if let Column::Json(..) = self.column {
            let mut rendering = self.context.rendering();
            let render = Render {
                rendering: &mut rendering,
                context: self.context,
                depth: self.depth,
            };
            render.deserialize(deserializer)?;
            if rendering.unwritten {
                // The chunk is built again exactly, which keeps the float's text.
                drop(rendering);
                self.context.json_float();
                self.spoil();
                return Ok(());
            }
            let meter = &self.context.meter;
            // Only a JSON null renders as `null`; a string holding it is quoted.
            let appended = if rendering.text == "null" {
                self.column.null(meter)
            } else {
                self.column.json(&rendering.text, meter)
            };
            return appended.map_err(over);
        }
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Value<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.column.null(&self.context.meter).map_err(over)
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<(), E> {
        self.scalar(Scalar::Bool(value))
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<(), E> {
        self.scalar(Scalar::Int(value))
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<(), E> {
        self.scalar(i64::try_from(value).map_or(Scalar::Wide(value), Scalar::Int))
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<(), E> {
        self.context.float(value);
        // The fast parse reads a negative number too small for a float as negative zero, which
        // reads as zero, as the exact parse reads it.
        self.scalar(Scalar::Float(if value == 0.0 { 0.0 } else { value }))
    }

    fn visit_i128<E: de::Error>(self, value: i128) -> Result<(), E> {
        self.scalar(Scalar::Huge(value))
    }

    /// An integer beyond 38 digits, as its digits: the exact parse visits such integers so, since
    /// no other visit holds them and no JSON value visits bytes otherwise.
    fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<(), E> {
        let digits = digits(bytes, self.context)?;
        self.scalar(scalar_of_digits(digits))
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
        self.scalar(Scalar::Text(value))
    }

    fn visit_map<A: MapAccess<'de>>(mut self, map: A) -> Result<(), A::Error> {
        self.make(|| Observed::Object(Shape::default()))?;
        match self.column {
            Column::Struct(record) => object(record, map, self.context, self.depth, ()),
            _ => self.spoil().visit_map(map),
        }
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        nest(move || {
            self.make(|| Observed::Array(Box::new(Observed::Null), 0))?;
            let Column::List(list) = self.column else {
                return self.spoil().visit_seq(seq);
            };
            let mut items = 0;
            while seq
                .next_element_seed(Item {
                    list: &mut *list,
                    context: self.context,
                    depth: self.depth + 1,
                })?
                .is_some()
            {
                items += 1;
            }
            list.end_row(items)
                .map_err(|error| self.context.fail(error))
        })
    }
}

/// The next item of an array, `depth` levels deep, appended to `list`'s item column.
struct Item<'a> {
    list: &'a mut List,
    context: &'a Context,
    depth: u64,
}

impl<'de> DeserializeSeed<'de> for Item<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        let (column, capacity) = self.list.item(&self.context.meter).map_err(over)?;
        Value {
            column,
            context: self.context,
            depth: self.depth,
            capacity,
        }
        .deserialize(deserializer)
    }
}

/// Whether `bytes`, JSON text, may hold an exponent of more significant digits than the fast parse
/// reads: digits after a digit, an `e` and an optional sign, which a string may hold too.
fn misread_exponent(bytes: &[u8]) -> bool {
    memchr::memchr2_iter(b'e', b'E', bytes).any(|at| {
        if at == 0 || !bytes[at - 1].is_ascii_digit() {
            return false;
        }
        let rest = &bytes[at + 1..];
        let rest = rest
            .strip_prefix(b"+")
            .or_else(|| rest.strip_prefix(b"-"))
            .unwrap_or(rest);
        let digits = rest.iter().take_while(|byte| byte.is_ascii_digit());
        digits.skip_while(|byte| **byte == b'0').count() > READ_EXPONENT_DIGITS
    })
}
