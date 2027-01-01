//! PostgreSQL date/time template patterns for `to_char`, `to_date` and
//! `to_timestamp`.
//!
//! PostgreSQL does not use `strftime`. Its templates are built from
//! case-insensitive keywords such as `YYYY`, `MM`, `HH24` and `MS`, with `FM`
//! suppressing padding and `"..."` quoting literal text. DataFusion's
//! identically named functions take chrono patterns (`%Y`), so SQL written for
//! PostgreSQL either fails to parse or, worse, returns the template as literal
//! text: `to_char(date '2025-01-02', 'YYYY')` yields `YYYY`.
//!
//! chrono cannot express several of these patterns (fill mode, week of month,
//! Julian day), so this module evaluates PostgreSQL's templates directly from
//! chrono's date components, following PostgreSQL's
//! `src/backend/utils/adt/formatting.c`. Templates containing `%` are left to
//! DataFusion's own functions untouched.

use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};

/// One token of a parsed template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Token {
    /// Literal text, including the contents of `"..."` quotes.
    Text(String),
    /// An uppercase keyword and whether `FM` (fill mode) precedes it.
    Keyword(String, bool),
}

/// Split a template into tokens. Keywords are kept verbatim so an unknown one
/// can be reported by name, as PostgreSQL does.
pub(super) fn tokenize(template: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut text = String::new();
    let mut chars = template.chars().peekable();
    while let Some(&c) = chars.peek() {
        match c {
            '"' => {
                chars.next();
                // Same `take_while` pitfall: stop before the closing quote.
                let mut quoted = String::new();
                while chars.peek().is_some_and(|&q| q != '"') {
                    quoted.push(chars.next().unwrap());
                }
                chars.next(); // closing quote
                if !text.is_empty() {
                    tokens.push(Token::Text(std::mem::take(&mut text)));
                }
                tokens.push(Token::Text(quoted));
            }
            '\\' => {
                chars.next();
                text.push(chars.next().unwrap_or('\\'));
            }
            _ if c.is_ascii_alphabetic() => {
                // `take_while` would consume the first non-letter too; stop
                // on `peek` instead so separators survive.
                let mut word = String::new();
                while chars.peek().is_some_and(char::is_ascii_alphabetic) {
                    word.push(chars.next().unwrap());
                }
                // `A.M.`, `P.M.`, `B.C.` and `A.D.` are keywords containing dots.
                if word.len() == 1
                    && matches!(word.as_str(), "A" | "P" | "B")
                    && chars.peek() == Some(&'.')
                {
                    word.push(chars.next().unwrap()); // dot
                    if chars.peek().is_some_and(char::is_ascii_alphabetic) {
                        word.push(chars.next().unwrap()); // letter
                    }
                    if chars.peek() == Some(&'.') {
                        word.push(chars.next().unwrap()); // dot
                    }
                }
                // `HH12` and `HH24` end in digits.
                if word.eq_ignore_ascii_case("HH")
                    && matches!(chars.peek(), Some('1') | Some('2'))
                    && chars.clone().take(2).collect::<String>()
                        == if chars.peek() == Some(&'1') {
                            "12"
                        } else {
                            "24"
                        }
                {
                    word.push(chars.next().unwrap());
                    word.push(chars.next().unwrap());
                }
                if !text.is_empty() {
                    tokens.push(Token::Text(std::mem::take(&mut text)));
                }
                // Adjacent keywords without a separator (`YYYYMMDD`): split
                // the run greedily by longest known keyword.
                let mut rest = word.as_str();
                while !rest.is_empty() {
                    let len = KEYWORD_LENGTHS
                        .iter()
                        .copied()
                        .filter(|&n| n <= rest.len())
                        .find(|&n| is_keyword(&rest[..n].to_ascii_uppercase()))
                        .unwrap_or(rest.len());
                    tokens.push(Token::Keyword(rest[..len].to_owned(), false));
                    rest = &rest[len..];
                }
            }
            _ => {
                chars.next();
                text.push(c);
            }
        }
    }
    if !text.is_empty() {
        tokens.push(Token::Text(text));
    }
    // `FM` and `FX` are modifiers, not keywords: fold a leading one into the
    // keyword that follows it, in either order.
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len());
    for token in tokens {
        let Token::Keyword(word, _) = &token else {
            out.push(token);
            continue;
        };
        let (mut rest, mut fill) = (word.as_str(), false);
        loop {
            let upper = rest.to_ascii_uppercase();
            if upper.starts_with("FM") && rest.len() > 2 {
                fill = true;
                rest = &rest[2..];
            } else if upper.starts_with("FX") && rest.len() > 2 {
                rest = &rest[2..];
            } else {
                break;
            }
        }
        // `TH` is a suffix modifier (`DDTH` -> `02nd`); the formatter strips
        // it. `MONTH` is the one keyword that legitimately ends in TH.
        out.push(Token::Keyword(rest.to_owned(), fill));
    }
    out
}

/// Whether a template uses PostgreSQL's syntax rather than a chrono `%`
/// pattern that DataFusion's own functions already understand.
pub(super) fn is_postgres_template(template: &str) -> bool {
    !template.contains('%')
}

/// Whether `keyword` (uppercase) is one PostgreSQL defines, optionally with a
/// `TH` (ordinal) or `SP` (spelled-out) suffix on a numeric keyword.
fn is_keyword(keyword: &str) -> bool {
    let base = keyword
        .strip_suffix("TH")
        .or_else(|| keyword.strip_suffix("SP"))
        .unwrap_or(keyword);
    numeric_width(base).is_some()
        || matches!(
            keyword,
            "MONTH" | "MON" | "DAY" | "DY" | "RM" | "AM" | "PM" | "A.M." | "P.M."
        )
}

/// Keyword lengths to try when splitting a run of adjacent keywords, longest
/// first.
const KEYWORD_LENGTHS: [usize; 6] = [5, 4, 3, 2, 1, 0];

/// Number of digits PostgreSQL zero-pads each numeric keyword to, or `None`
/// for non-numeric or undefined keywords.
fn numeric_width(keyword: &str) -> Option<usize> {
    Some(match keyword {
        "YYYY" | "IYYY" => 4,
        "YYY" | "IYY" => 3,
        "YY" | "IY" | "CC" => 2,
        "MM" | "DD" | "D" | "ID" | "HH" | "HH12" | "HH24" | "MI" | "SS" | "W" | "IW" => 2,
        "DDD" | "IDDD" | "WW" | "MS" | "SSSS" => 3,
        "US" => 6,
        "J" => 0,
        _ => return None,
    })
}

const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];

/// A month or day name in the case of `keyword`: all-uppercase keywords give
/// an uppercased name, mixed-case keywords (`Month`, `Mon`) a capitalized one.
fn cased(name: &str, keyword: &str) -> String {
    if keyword.chars().all(char::is_uppercase) {
        name.to_uppercase()
    } else {
        // Capitalize only the first letter, as PostgreSQL does for `Month`.
        let mut c = name.chars();
        match c.next() {
            Some(f) => f.to_uppercase().collect::<String>() + &c.as_str().to_lowercase(),
            None => String::new(),
        }
    }
}

/// The English ordinal suffix PostgreSQL's `TH` modifier appends.
fn ordinal(day: u32) -> &'static str {
    match day % 100 {
        11..=13 => "th",
        1 => "st",
        2 => "nd",
        3 => "rd",
        _ => "th",
    }
}

/// Format `dt` with a PostgreSQL template.
pub(super) fn format(dt: NaiveDateTime, template: &str) -> Result<String, String> {
    let date = dt.date();
    let iso = date.iso_week();
    let (year, month, day) = (date.year(), date.month(), date.day());
    // PostgreSQL numbers days 1-7 from Sunday. `W` is the week of the month
    // with the 1st-7th always in week 1, whatever weekday the month starts on
    // (verified against PostgreSQL for months starting on each weekday).
    let weekday = date.weekday().num_days_from_sunday() + 1;
    let week_of_month = (day - 1) / 7 + 1;
    let (hour, minute, second, nano) = (dt.hour(), dt.minute(), dt.second(), dt.nanosecond());
    let mut out = String::new();
    for token in tokenize(template) {
        match token {
            Token::Text(t) => out.push_str(&t),
            Token::Keyword(k, fill) => {
                // `TH` (ordinal suffix) and `SP` (spellout) modifiers; only
                // `TH` is supported, on numeric keywords.
                // Matching is case-insensitive; keep the spelling for names.
                let original = k.clone();
                let k = k.to_ascii_uppercase();
                let th =
                    k.ends_with("TH") && k != "MONTH" && numeric_width(&k[..k.len() - 2]).is_some();
                // The suffix keeps its own case: `TH` -> ND, `th` -> nd.
                let suffix_upper = original.ends_with("TH");
                let k = if th { k[..k.len() - 2].to_owned() } else { k };
                // Numeric keywords are zero-padded unless `FM`; month and day
                // names are blank-padded to 9 unless `FM`.
                let digits = |value: u32, width: usize| {
                    if fill {
                        value.to_string()
                    } else {
                        format!("{value:0width$}")
                    }
                };
                let text = match k.as_str() {
                    "YYYY" | "YEAR" | "YYY" | "YY" => {
                        let y = year.unsigned_abs();
                        match k.as_str() {
                            "YYYY" | "YEAR" => digits(y, 4),
                            "YYY" => digits(y % 1000, 3),
                            _ => digits(y % 100, 2),
                        }
                    }
                    "IYYY" | "IYY" | "IY" => {
                        let y = iso.year().unsigned_abs();
                        match k.as_str() {
                            "IYYY" => digits(y, 4),
                            "IYY" => digits(y % 1000, 3),
                            _ => digits(y % 100, 2),
                        }
                    }
                    "CC" => digits(((year + 99) / 100).unsigned_abs(), 2),
                    "Q" => ((month - 1) / 3 + 1).to_string(),
                    "MM" => digits(month, 2),
                    "DD" => digits(day, 2),
                    "D" => weekday.to_string(),
                    "ID" => date.weekday().number_from_monday().to_string(),
                    "DDD" | "IDDD" => digits(date.ordinal(), 3),
                    "W" => week_of_month.to_string(),
                    "WW" => digits(date.ordinal().div_ceil(7), 2),
                    "IW" => digits(iso.week(), 2),
                    "HH24" => digits(hour, 2),
                    // A 12-hour clock never shows 00: midnight and noon are 12.
                    "HH" | "HH12" => digits(hour % 12, 2).replace("00", "12"),
                    "MI" => digits(minute, 2),
                    "SS" => digits(second, 2),
                    "MS" => digits(nano / 1_000_000, 3),
                    "US" => digits(nano / 1_000, 6),
                    "SSSS" => digits(hour * 3600 + minute * 60 + second, 0),
                    // Month and day names follow the case of the keyword
                    // itself (`Mon` -> `Jan`, `MON` -> `JAN`) and are
                    // blank-padded to 9 unless `FM`.
                    _ if matches!(k.as_str(), "MONTH" | "MON") => {
                        let full = MONTHS[(month - 1) as usize];
                        let name = cased(full, &original);
                        // Abbreviations are never padded; full names pad to 9.
                        if k == "MON" {
                            name[..3].to_owned()
                        } else if fill {
                            name
                        } else {
                            format!("{name:9}")
                        }
                    }
                    "RM" => {
                        // Roman month numeral, padded to 4; `rm` is lowercase.
                        let roman = match month {
                            1 => "I",
                            2 => "II",
                            3 => "III",
                            4 => "IV",
                            5 => "V",
                            6 => "VI",
                            7 => "VII",
                            8 => "VIII",
                            9 => "IX",
                            10 => "X",
                            11 => "XI",
                            _ => "XII",
                        };
                        let roman = if original == "rm" {
                            roman.to_lowercase()
                        } else {
                            roman.to_owned()
                        };
                        if fill { roman } else { format!("{roman:4}") }
                    }
                    _ if matches!(k.as_str(), "DAY" | "DY") => {
                        let full = DAYS[(weekday - 1) as usize];
                        let name = cased(full, &original);
                        if k == "DY" {
                            name[..3].to_owned()
                        } else if fill {
                            name
                        } else {
                            format!("{name:9}")
                        }
                    }
                    "AM" | "PM" | "A.M." | "P.M." => {
                        // The template's own spelling is kept; only A/P varies.
                        let a = if hour < 12 { "A" } else { "P" };
                        if k.ends_with('.') {
                            format!("{a}.M.")
                        } else {
                            format!("{a}M")
                        }
                    }
                    "AD" | "A.D." | "BC" | "B.C." => {
                        let bc = year <= 0;
                        match (k.contains('.'), bc) {
                            (false, false) => "AD".into(),
                            (false, true) => "BC".into(),
                            (true, false) => "A.D.".into(),
                            (true, true) => "B.C.".into(),
                        }
                    }
                    "J" => {
                        // PostgreSQL's J is the Julian day number of the date
                        // at noon, i.e. an integer with no fractional part.
                        date.signed_duration_since(NaiveDate::from_ymd_opt(2000, 1, 1).unwrap())
                            .num_days()
                            + 2_451_545
                    }
                    .to_string(),
                    "TZH" | "TZM" | "OF" => {
                        // Values here have no zone; report UTC like `+00:00`.
                        match k.as_str() {
                            "TZH" => "+00".to_owned(),
                            "TZM" => "00".to_owned(),
                            _ => "+00".to_owned(),
                        }
                    }
                    // Without a time zone PostgreSQL emits nothing for TZ and
                    // `+00` for OF.
                    "TZ" => String::new(),
                    other => return Err(format!("unrecognized date/time keyword \"{other}\"")),
                };
                out.push_str(&text);
                if th {
                    let n: u32 = text.parse().unwrap_or(0);
                    let suffix = ordinal(n);
                    out.push_str(
                        if suffix_upper {
                            suffix.to_uppercase()
                        } else {
                            suffix.to_owned()
                        }
                        .as_str(),
                    );
                }
            }
        }
    }
    Ok(out)
}

/// Parse `input` according to a PostgreSQL template. PostgreSQL's `to_date`
/// and `to_timestamp` are lenient: they read the fields the template names
/// and ignore separators and trailing text. This follows that behaviour.
pub(super) fn parse(input: &str, template: &str) -> Result<NaiveDateTime, String> {
    let (mut year, mut month, mut day) = (1i32, 1u32, 1u32);
    let (mut hour, mut minute, mut second, mut nano) = (0u32, 0u32, 0u32, 0u32);
    let mut pm = None;
    let mut rest = input.trim_start();
    for token in tokenize(template) {
        match token {
            Token::Text(t) => rest = rest.trim_start_matches(t.trim_start()),
            Token::Keyword(k, fill) => {
                rest = rest.trim_start();
                let k = k.to_ascii_uppercase();
                if let Some(width) = numeric_width(&k) {
                    let max = if fill { usize::MAX } else { width.max(2) };
                    let n = rest
                        .chars()
                        .take(max)
                        .take_while(char::is_ascii_digit)
                        .count();
                    if n == 0 {
                        return Err(format!("invalid value {rest:?} for {k}"));
                    }
                    let value: u32 = rest[..n].parse().expect("ascii digits");
                    rest = &rest[n..];
                    match k.as_str() {
                        "YYYY" | "YYY" | "YY" | "IYYY" | "IYY" | "IY" => {
                            year = value as i32;
                            if k == "YY" {
                                year += if value < 70 { 2000 } else { 1900 };
                            }
                        }
                        "MM" => month = value,
                        "DD" | "D" | "ID" | "DDD" | "IDDD" | "W" | "WW" | "IW" => day = value,
                        "HH" | "HH12" | "HH24" => hour = value,
                        "MI" => minute = value,
                        "SS" => second = value,
                        "MS" => nano = value * 1_000_000,
                        "US" => nano = value * 1_000,
                        _ => {}
                    }
                } else if matches!(k.to_ascii_uppercase().as_str(), "MONTH" | "MON") {
                    let k = k.to_ascii_uppercase();
                    let lower = rest.to_ascii_lowercase();
                    let len = if k == "MON" { 3 } else { usize::MAX };
                    let (idx, name) = MONTHS
                        .iter()
                        .enumerate()
                        .find(|(_, m)| lower.starts_with(&m[..3.min(m.len())].to_ascii_lowercase()))
                        .ok_or_else(|| format!("invalid month name at {rest:?}"))?;
                    let consumed = MONTHS[idx].len().min(len);
                    rest = &rest[consumed..];
                    month = idx as u32 + 1;
                    let _ = name;
                } else if matches!(k.to_ascii_uppercase().as_str(), "DAY" | "DY") {
                    let k = k.to_ascii_uppercase();
                    let lower = rest.to_ascii_lowercase();
                    let consumed = if k == "DY" { 3 } else { usize::MAX };
                    let found = DAYS
                        .iter()
                        .find(|d| lower.starts_with(&d[..3].to_ascii_lowercase()))
                        .ok_or("invalid day name")?;
                    rest = &rest[found.len().min(consumed)..];
                } else {
                    match k.as_str() {
                        "AM" | "PM" | "A.M." | "P.M." => {
                            pm = Some(rest.to_ascii_uppercase().starts_with('P'));
                            rest = rest.trim_start_matches(['A', 'P', 'M', '.']);
                        }
                        "AD" | "BC" | "A.D." | "B.C." => {
                            if rest.to_ascii_uppercase().starts_with('B') && year > 0 {
                                year = 1 - year;
                            }
                            rest = rest
                                .trim_start_matches(|c: char| c.is_ascii_alphabetic() || c == '.');
                        }
                        other => return Err(format!("cannot parse with keyword \"{other}\"")),
                    }
                }
            }
        }
    }
    if pm == Some(true) {
        hour = hour % 12 + 12;
    } else if pm == Some(false) {
        hour %= 12;
    }
    let date = NaiveDate::from_ymd_opt(year, month, day).ok_or("date out of range")?;
    let time =
        NaiveTime::from_hms_nano_opt(hour, minute, second, nano).ok_or("time out of range")?;
    Ok(NaiveDateTime::new(date, time))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fmt(secs: i64, template: &str) -> String {
        format(
            chrono::DateTime::from_timestamp(secs, 123_000)
                .unwrap()
                .naive_utc(),
            template,
        )
        .unwrap()
    }

    /// Thursday 2 January 2025, 13:04:05.000123.
    const T1: i64 = 1_735_823_045;
    /// Monday 30 December 2024, 01:02:03.000123.
    const T2: i64 = 1_735_520_523;

    #[test]
    fn matches_postgres_formatting() {
        // Expected values recorded from PostgreSQL 18.4.
        let cases = [
            (T1, "YYYY-MM-DD HH24:MI:SS", "2025-01-02 13:04:05"),
            (T1, "FMDD/FMMM/YYYY", "2/1/2025"),
            (T1, "DD Mon YYYY", "02 Jan 2025"),
            (T1, "DD MON YYYY", "02 JAN 2025"),
            (T1, "Day, DD Month YYYY", "Thursday , 02 January   2025"),
            (T1, "FMDay FMDD, YYYY", "Thursday 2, 2025"),
            (T1, "FMMonth FMDD, YYYY", "January 2, 2025"),
            (T1, "DY DD MON YY", "THU 02 JAN 25"),
            (T1, "HH12:MI:SS AM", "01:04:05 PM"),
            (T1, "HH12:MI:SS P.M.", "01:04:05 P.M."),
            (T2, "HH12:MI:SS AM", "01:02:03 AM"),
            (
                T1,
                "YYYY-MM-DD\"T\"HH24:MI:SS.US",
                "2025-01-02T13:04:05.000123",
            ),
            (T1, "MS", "000"),
            (T1, "US", "000123"),
            (T1, "SSSS", "47045"),
            (T1, "J", "2460678"),
            (T1, "IYYY-IW-ID", "2025-01-4"),
            (T1, "DDD", "002"),
            (T1, "W", "1"),
            (T1, "WW", "01"),
            (T1, "Q", "1"),
            (T1, "CC", "21"),
            (T1, "YYYY BC", "2025 AD"),
            (T1, "YYYY A.D.", "2025 A.D."),
            (T1, "YYY", "025"),
            (T1, "YY", "25"),
            (T1, "RM", "I   "),
            (T1, "rm", "i   "),
            (T1, "FMRM", "I"),
            (T1, "DDth", "02nd"),
            (T1, "DDTH", "02ND"),
            (T1, "FMDDth", "2nd"),
            (T1, "dd-mm-yyyy", "02-01-2025"),
            (T1, "FXYYYY-MM-DD", "2025-01-02"),
            // Week of month: the 1st-7th are always week 1.
            // 2025-01-08 and 2025-01-12 are both in week 2.
            (T1 + 6 * 86_400, "W", "2"),
            (1736640000, "W", "2"),
        ];
        for (secs, template, expected) in cases {
            assert_eq!(fmt(secs, template), expected, "{template:?}");
        }
    }

    #[test]
    fn parses_postgres_templates() {
        let date = |s: &str| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").unwrap();
        // Expected values recorded from PostgreSQL 18.4.
        let cases = [
            ("2025-01-02", "YYYY-MM-DD", date("2025-01-02 00:00:00")),
            ("02/01/2025", "DD/MM/YYYY", date("2025-01-02 00:00:00")),
            (
                "2025-01-02 13:04",
                "YYYY-MM-DD HH24:MI",
                date("2025-01-02 13:04:00"),
            ),
            (
                "2025-01-02 01:04:05 PM",
                "YYYY-MM-DD HH12:MI:SS PM",
                date("2025-01-02 13:04:05"),
            ),
            ("2 Jan 2025", "DD Mon YYYY", date("2025-01-02 00:00:00")),
            (
                "January 2, 2025",
                "Month DD, YYYY",
                date("2025-01-02 00:00:00"),
            ),
            ("20250102", "YYYYMMDD", date("2025-01-02 00:00:00")),
            ("5-Jan-2025", "FMDD-FMMon-YYYY", date("2025-01-05 00:00:00")),
            ("  2025-01-02", "YYYY-MM-DD", date("2025-01-02 00:00:00")),
            (
                "2025-01-02 extra",
                "YYYY-MM-DD",
                date("2025-01-02 00:00:00"),
            ),
            (
                "2025-01-02T13:04:05Z",
                "YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"",
                date("2025-01-02 13:04:05"),
            ),
        ];
        for (input, template, expected) in cases {
            assert_eq!(
                parse(input, template).unwrap(),
                expected,
                "{input:?} with {template:?}"
            );
        }
    }

    #[test]
    fn rejects_unknown_keywords_like_postgres() {
        assert!(format(chrono::DateTime::UNIX_EPOCH.naive_utc(), "YYYY-MM-DD").is_ok());
        assert!(format(chrono::DateTime::UNIX_EPOCH.naive_utc(), "BOGUS").is_err());
        let err = parse("2025-01-02", "YYYY-BOGUS").unwrap_err();
        assert!(err.contains("BOGUS"), "{err}");
    }
}
