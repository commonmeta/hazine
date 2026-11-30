//! Calendar days, for versions named after a date (`2026_11_29`), without a
//! date library.

/// Days since 1970-01-01 of a civil date (Howard Hinnant's algorithm).
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The civil date of days since 1970-01-01.
pub(crate) fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// The days since 1970-01-01 of `2026_11_29` or `2026-11-29`; `None` for
/// anything else, or a day that doesn't exist (`2026_02_30`).
pub(crate) fn parse(value: &str) -> Option<i64> {
    let fields: Vec<&str> = value.split(['_', '-']).collect();
    let [year, month, day] = fields[..] else {
        return None;
    };
    let number = |field: &str, len: usize| {
        (field.len() == len && field.bytes().all(|b| b.is_ascii_digit()))
            .then(|| field.parse::<i64>().ok())
            .flatten()
    };
    let (year, month, day) = (number(year, 4)?, number(month, 2)?, number(day, 2)?);
    let days = days_from_civil(year, month, day);
    (civil_from_days(days) == (year, month, day)).then_some(days)
}

/// `2026_11_29`, or with another separator.
pub(crate) fn format(days: i64, separator: char) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}{separator}{month:02}{separator}{day:02}")
}

/// The (year, month) of a day.
pub(crate) fn month_of(days: i64) -> (i64, i64) {
    let (year, month, _) = civil_from_days(days);
    (year, month)
}

/// The first day of the month after the month of `days`.
pub(crate) fn next_month(days: i64) -> i64 {
    let (year, month) = month_of(days);
    if month == 12 {
        days_from_civil(year + 1, 1, 1)
    } else {
        days_from_civil(year, month + 1, 1)
    }
}

/// How long ago the current calendar month (UTC) began: a cache entry older
/// than this is from an earlier month. Monthly updates use it as the
/// cache's age limit, which a fixed 30 days isn't (February has 28).
pub(crate) fn since_month_start() -> std::time::Duration {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let days = (now.as_secs() / 86_400) as i64;
    let (year, month) = month_of(days);
    let start = days_from_civil(year, month, 1) as u64 * 86_400;
    std::time::Duration::from_secs(now.as_secs().saturating_sub(start))
}

/// Today (UTC), in days since 1970-01-01.
pub(crate) fn today() -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    (now.as_secs() / 86_400) as i64
}

/// How long ago the current day (UTC) began: a cache entry older than this
/// is from an earlier day.
pub(crate) fn since_day_start() -> std::time::Duration {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    std::time::Duration::from_secs(now.as_secs() % 86_400)
}

/// `20261130T102337Z`: a time (UTC), for names that must differ from one
/// import to the next.
pub(crate) fn stamp(time: std::time::SystemTime) -> String {
    let seconds = time
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let of_day = seconds % 86_400;
    format!(
        "{}T{:02}{:02}{:02}Z",
        format((seconds / 86_400) as i64, '\0').replace('\0', ""),
        of_day / 3600,
        of_day % 3600 / 60,
        of_day % 60
    )
}

/// `2026-11-30 10:23 UTC`: a time, for people.
pub(crate) fn minute(time: std::time::SystemTime) -> String {
    let seconds = time
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let of_day = seconds % 86_400;
    format!(
        "{} {:02}:{:02} UTC",
        format((seconds / 86_400) as i64, '-'),
        of_day / 3600,
        of_day % 3600 / 60
    )
}

/// The day of an HTTP date, `Sun, 29 Nov 2026 10:03:36 GMT`.
pub(crate) fn from_http_date(value: &str) -> Option<i64> {
    let mut fields = value.split_whitespace().skip(1);
    let day: i64 = fields.next()?.parse().ok()?;
    let month = match fields.next()? {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = fields.next()?.parse().ok()?;
    parse(&format!("{year:04}-{month:02}-{day:02}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_round_trip() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(parse("2026_11_29"), parse("2026-11-29"));
        let days = parse("2000_02_29").unwrap();
        assert_eq!(format(days, '_'), "2000_02_29");
        assert_eq!(format(days, '-'), "2000-02-29");
        for bad in [
            "2026_02_30",
            "2026_13_01",
            "2026_11",
            "26_11_29",
            "2026_11_29_x",
        ] {
            assert_eq!(parse(bad), None, "{bad}");
        }
        assert_eq!(
            from_http_date("Sun, 29 Nov 2026 10:03:36 GMT"),
            parse("2026_11_29")
        );
        assert_eq!(from_http_date("Sun, 29 Foo 2026 10:03:36 GMT"), None);
        assert_eq!(from_http_date(""), None);
        let feb3 = parse("2027_02_03").unwrap();
        assert_eq!(month_of(feb3), (2027, 2));
        assert_eq!(format(next_month(feb3), '_'), "2027_03_01");
        assert_eq!(
            format(next_month(parse("2026_12_31").unwrap()), '_'),
            "2027_01_01"
        );
        assert!(since_month_start() < std::time::Duration::from_secs(31 * 86_400));
        assert!(since_day_start() <= since_month_start());
        assert_eq!(
            stamp(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_796_034_217)),
            "20261130T102337Z"
        );
        assert_eq!(
            minute(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_796_034_217)),
            "2026-11-30 10:23 UTC"
        );
    }
}
