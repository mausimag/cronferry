use std::fmt;

use chrono::{DateTime, Utc};
use croner::{Cron, parser::CronParser};
use jiff::{Timestamp, tz::TimeZone};
use uuid::Uuid;
use xxhash_rust::xxh64::xxh64;

const SECONDS_SEED: u64 = 0;
const MINUTES_SEED: u64 = 1;
const HOURS_SEED: u64 = 2;

#[derive(Clone, Debug)]
pub struct Schedule {
    resolved: String,
    cron: Cron,
}

impl Schedule {
    pub fn resolved(&self) -> &str {
        &self.resolved
    }

    pub fn cron(&self) -> &Cron {
        &self.cron
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleError(String);

impl fmt::Display for ScheduleError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ScheduleError {}

impl From<croner::errors::CronError> for ScheduleError {
    fn from(error: croner::errors::CronError) -> Self {
        Self(error.to_string())
    }
}

pub fn parse(expression: &str, job_id: Uuid) -> Result<Schedule, ScheduleError> {
    let fields: Vec<&str> = expression.split_whitespace().collect();
    if !matches!(fields.len(), 5 | 6) {
        return Err(ScheduleError(
            "cron expression must contain five or six fields".into(),
        ));
    }

    let mut resolved_fields = Vec::with_capacity(fields.len());

    for (index, field) in fields.iter().copied().enumerate() {
        let resolved = if field == "H" {
            let (seed, modulus) = match h_field(fields.len(), index) {
                Some(value) => value,
                None => {
                    return Err(ScheduleError(
                        "H is only supported as a whole field in seconds, minutes, and hours"
                            .into(),
                    ));
                }
            };

            (xxh64(job_id.as_bytes(), seed) % modulus).to_string()
        } else {
            field.to_owned()
        };

        resolved_fields.push(resolved);
    }

    let resolved = resolved_fields.join(" ");
    let cron = CronParser::builder().build().parse(&resolved)?;

    Ok(Schedule { resolved, cron })
}

pub fn resolve(expression: &str, job_id: Uuid) -> Result<String, ScheduleError> {
    parse(expression, job_id).map(|schedule| schedule.resolved)
}

fn h_field(field_count: usize, index: usize) -> Option<(u64, u64)> {
    match (field_count, index) {
        (6, 0) => Some((SECONDS_SEED, 60)),
        (6, 1) | (5, 0) => Some((MINUTES_SEED, 60)),
        (6, 2) | (5, 1) => Some((HOURS_SEED, 24)),
        _ => None,
    }
}

pub fn next_occurrence(
    cron: &Cron,
    timezone: &TimeZone,
    after: DateTime<Utc>,
) -> Result<DateTime<Utc>, ScheduleError> {
    let timestamp = Timestamp::try_from(std::time::SystemTime::from(after))
        .map_err(|error| ScheduleError(error.to_string()))?;
    let next = cron
        .find_next_occurrence(&timestamp.to_zoned_datetime(timezone.clone()), false)
        .map_err(ScheduleError::from)?;
    let system_time: std::time::SystemTime = next
        .timestamp()
        .try_into()
        .map_err(|error: jiff::Error| ScheduleError(error.to_string()))?;

    Ok(DateTime::<Utc>::from(system_time))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uuid(value: &str) -> Uuid {
        Uuid::parse_str(value).expect("fixture UUID is valid")
    }

    fn fixed_id() -> Uuid {
        uuid("01890f00-0000-7000-8000-0000000000ab")
    }

    #[test]
    fn xxh64_matches_independent_reference_vectors() {
        let long: Vec<u8> = (0..64).collect();

        for (input, seed, expected) in [
            (&[][..], 0u64, 0xef46_db37_51d8_e999u64),
            (b"a", 0, 0xd24e_c4f1_a98c_6e5b),
            (b"abc", 0, 0x44bc_2cf5_ad77_0999),
            (&long[..32], 0, 0xcbf5_9c51_16ff_32b4),
            (&long[..], 0, 0xf7c6_7301_db67_13f0),
            (fixed_id().as_bytes(), 0, 0xa0dc_b785_c32b_08a8),
            (fixed_id().as_bytes(), 1, 0x1355_fbec_0e70_1b6d),
            (fixed_id().as_bytes(), 2, 0xfdde_9f7e_30bb_49a9),
        ] {
            assert_eq!(xxh64(input, seed), expected, "seed {seed}");
        }
    }

    #[test]
    fn deterministic_placeholders_use_field_meaning_and_fixed_seeds() {
        let id = fixed_id();
        assert_eq!(resolve("H H H * * *", id).unwrap(), "0 13 1 * * *");
        assert_eq!(resolve("H H * * *", id).unwrap(), "13 1 * * *");
        assert_eq!(resolve("H * * * *", id).unwrap(), "13 * * * *");
        assert_eq!(resolve("0 H * * * *", id).unwrap(), "0 13 * * * *");
        assert_eq!(
            resolve("H H H * * *", id)
                .unwrap()
                .split_whitespace()
                .count(),
            6
        );
        assert_eq!(
            resolve("H H * * *", id).unwrap().split_whitespace().count(),
            5
        );

        let zero = uuid("00000000-0000-0000-0000-000000000000");
        assert_eq!(resolve("H H H * * *", zero).unwrap(), "54 28 23 * * *");
        assert_eq!(
            resolve("H H H * * *", uuid("ffffffff-ffff-ffff-ffff-ffffffffffff")).unwrap(),
            "8 45 20 * * *"
        );
    }

    #[test]
    fn ordinary_expressions_are_preserved_and_named_fields_work() {
        let id = fixed_id();
        assert_eq!(resolve("* * * * *", id).unwrap(), "* * * * *");
        assert_eq!(
            resolve("*/15 2,14 * JAN MON-FRI", id).unwrap(),
            "*/15 2,14 * JAN MON-FRI"
        );
        assert_eq!(resolve("0 0 * * THU", id).unwrap(), "0 0 * * THU");
        assert_eq!(resolve("0 0 29 2 *", id).unwrap(), "0 0 29 2 *");
    }

    #[test]
    fn rejects_unsupported_placeholder_forms_and_field_counts() {
        let id = fixed_id();

        for (expression, reason) in [
            ("", "empty"),
            ("* * * *", "four fields"),
            ("* * * * * * *", "seven fields"),
            ("H/5 * * * *", "step"),
            ("1,H * * * *", "list"),
            ("H-H * * * *", "range"),
            ("h * * * *", "lowercase"),
            ("0 0 0 H * *", "day of month"),
            ("0 0 0 * H *", "month"),
            ("0 0 0 * * H", "day of week"),
            ("0 0 H * * * extra", "count"),
        ] {
            assert!(parse(expression, id).is_err(), "{reason}: {expression}");
        }
    }

    #[test]
    fn parses_five_and_six_field_expressions() {
        let id = fixed_id();
        let five = parse("0 9 * * *", id).unwrap();
        let six = parse("30 0 9 * * *", id).unwrap();
        assert_eq!(five.resolved(), "0 9 * * *");
        assert_eq!(six.resolved(), "30 0 9 * * *");

        let timezone = TimeZone::UTC;
        let after = DateTime::parse_from_rfc3339("2026-01-01T08:59:59Z")
            .unwrap()
            .to_utc();
        assert_eq!(
            next_occurrence(five.cron(), &timezone, after)
                .unwrap()
                .to_rfc3339(),
            "2026-01-01T09:00:00+00:00"
        );
        let after = DateTime::parse_from_rfc3339("2026-01-01T09:00:29Z")
            .unwrap()
            .to_utc();
        assert_eq!(
            next_occurrence(six.cron(), &timezone, after)
                .unwrap()
                .to_rfc3339(),
            "2026-01-01T09:00:30+00:00"
        );
    }

    #[test]
    fn equivalent_five_and_six_field_minutes_match() {
        let id = fixed_id();
        let five = parse("H * * * *", id).unwrap();
        let six = parse("0 H * * * *", id).unwrap();
        let timezone = TimeZone::UTC;
        let after = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .to_utc();

        assert_eq!(
            next_occurrence(five.cron(), &timezone, after).unwrap(),
            next_occurrence(six.cron(), &timezone, after).unwrap()
        );
    }

    #[test]
    fn dst_gaps_folds_and_impossible_schedules_follow_existing_behavior() {
        let id = fixed_id();
        let new_york = TimeZone::get("America/New_York").unwrap();
        let gap = parse("30 2 * * *", id).unwrap();
        let after = DateTime::parse_from_rfc3339("2026-03-08T06:00:00Z")
            .unwrap()
            .to_utc();
        assert_eq!(
            next_occurrence(gap.cron(), &new_york, after)
                .unwrap()
                .to_rfc3339(),
            "2026-03-08T07:00:00+00:00"
        );

        let fold = parse("30 1 * * *", id).unwrap();
        let after = DateTime::parse_from_rfc3339("2026-11-01T04:00:00Z")
            .unwrap()
            .to_utc();
        assert_eq!(
            next_occurrence(fold.cron(), &new_york, after)
                .unwrap()
                .to_rfc3339(),
            "2026-11-01T05:30:00+00:00"
        );
        let after = DateTime::parse_from_rfc3339("2026-11-01T05:31:00Z")
            .unwrap()
            .to_utc();
        assert_eq!(
            next_occurrence(fold.cron(), &new_york, after)
                .unwrap()
                .to_rfc3339(),
            "2026-11-02T06:30:00+00:00"
        );

        let leap = parse("0 0 29 2 *", id).unwrap();
        let after = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .to_utc();
        assert_eq!(
            next_occurrence(leap.cron(), &TimeZone::UTC, after)
                .unwrap()
                .to_rfc3339(),
            "2028-02-29T00:00:00+00:00"
        );

        let impossible = parse("0 0 31 2 *", id).unwrap();
        assert!(
            next_occurrence(impossible.cron(), &TimeZone::UTC, after).is_err(),
            "February 31 has no occurrence"
        );
    }
}
