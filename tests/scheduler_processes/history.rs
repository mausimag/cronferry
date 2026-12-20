use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::types::Uuid;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExpectedOccurrence {
    pub job_id: Uuid,
    pub job_version: i64,
    pub occurrence: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Misfire {
    pub job_id: Uuid,
    pub job_version: i64,
    pub occurrence: DateTime<Utc>,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HistoryExecution {
    pub execution_id: Uuid,
    pub job_id: Uuid,
    pub job_version: i64,
    pub occurrence: DateTime<Utc>,
    pub trigger_kind: String,
    pub status: String,
    pub persisted_attempt: i32,
    pub attempt_rows: Vec<i32>,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct History {
    pub seed: u64,
    pub executions: Vec<HistoryExecution>,
    pub expected: Vec<ExpectedOccurrence>,
    pub misfires: Vec<Misfire>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HistoryReport {
    pub seed: u64,
    pub execution_count: usize,
    pub scheduled_occurrence_count: usize,
    pub attempt_count: usize,
    pub misfire_count: usize,
    pub expected_occurrence_count: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HttpObservation {
    pub key: Uuid,
    pub path: String,
}

pub struct ExpectedDelivery {
    pub execution_id: Uuid,
    pub path: String,
    pub count: usize,
}

impl History {
    pub fn check(&self) -> Result<HistoryReport, String> {
        let mut execution_ids = HashSet::new();
        let mut scheduled: HashMap<(Uuid, DateTime<Utc>), &HistoryExecution> = HashMap::new();
        let mut attempt_count = 0usize;

        for execution in &self.executions {
            if !execution_ids.insert(execution.execution_id) {
                return Err(format!(
                    "duplicate execution row for execution {}",
                    execution.execution_id
                ));
            }

            let mut seen_attempts = HashSet::new();
            for attempt in &execution.attempt_rows {
                if *attempt <= 0 || !seen_attempts.insert(*attempt) {
                    return Err(format!(
                        "invalid or duplicate attempt number {} for execution {}",
                        attempt, execution.execution_id
                    ));
                }
            }
            attempt_count += execution.attempt_rows.len();

            if matches!(
                execution.status.as_str(),
                "succeeded" | "failed" | "unknown" | "interrupted"
            ) && execution.persisted_attempt >= 0
            {
                let mut rows = execution.attempt_rows.clone();
                rows.sort_unstable();
                let expected: Vec<i32> = (1..=execution.persisted_attempt).collect();

                if rows != expected {
                    return Err(format!(
                        "terminal execution {} has persisted attempt counter {} but attempt rows {:?}",
                        execution.execution_id, execution.persisted_attempt, execution.attempt_rows
                    ));
                }
            }

            if execution.trigger_kind == "scheduled"
                && scheduled
                    .insert((execution.job_id, execution.occurrence), execution)
                    .is_some()
            {
                return Err(format!(
                    "duplicate scheduled occurrence job={} occurrence={}",
                    execution.job_id, execution.occurrence
                ));
            }
        }

        let expected_by_key: HashMap<(Uuid, DateTime<Utc>), i64> = self
            .expected
            .iter()
            .map(|item| ((item.job_id, item.occurrence), item.job_version))
            .collect();

        for (key, expected_version) in &expected_by_key {
            if let Some(execution) = scheduled.get(key) {
                if execution.job_version != *expected_version {
                    return Err(format!(
                        "job version mismatch job={} occurrence={} expected={} actual={}",
                        key.0, key.1, expected_version, execution.job_version
                    ));
                }
                continue;
            }

            match self
                .misfires
                .iter()
                .find(|misfire| misfire.job_id == key.0 && misfire.occurrence == key.1)
            {
                Some(_) => {}
                None => {
                    return Err(format!(
                        "missing eligible occurrence job={} occurrence={}",
                        key.0, key.1
                    ));
                }
            }
        }

        for key in scheduled.keys() {
            if !expected_by_key.contains_key(key) {
                return Err(format!(
                    "unexpected scheduled occurrence job={} occurrence={}",
                    key.0, key.1
                ));
            }
        }

        for misfire in &self.misfires {
            let key = (misfire.job_id, misfire.occurrence);
            if !expected_by_key.contains_key(&key) {
                return Err(format!(
                    "misfire was not in expected occurrences job={} occurrence={}",
                    misfire.job_id, misfire.occurrence
                ));
            }
            if scheduled.contains_key(&key) {
                return Err(format!(
                    "misfire was executed job={} occurrence={}",
                    misfire.job_id, misfire.occurrence
                ));
            }
        }

        Ok(HistoryReport {
            seed: self.seed,
            execution_count: self.executions.len(),
            scheduled_occurrence_count: scheduled.len(),
            attempt_count,
            misfire_count: self.misfires.len(),
            expected_occurrence_count: expected_by_key.len(),
        })
    }
}

pub fn check_http_observations(
    observed: &[HttpObservation],
    expected: &[ExpectedDelivery],
) -> Result<(), String> {
    let mut expected_by_key: HashMap<Uuid, &ExpectedDelivery> = HashMap::new();
    for delivery in expected {
        if expected_by_key
            .insert(delivery.execution_id, delivery)
            .is_some()
        {
            return Err(format!(
                "duplicate expected delivery entry for execution {}",
                delivery.execution_id
            ));
        }
    }

    let mut observed_counts: HashMap<Uuid, usize> = HashMap::new();

    for observation in observed {
        let Some(delivery) = expected_by_key.get(&observation.key) else {
            return Err(format!(
                "unexpected HTTP key {} observed at {}",
                observation.key, observation.path
            ));
        };

        if observation.path != delivery.path {
            return Err(format!(
                "unexpected HTTP path {} for execution {}; expected {}",
                observation.path, delivery.execution_id, delivery.path
            ));
        }

        *observed_counts.entry(observation.key).or_default() += 1;
    }

    for delivery in expected {
        let observed = observed_counts
            .get(&delivery.execution_id)
            .copied()
            .unwrap_or(0);

        if observed != delivery.count {
            return Err(format!(
                "delivery count mismatch for execution {} at {}: expected {}, observed {}",
                delivery.execution_id, delivery.path, delivery.count, observed
            ));
        }
    }

    Ok(())
}

pub fn expected_one(
    job_id: Uuid,
    job_version: i64,
    occurrence: DateTime<Utc>,
) -> ExpectedOccurrence {
    ExpectedOccurrence {
        job_id,
        job_version,
        occurrence,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn occurrence() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    fn execution(execution_id: Uuid) -> HistoryExecution {
        HistoryExecution {
            execution_id,
            job_id: Uuid::from_u128(1),
            job_version: 1,
            occurrence: occurrence(),
            trigger_kind: "scheduled".into(),
            status: "succeeded".into(),
            persisted_attempt: 1,
            attempt_rows: vec![1],
            created_at: occurrence(),
        }
    }

    #[test]
    fn checker_rejects_synthetic_duplicate_scheduled_occurrence() {
        let history = History {
            seed: 7,
            executions: vec![
                execution(Uuid::from_u128(10)),
                execution(Uuid::from_u128(11)),
            ],
            expected: vec![expected_one(Uuid::from_u128(1), 1, occurrence())],
            misfires: vec![],
        };

        let error = history.check().unwrap_err();
        assert!(error.contains("duplicate scheduled occurrence"), "{error}");
    }

    #[test]
    fn checker_rejects_missing_eligible_occurrence() {
        let history = History {
            seed: 7,
            executions: vec![],
            expected: vec![expected_one(Uuid::from_u128(1), 1, occurrence())],
            misfires: vec![],
        };

        let error = history.check().unwrap_err();
        assert!(error.contains("missing eligible occurrence"), "{error}");
    }

    #[test]
    fn checker_accepts_retry_and_rejects_missing_or_absent_final_attempt() {
        let execution_id = Uuid::from_u128(10);
        let mut retry = execution(execution_id);
        retry.persisted_attempt = 2;
        retry.attempt_rows = vec![1, 2];
        let mut history = History {
            seed: 7,
            executions: vec![retry],
            expected: vec![expected_one(Uuid::from_u128(1), 1, occurrence())],
            misfires: vec![],
        };

        let report = history.check().unwrap();
        assert_eq!(report.execution_count, 1);
        assert_eq!(report.scheduled_occurrence_count, 1);
        assert_eq!(report.attempt_count, 2);

        history.executions[0].attempt_rows = vec![1];
        let error = history.check().unwrap_err();
        assert!(error.contains("attempt counter"), "{error}");

        history.executions[0].attempt_rows.clear();
        let error = history.check().unwrap_err();
        assert!(error.contains("attempt rows []"), "{error}");
    }

    #[test]
    fn http_observations_accept_retry_and_reject_changed_second_key() {
        let execution_id = Uuid::from_u128(10);
        let observed = vec![
            HttpObservation {
                key: execution_id,
                path: "/retry".into(),
            },
            HttpObservation {
                key: execution_id,
                path: "/retry".into(),
            },
        ];
        let expected = vec![ExpectedDelivery {
            execution_id,
            path: "/retry".into(),
            count: 2,
        }];
        assert!(check_http_observations(&observed, &expected).is_ok());

        let changed = vec![
            HttpObservation {
                key: execution_id,
                path: "/retry".into(),
            },
            HttpObservation {
                key: Uuid::from_u128(11),
                path: "/retry".into(),
            },
        ];
        let error = check_http_observations(&changed, &expected).unwrap_err();
        assert!(error.contains("unexpected HTTP key"), "{error}");
    }
}
