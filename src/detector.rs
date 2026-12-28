use std::collections::{HashMap, HashSet, VecDeque};

use crate::storage::{
    AnomalyAction, AnomalyChange, AnomalyKind, AnomalyRecord, CollectionRound, ContainerHistory,
    ContainerSnapshot, MetricSample,
};

pub const HISTORY_WINDOW_MILLIS: i64 = 3_600_000;

const SUSTAIN_MILLIS: i64 = 30_000;
const WARMUP_MILLIS: i64 = 600_000;
const MAX_SPIKE_MILLIS: i64 = 3_600_000;
const MAX_SAMPLE_GAP_MILLIS: i64 = 60_000;
const BASELINE_TIME_CONSTANT_SECS: f64 = 1_800.0;
const SPIKE_DEVIATIONS: f64 = 4.0;
const MIN_CPU_SPIKE_PERCENT: f64 = 50.0;
const MIN_CPU_RISE_PERCENT: f64 = 25.0;
const BYTES_PER_MIB: f64 = 1_048_576.0;
const MIN_MEMORY_SPIKE_BYTES: f64 = 64.0 * BYTES_PER_MIB;
const MEMORY_LIMIT_PERCENT: f64 = 90.0;
const RESTART_WINDOW_MILLIS: i64 = 600_000;
const RESTART_THRESHOLD: i64 = 3;
const ORDINARY_EXIT_CODES: [i64; 4] = [0, 130, 137, 143];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExitStatus {
    pub code: i64,
    pub oom_killed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct OpenAnomaly {
    started_at: i64,
    peak: f64,
    threshold: f64,
}

impl OpenAnomaly {
    fn from_record(record: &AnomalyRecord) -> Self {
        Self {
            started_at: record.started_at,
            peak: record.observed_value.unwrap_or_default(),
            threshold: record.threshold_value.unwrap_or_default(),
        }
    }
}

#[derive(Debug, Default)]
struct Baseline {
    mean: f64,
    variance: f64,
    weight: f64,
    observed_millis: i64,
    last_observed_at: Option<i64>,
}

impl Baseline {
    fn observe(&mut self, now: i64, value: f64) {
        let elapsed = self
            .last_observed_at
            .map_or(0, |last| (now - last).clamp(0, MAX_SAMPLE_GAP_MILLIS));
        let seconds = (elapsed as f64 / 1_000.0).max(1.0);
        self.weight = self.weight * (-seconds / BASELINE_TIME_CONSTANT_SECS).exp() + seconds;
        let share = seconds / self.weight;
        let difference = value - self.mean;
        self.mean += share * difference;
        self.variance = (1.0 - share) * (self.variance + share * difference * difference);
        self.observed_millis += elapsed;
        self.last_observed_at = Some(now);
    }

    fn spike_threshold(&self) -> Option<f64> {
        (self.observed_millis >= WARMUP_MILLIS)
            .then(|| self.mean + SPIKE_DEVIATIONS * self.variance.sqrt())
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Breach {
    since: i64,
    peak: f64,
}

#[derive(Debug, Default)]
struct SustainedRule {
    breach: Option<Breach>,
    calm_since: Option<i64>,
    open: Option<OpenAnomaly>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Transition {
    Opened(OpenAnomaly),
    PeakRaised(OpenAnomaly),
    Resolved(i64),
}

impl SustainedRule {
    fn is_quiet(&self) -> bool {
        self.breach.is_none() && self.open.is_none()
    }

    fn evaluate(&mut self, now: i64, value: f64, threshold: Option<f64>) -> Option<Transition> {
        match self.open {
            Some(open) => self.follow_open(now, value, open),
            None => self.watch_for_breach(now, value, threshold),
        }
    }

    fn follow_open(&mut self, now: i64, value: f64, mut open: OpenAnomaly) -> Option<Transition> {
        if value >= open.threshold {
            self.calm_since = None;
            if value <= open.peak {
                return None;
            }
            open.peak = value;
            self.open = Some(open);
            return Some(Transition::PeakRaised(open));
        }
        let calm_since = *self.calm_since.get_or_insert(now);
        if now - calm_since < SUSTAIN_MILLIS {
            return None;
        }
        self.reset();
        Some(Transition::Resolved(calm_since))
    }

    fn watch_for_breach(
        &mut self,
        now: i64,
        value: f64,
        threshold: Option<f64>,
    ) -> Option<Transition> {
        let Some(threshold) = threshold.filter(|threshold| value >= *threshold) else {
            self.breach = None;
            return None;
        };
        let breach = self.breach.get_or_insert(Breach {
            since: now,
            peak: value,
        });
        breach.peak = breach.peak.max(value);
        if now - breach.since < SUSTAIN_MILLIS {
            return None;
        }
        let open = OpenAnomaly {
            started_at: breach.since,
            peak: breach.peak,
            threshold,
        };
        self.breach = None;
        self.open = Some(open);
        Some(Transition::Opened(open))
    }

    fn reset(&mut self) -> bool {
        let was_open = self.open.is_some();
        *self = Self::default();
        was_open
    }
}

#[derive(Debug, Default)]
struct SpikeRule {
    baseline: Baseline,
    rule: SustainedRule,
}

impl SpikeRule {
    fn learn(&mut self, now: i64, value: f64) {
        if self.rule.open.is_none_or(|open| now < open.started_at) {
            self.baseline.observe(now, value);
        }
    }

    fn evaluate(
        &mut self,
        now: i64,
        value: f64,
        minimum: impl Fn(&Baseline) -> f64,
    ) -> Option<Transition> {
        if self
            .rule
            .open
            .is_some_and(|open| now - open.started_at >= MAX_SPIKE_MILLIS)
        {
            self.reset();
            self.baseline.observe(now, value);
            return Some(Transition::Resolved(now));
        }
        let threshold = self
            .baseline
            .spike_threshold()
            .map(|threshold| threshold.max(minimum(&self.baseline)));
        let transition = self.rule.evaluate(now, value, threshold);
        if self.rule.is_quiet() {
            self.baseline.observe(now, value);
        }
        transition
    }

    fn forget_baseline(&mut self) {
        self.baseline = Baseline::default();
        self.rule.breach = None;
    }

    fn reset(&mut self) -> bool {
        self.baseline = Baseline::default();
        self.rule.reset()
    }
}

#[derive(Debug, Default)]
struct RestartRule {
    last_count: Option<i64>,
    recent: VecDeque<(i64, i64)>,
    last_restart_at: i64,
    open: Option<OpenAnomaly>,
}

impl RestartRule {
    fn record_count(&mut self, now: i64, count: i64) -> bool {
        let previous = self.last_count.replace(count);
        let restarts = previous.map_or(0, |previous| count - previous);
        if restarts > 0 {
            self.recent.push_back((now, restarts));
            self.last_restart_at = now;
        } else if restarts < 0 {
            self.recent.clear();
        }
        restarts != 0
    }

    fn evaluate(&mut self, now: i64) -> Option<Transition> {
        while self
            .recent
            .front()
            .is_some_and(|(at, _)| now - at > RESTART_WINDOW_MILLIS)
        {
            self.recent.pop_front();
        }
        let restarts: i64 = self.recent.iter().map(|(_, count)| count).sum();
        let observed = restarts as f64;
        match &mut self.open {
            Some(open) if observed > open.peak => {
                open.peak = observed;
                Some(Transition::PeakRaised(*open))
            }
            Some(_) if now - self.last_restart_at > RESTART_WINDOW_MILLIS => {
                self.open = None;
                Some(Transition::Resolved(now))
            }
            Some(_) => None,
            None if restarts >= RESTART_THRESHOLD => {
                let open = OpenAnomaly {
                    started_at: self.recent.front().map_or(now, |(at, _)| *at),
                    peak: observed,
                    threshold: RESTART_THRESHOLD as f64,
                };
                self.open = Some(open);
                Some(Transition::Opened(open))
            }
            None => None,
        }
    }

    fn stop(&mut self) -> bool {
        self.recent.clear();
        self.open.take().is_some()
    }
}

#[derive(Debug, Default)]
struct ExitRule {
    is_handled: bool,
    is_open: bool,
}

#[derive(Debug, Default)]
struct ContainerTracker {
    cpu: SpikeRule,
    memory: SpikeRule,
    memory_limit: SustainedRule,
    restarts: RestartRule,
    exit: ExitRule,
}

impl ContainerTracker {
    fn from_history(history: &ContainerHistory, now: i64) -> Self {
        let mut tracker = Self::default();
        tracker.exit.is_handled = has_exited(&history.state);
        for record in &history.open_anomalies {
            let open = Some(OpenAnomaly::from_record(record));
            match record.kind {
                AnomalyKind::CpuSpike => tracker.cpu.rule.open = open,
                AnomalyKind::MemorySpike => tracker.memory.rule.open = open,
                AnomalyKind::MemoryNearLimit => tracker.memory_limit.open = open,
                AnomalyKind::RestartLoop => {
                    tracker.restarts.open = open;
                    tracker.restarts.last_restart_at = now;
                }
                AnomalyKind::UnexpectedExit => tracker.exit.is_open = true,
            }
        }
        let mut restart_count = None;
        for sample in &history.samples {
            if restart_count
                .replace(sample.restart_count)
                .is_some_and(|previous| previous != sample.restart_count)
            {
                tracker.cpu.forget_baseline();
                tracker.memory.forget_baseline();
            }
            if let Some(cpu_percent) = sample.cpu_percent {
                tracker.cpu.learn(sample.collected_at, cpu_percent);
            }
            tracker
                .memory
                .learn(sample.collected_at, sample.memory_usage_bytes as f64);
        }
        tracker
    }

    fn evaluate(
        &mut self,
        now: i64,
        container: &ContainerSnapshot,
        exit: Option<ExitStatus>,
        changes: &mut ChangeLog<'_>,
    ) {
        if let Some(count) = container.restart_count
            && self.restarts.record_count(now, count)
        {
            self.cpu.forget_baseline();
            self.memory.forget_baseline();
        }
        if has_exited(&container.state) {
            changes.resolve_if(self.restarts.stop(), AnomalyKind::RestartLoop, now);
            self.evaluate_exit(now, exit, changes);
        } else {
            changes.resolve_if(
                std::mem::take(&mut self.exit).is_open,
                AnomalyKind::UnexpectedExit,
                now,
            );
            let transition = self.restarts.evaluate(now);
            changes.record(AnomalyKind::RestartLoop, transition);
        }
        if is_active(&container.state) {
            if let Some(sample) = &container.metrics {
                self.evaluate_usage(now, sample, changes);
            }
        } else {
            self.stop_usage_rules(now, changes);
        }
    }

    fn evaluate_usage(&mut self, now: i64, sample: &MetricSample, changes: &mut ChangeLog<'_>) {
        if let Some(cpu_percent) = sample.cpu_percent {
            let transition = self.cpu.evaluate(now, cpu_percent, |baseline| {
                (baseline.mean + MIN_CPU_RISE_PERCENT).max(MIN_CPU_SPIKE_PERCENT)
            });
            changes.record(AnomalyKind::CpuSpike, transition);
        }
        let usage = sample.memory_usage_bytes as f64;
        let transition = self.memory.evaluate(now, usage, |baseline| {
            baseline.mean + MIN_MEMORY_SPIKE_BYTES
        });
        changes.record(AnomalyKind::MemorySpike, transition);
        if sample.memory_limit_bytes > 0 {
            let used_percent = usage / sample.memory_limit_bytes as f64 * 100.0;
            let transition =
                self.memory_limit
                    .evaluate(now, used_percent, Some(MEMORY_LIMIT_PERCENT));
            changes.record(AnomalyKind::MemoryNearLimit, transition);
        }
    }

    fn stop_usage_rules(&mut self, now: i64, changes: &mut ChangeLog<'_>) {
        changes.resolve_if(self.cpu.reset(), AnomalyKind::CpuSpike, now);
        changes.resolve_if(self.memory.reset(), AnomalyKind::MemorySpike, now);
        changes.resolve_if(self.memory_limit.reset(), AnomalyKind::MemoryNearLimit, now);
    }

    fn evaluate_exit(&mut self, now: i64, exit: Option<ExitStatus>, changes: &mut ChangeLog<'_>) {
        let Some(exit) = exit.filter(|_| !self.exit.is_handled) else {
            return;
        };
        self.exit.is_handled = true;
        if self.exit.is_open || (!exit.oom_killed && ORDINARY_EXIT_CODES.contains(&exit.code)) {
            return;
        }
        self.exit.is_open = true;
        let message = if exit.oom_killed {
            format!(
                "Container ran out of memory and stopped with exit code {}",
                exit.code
            )
        } else {
            format!("Container stopped with exit code {}", exit.code)
        };
        changes.push(
            AnomalyKind::UnexpectedExit,
            AnomalyAction::Open {
                message,
                observed_value: exit.code as f64,
                threshold_value: None,
                started_at: now,
            },
        );
    }

    fn resolve_all(&mut self, now: i64, changes: &mut ChangeLog<'_>) {
        self.stop_usage_rules(now, changes);
        changes.resolve_if(self.restarts.stop(), AnomalyKind::RestartLoop, now);
        changes.resolve_if(self.exit.is_open, AnomalyKind::UnexpectedExit, now);
    }
}

struct ChangeLog<'a> {
    container_id: &'a str,
    changes: &'a mut Vec<AnomalyChange>,
}

impl ChangeLog<'_> {
    fn push(&mut self, kind: AnomalyKind, action: AnomalyAction) {
        self.changes.push(AnomalyChange {
            container_id: self.container_id.to_owned(),
            kind,
            action,
        });
    }

    fn resolve_if(&mut self, was_open: bool, kind: AnomalyKind, resolved_at: i64) {
        if was_open {
            self.push(kind, AnomalyAction::Resolve { resolved_at });
        }
    }

    fn record(&mut self, kind: AnomalyKind, transition: Option<Transition>) {
        let action = match transition {
            Some(Transition::Opened(open)) => AnomalyAction::Open {
                message: describe(kind, &open),
                observed_value: open.peak,
                threshold_value: Some(open.threshold),
                started_at: open.started_at,
            },
            Some(Transition::PeakRaised(open)) => AnomalyAction::RaisePeak {
                message: describe(kind, &open),
                observed_value: open.peak,
            },
            Some(Transition::Resolved(resolved_at)) => AnomalyAction::Resolve { resolved_at },
            None => return,
        };
        self.push(kind, action);
    }
}

#[derive(Debug, Default)]
pub struct Detector {
    trackers: HashMap<String, ContainerTracker>,
    has_evaluated: bool,
}

impl Detector {
    pub fn from_history(history: &[ContainerHistory], now: i64) -> Self {
        Self {
            trackers: history
                .iter()
                .map(|container| {
                    (
                        container.container_id.clone(),
                        ContainerTracker::from_history(container, now),
                    )
                })
                .collect(),
            has_evaluated: false,
        }
    }

    pub fn evaluate(
        &mut self,
        round: &CollectionRound,
        exits: &HashMap<String, ExitStatus>,
    ) -> Vec<AnomalyChange> {
        let now = round.collected_at;
        let mut changes = Vec::new();
        self.drop_missing_containers(round, &mut changes);
        for container in &round.containers {
            let was_stopped_before_monitoring = !self.has_evaluated && has_exited(&container.state);
            let tracker = self
                .trackers
                .entry(container.id.clone())
                .or_insert_with(|| {
                    let mut tracker = ContainerTracker::default();
                    tracker.exit.is_handled = was_stopped_before_monitoring;
                    tracker
                });
            let mut log = ChangeLog {
                container_id: &container.id,
                changes: &mut changes,
            };
            tracker.evaluate(now, container, exits.get(&container.id).copied(), &mut log);
        }
        self.has_evaluated = true;
        changes
    }

    fn drop_missing_containers(
        &mut self,
        round: &CollectionRound,
        changes: &mut Vec<AnomalyChange>,
    ) {
        let present: HashSet<&str> = round
            .containers
            .iter()
            .map(|container| container.id.as_str())
            .collect();
        self.trackers.retain(|container_id, tracker| {
            let is_present = present.contains(container_id.as_str());
            if !is_present {
                let mut log = ChangeLog {
                    container_id,
                    changes,
                };
                tracker.resolve_all(round.collected_at, &mut log);
            }
            is_present
        });
    }
}

fn is_active(state: &str) -> bool {
    matches!(state, "running" | "paused")
}

fn has_exited(state: &str) -> bool {
    matches!(state, "exited" | "dead")
}

fn describe(kind: AnomalyKind, open: &OpenAnomaly) -> String {
    let OpenAnomaly {
        peak, threshold, ..
    } = open;
    match kind {
        AnomalyKind::MemoryNearLimit => {
            format!("Memory usage reached {peak:.1}% of the limit (threshold {threshold:.0}%)")
        }
        AnomalyKind::CpuSpike => {
            format!("CPU usage reached {peak:.1}% (threshold {threshold:.1}%)")
        }
        AnomalyKind::MemorySpike => format!(
            "Memory usage reached {:.0} MiB (threshold {:.0} MiB)",
            peak / BYTES_PER_MIB,
            threshold / BYTES_PER_MIB
        ),
        AnomalyKind::RestartLoop => format!(
            "Container restarted {peak:.0} times within {} minutes",
            RESTART_WINDOW_MILLIS / 60_000
        ),
        AnomalyKind::UnexpectedExit => format!("Container stopped with exit code {peak:.0}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STEP: i64 = 5_000;
    const MIB: i64 = 1_048_576;

    struct Simulation {
        detector: Detector,
        now: i64,
    }

    #[derive(Clone, Copy)]
    struct Usage {
        cpu: f64,
        memory: i64,
        limit: i64,
    }

    const IDLE: Usage = Usage {
        cpu: 2.0,
        memory: 100 * MIB,
        limit: 1_000 * MIB,
    };

    impl Simulation {
        fn new() -> Self {
            Self {
                detector: Detector::default(),
                now: 0,
            }
        }

        fn round(
            &mut self,
            state: &str,
            restart_count: i64,
            usage: Option<Usage>,
            exit: Option<ExitStatus>,
        ) -> Vec<AnomalyChange> {
            self.now += STEP;
            let round = CollectionRound {
                collected_at: self.now,
                containers: vec![ContainerSnapshot {
                    id: "web".into(),
                    name: "web".into(),
                    image: "web".into(),
                    state: state.into(),
                    restart_count: Some(restart_count),
                    metrics: usage.map(|usage| sample(self.now, usage)),
                }],
            };
            let exits = exit.map(|exit| ("web".to_owned(), exit)).into_iter();
            self.detector.evaluate(&round, &exits.collect())
        }

        fn run(&mut self, usage: Usage, seconds: i64) -> Vec<AnomalyChange> {
            (0..seconds * 1_000 / STEP)
                .flat_map(|_| self.round("running", 0, Some(usage), None))
                .collect()
        }

        fn exit(&mut self, code: i64, oom_killed: bool) -> Vec<AnomalyChange> {
            self.round("exited", 0, None, Some(ExitStatus { code, oom_killed }))
        }
    }

    fn sample(collected_at: i64, usage: Usage) -> MetricSample {
        MetricSample {
            collected_at,
            cpu_percent: Some(usage.cpu),
            memory_usage_bytes: usage.memory,
            memory_limit_bytes: usage.limit,
            network_rx_bytes: 0,
            network_tx_bytes: 0,
            restart_count: 0,
        }
    }

    fn opened(changes: &[AnomalyChange]) -> Vec<AnomalyKind> {
        changes
            .iter()
            .filter(|change| matches!(change.action, AnomalyAction::Open { .. }))
            .map(|change| change.kind)
            .collect()
    }

    fn resolved(changes: &[AnomalyChange]) -> Vec<AnomalyKind> {
        changes
            .iter()
            .filter(|change| matches!(change.action, AnomalyAction::Resolve { .. }))
            .map(|change| change.kind)
            .collect()
    }

    fn busy() -> Usage {
        Usage { cpu: 180.0, ..IDLE }
    }

    #[test]
    fn cpu_spike_opens_once_and_resolves() {
        let mut simulation = Simulation::new();
        assert!(simulation.run(IDLE, 900).is_empty());
        let spike_started_at = simulation.now + STEP;
        let changes = simulation.run(busy(), 120);
        assert_eq!(opened(&changes), [AnomalyKind::CpuSpike]);
        assert!(matches!(
            changes[0].action,
            AnomalyAction::Open { started_at, .. } if started_at == spike_started_at
        ));
        assert!(resolved(&changes).is_empty());
        let calm = simulation.run(IDLE, 60);
        assert_eq!(resolved(&calm), [AnomalyKind::CpuSpike]);
        assert!(simulation.run(IDLE, 300).is_empty());
    }

    #[test]
    fn short_bursts_small_rises_and_warmup_stay_silent() {
        let mut warming = Simulation::new();
        assert!(warming.run(IDLE, 60).is_empty());
        assert!(warming.run(busy(), 120).is_empty());

        let mut simulation = Simulation::new();
        simulation.run(IDLE, 900);
        assert!(simulation.run(busy(), 20).is_empty());
        assert!(simulation.run(IDLE, 60).is_empty());
        let slightly_busy = Usage {
            cpu: 40.0,
            memory: 150 * MIB,
            ..IDLE
        };
        assert!(simulation.run(slightly_busy, 120).is_empty());
    }

    #[test]
    fn long_lasting_spike_becomes_the_new_normal() {
        let mut simulation = Simulation::new();
        simulation.run(IDLE, 900);
        let changes = simulation.run(busy(), 3 * 3_600);
        assert_eq!(opened(&changes), [AnomalyKind::CpuSpike]);
        assert_eq!(resolved(&changes), [AnomalyKind::CpuSpike]);
    }

    #[test]
    fn small_rise_over_steady_high_cpu_stays_silent() {
        let mut simulation = Simulation::new();
        simulation.run(busy(), 900);
        let slightly_busier = Usage { cpu: 190.0, ..IDLE };
        assert!(simulation.run(slightly_busier, 120).is_empty());
    }

    #[test]
    fn memory_spike_and_near_limit_are_reported_separately() {
        let mut simulation = Simulation::new();
        simulation.run(IDLE, 900);
        let higher = Usage {
            memory: 400 * MIB,
            ..IDLE
        };
        assert_eq!(
            opened(&simulation.run(higher, 60)),
            [AnomalyKind::MemorySpike]
        );

        let mut constrained = Simulation::new();
        let full = Usage {
            memory: 950 * MIB,
            ..IDLE
        };
        let changes = constrained.run(full, 60);
        assert_eq!(opened(&changes), [AnomalyKind::MemoryNearLimit]);
        let calm = constrained.run(IDLE, 60);
        assert_eq!(resolved(&calm), [AnomalyKind::MemoryNearLimit]);
    }

    #[test]
    fn restart_loop_needs_three_recent_restarts() {
        let mut simulation = Simulation::new();
        assert!(simulation.round("running", 7, Some(IDLE), None).is_empty());
        assert!(simulation.round("restarting", 9, None, None).is_empty());
        let changes = simulation.round("restarting", 10, None, None);
        assert_eq!(opened(&changes), [AnomalyKind::RestartLoop]);
        let stable: Vec<_> = (0..130)
            .flat_map(|_| simulation.round("running", 10, Some(IDLE), None))
            .collect();
        assert_eq!(resolved(&stable), [AnomalyKind::RestartLoop]);
        assert!(opened(&stable).is_empty());
    }

    #[test]
    fn exits_are_classified_and_resolved_on_restart() {
        for code in ORDINARY_EXIT_CODES {
            let mut simulation = Simulation::new();
            simulation.run(IDLE, 10);
            assert!(simulation.exit(code, false).is_empty(), "{code}");
        }
        for (code, oom_killed) in [(1, false), (137, true)] {
            let mut simulation = Simulation::new();
            simulation.run(IDLE, 10);
            let changes = simulation.exit(code, oom_killed);
            assert_eq!(opened(&changes), [AnomalyKind::UnexpectedExit]);
            assert!(simulation.exit(code, oom_killed).is_empty());
            let running = simulation.run(IDLE, 5);
            assert_eq!(resolved(&running), [AnomalyKind::UnexpectedExit]);
        }
    }

    #[test]
    fn waits_for_exit_details_and_ignores_exits_before_monitoring() {
        let mut simulation = Simulation::new();
        simulation.run(IDLE, 10);
        assert!(simulation.round("exited", 0, None, None).is_empty());
        assert_eq!(
            opened(&simulation.exit(1, false)),
            [AnomalyKind::UnexpectedExit]
        );
        assert!(Simulation::new().exit(1, false).is_empty());
    }

    #[test]
    fn stopping_or_removing_a_container_resolves_its_anomalies() {
        let full = Usage {
            memory: 950 * MIB,
            ..IDLE
        };
        let mut stopped = Simulation::new();
        stopped.run(full, 60);
        assert_eq!(
            resolved(&stopped.exit(0, false)),
            [AnomalyKind::MemoryNearLimit]
        );

        let mut removed = Simulation::new();
        removed.run(full, 60);
        let empty = CollectionRound {
            collected_at: removed.now + STEP,
            containers: vec![],
        };
        let changes = removed.detector.evaluate(&empty, &HashMap::new());
        assert_eq!(resolved(&changes), [AnomalyKind::MemoryNearLimit]);
    }

    #[test]
    fn restores_baseline_and_open_anomalies_from_history() {
        let mut history = ContainerHistory {
            container_id: "web".into(),
            state: "running".into(),
            samples: (1..=180).map(|step| sample(step * STEP, IDLE)).collect(),
            open_anomalies: vec![],
        };
        let now = 180 * STEP;
        let restored = |history: &ContainerHistory| Simulation {
            detector: Detector::from_history(std::slice::from_ref(history), now),
            now,
        };
        assert_eq!(
            opened(&restored(&history).run(busy(), 60)),
            [AnomalyKind::CpuSpike]
        );
        let crashed = restored(&history).exit(1, false);
        assert_eq!(opened(&crashed), [AnomalyKind::UnexpectedExit]);

        history.open_anomalies = vec![AnomalyRecord {
            id: 1,
            container_id: "web".into(),
            container_name: "web".into(),
            kind: AnomalyKind::CpuSpike,
            severity: "warning".into(),
            message: String::new(),
            observed_value: Some(200.0),
            threshold_value: Some(50.0),
            started_at: now - STEP,
            resolved_at: None,
        }];
        let mut simulation = restored(&history);
        assert!(simulation.run(busy(), 60).is_empty());
        assert_eq!(resolved(&simulation.run(IDLE, 60)), [AnomalyKind::CpuSpike]);
    }
}
