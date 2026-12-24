pub const ECOD_MIN_OBSERVATIONS: usize = 30;
pub const ECOD_MAD_SCALE: f64 = 1.4826;
pub const ECOD_MAD_MULTIPLIER: f64 = 3.0;

const DEGENERATE_SPREAD: f64 = 1e-12;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EcodThresholdKind {
    RobustMad,
    IqrFallback,
    DegenerateNone,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EcodItemScore {
    pub score: f64,
    pub is_anomaly: bool,
    pub top_feature_index: usize,
    pub top_feature_tail_percentile: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EcodResult {
    pub threshold: f64,
    pub threshold_kind: EcodThresholdKind,
    pub items: Vec<EcodItemScore>,
}

struct Column {
    sorted: Vec<f64>,
    floor: f64,
    left_skewed: bool,
}

#[derive(Clone, Copy)]
struct Branch {
    total: f64,
    top_index: usize,
    top_value: f64,
}

impl Branch {
    fn empty() -> Self {
        Self {
            total: 0.0,
            top_index: 0,
            top_value: f64::NEG_INFINITY,
        }
    }

    fn add(&mut self, index: usize, value: f64) {
        self.total += value;
        if value > self.top_value {
            self.top_index = index;
            self.top_value = value;
        }
    }
}

impl Column {
    fn new(values: Vec<f64>) -> Option<Self> {
        if values.is_empty() {
            return None;
        }
        let mut sorted = values;
        sorted.sort_by(f64::total_cmp);
        let count = sorted.len() as f64;
        let mean = sorted.iter().sum::<f64>() / count;
        let second = sorted
            .iter()
            .map(|value| (value - mean).powi(2))
            .sum::<f64>()
            / count;
        let third = sorted
            .iter()
            .map(|value| (value - mean).powi(3))
            .sum::<f64>()
            / count;
        let skewness = if second > 0.0 {
            third / second.powf(1.5)
        } else {
            0.0
        };
        Some(Self {
            floor: 1.0 / (2.0 * count),
            left_skewed: skewness < 0.0,
            sorted,
        })
    }

    fn tails(&self, value: f64) -> (f64, f64) {
        let count = self.sorted.len() as f64;
        let at_most = self.sorted.partition_point(|item| *item <= value) as f64;
        let below = self.sorted.partition_point(|item| *item < value) as f64;
        let left = (at_most / count).max(self.floor);
        let right = ((count - below) / count).max(self.floor);
        (-left.ln(), -right.ln())
    }
}

pub fn ecod_scores(matrix: &[Vec<Option<f64>>]) -> Option<EcodResult> {
    if matrix.len() < ECOD_MIN_OBSERVATIONS {
        return None;
    }
    let width = matrix.first()?.len();
    if width == 0 || matrix.iter().any(|row| row.len() != width) {
        return None;
    }
    let present = |value: &Option<f64>| value.filter(|number| number.is_finite());
    let columns: Vec<Option<Column>> = (0..width)
        .map(|index| {
            Column::new(
                matrix
                    .iter()
                    .filter_map(|row| present(&row[index]))
                    .collect(),
            )
        })
        .collect();
    let active = columns.iter().filter(|column| column.is_some()).count();
    if active == 0 {
        return None;
    }
    let scored: Vec<(f64, usize, f64)> = matrix
        .iter()
        .map(|row| row_score(row, &columns, active))
        .collect();
    let scores: Vec<f64> = scored.iter().map(|(score, _, _)| *score).collect();
    let (threshold, threshold_kind) = threshold(&scores)?;
    let items = scored
        .into_iter()
        .map(|(score, top_feature_index, tail)| EcodItemScore {
            score,
            is_anomaly: threshold_kind != EcodThresholdKind::DegenerateNone && score > threshold,
            top_feature_index,
            top_feature_tail_percentile: tail,
        })
        .collect();
    Some(EcodResult {
        threshold,
        threshold_kind,
        items,
    })
}

fn row_score(row: &[Option<f64>], columns: &[Option<Column>], active: usize) -> (f64, usize, f64) {
    let mut left = Branch::empty();
    let mut right = Branch::empty();
    let mut skew = Branch::empty();
    let mut used = 0usize;
    for (index, (value, column)) in row.iter().zip(columns).enumerate() {
        let (Some(value), Some(column)) = (value.filter(|number| number.is_finite()), column)
        else {
            continue;
        };
        let (left_tail, right_tail) = column.tails(value);
        left.add(index, left_tail);
        right.add(index, right_tail);
        skew.add(
            index,
            if column.left_skewed {
                left_tail
            } else {
                right_tail
            },
        );
        used += 1;
    }
    if used == 0 {
        return (0.0, 0, 1.0);
    }
    let scale = active as f64 / used as f64;
    let winner = [left, right, skew]
        .into_iter()
        .max_by(|first, second| first.total.total_cmp(&second.total))
        .unwrap_or_else(Branch::empty);
    (
        winner.total * scale,
        winner.top_index,
        (-winner.top_value).exp().clamp(0.0, 1.0),
    )
}

fn threshold(scores: &[f64]) -> Option<(f64, EcodThresholdKind)> {
    let mut sorted = scores.to_vec();
    if sorted.iter().any(|score| !score.is_finite()) {
        return None;
    }
    sorted.sort_by(f64::total_cmp);
    let median = quantile_sorted(&sorted, 0.5)?;
    let mut deviations: Vec<f64> = sorted.iter().map(|score| (score - median).abs()).collect();
    deviations.sort_by(f64::total_cmp);
    let mad = quantile_sorted(&deviations, 0.5)?;
    if mad > DEGENERATE_SPREAD {
        return Some((
            median + ECOD_MAD_MULTIPLIER * ECOD_MAD_SCALE * mad,
            EcodThresholdKind::RobustMad,
        ));
    }
    let lower = quantile_sorted(&sorted, 0.25)?;
    let upper = quantile_sorted(&sorted, 0.75)?;
    let spread = upper - lower;
    if spread > DEGENERATE_SPREAD {
        return Some((
            upper + ECOD_MAD_MULTIPLIER * spread,
            EcodThresholdKind::IqrFallback,
        ));
    }
    Some((upper, EcodThresholdKind::DegenerateNone))
}

fn quantile_sorted(sorted: &[f64], probability: f64) -> Option<f64> {
    let last = sorted.len().checked_sub(1)?;
    let position = last as f64 * probability;
    let lower = position.floor() as usize;
    let upper = (lower + 1).min(last);
    Some(sorted[lower] + position.fract() * (sorted[upper] - sorted[lower]))
}
