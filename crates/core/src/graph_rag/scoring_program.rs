// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::{
    ScoreFeature, ScoringEvaluation, ScoringFeatureSource, ScoringSpec, ScoringSpecError,
    TimestampIntUnit,
};
use std::fmt;

/// Composition of the ordered terms, before the shared decay factors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ScoringCombination {
    /// `sum(weight * value)`, preserving the existing ScoringSpec arithmetic.
    WeightedSum,
    /// `product(value.powf(weight))`. A zero weight contributes one.
    /// Negative bases with fractional exponents fail with `NonFiniteScore`.
    WeightedProduct,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MissingScoringFeature {
    /// Fail rather than silently ranking an incomplete set of declared signals.
    /// One missing signal fails the entire scored request, including OPTIONAL NULLs.
    Reject,
    /// Missing sum terms contribute zero; product terms and decays contribute one.
    /// A missing timestamp therefore receives no age penalty, like a future timestamp.
    Neutral,
}

/// Bounded monotonic transform applied to a numeric scoring term or stability
/// property before weighting or half-life modulation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TermTransform {
    Identity,
    /// `(1.0 + x).ln()` via `ln_1p`. Fails with `NonFiniteScore` if `x < 0.0` or non-finite.
    Log1p,
    /// `x / (x + pivot)` for finite `pivot > 0.0`. Fails with `NonFiniteScore` if `x < 0.0`
    /// or arithmetic is non-finite.
    Saturating {
        pivot: f64,
    },
    /// Clamps finite `x` to `[min, max]`, where `min <= max` and both are finite.
    Clamp {
        min: f64,
        max: f64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum TermTransformKind {
    Identity,
    Log1p,
    Saturating,
    Clamp,
}

impl TermTransform {
    fn kind(self) -> TermTransformKind {
        match self {
            Self::Identity => TermTransformKind::Identity,
            Self::Log1p => TermTransformKind::Log1p,
            Self::Saturating { .. } => TermTransformKind::Saturating,
            Self::Clamp { .. } => TermTransformKind::Clamp,
        }
    }

    fn validate(self) -> Result<(), &'static str> {
        match self {
            Self::Identity | Self::Log1p => Ok(()),
            Self::Saturating { pivot } if pivot.is_finite() && pivot > 0.0 => Ok(()),
            Self::Saturating { .. } => {
                Err("saturating transform pivot must be finite and positive")
            }
            Self::Clamp { min, max } if min.is_finite() && max.is_finite() && min <= max => Ok(()),
            Self::Clamp { .. } => Err("clamp transform bounds must be finite with min <= max"),
        }
    }

    fn neutral(self) -> Self {
        match self {
            Self::Identity => Self::Identity,
            Self::Log1p => Self::Log1p,
            Self::Saturating { .. } => Self::Saturating { pivot: 1.0 },
            Self::Clamp { .. } => Self::Clamp { min: 0.0, max: 1.0 },
        }
    }

    fn apply(self, value: f64) -> Option<f64> {
        if !value.is_finite() {
            return None;
        }
        match self {
            Self::Identity => Some(value),
            Self::Log1p => {
                if value < 0.0 {
                    return None;
                }
                let transformed = value.ln_1p();
                transformed.is_finite().then_some(transformed)
            }
            Self::Saturating { pivot } => {
                if value < 0.0 {
                    return None;
                }
                let denom = value + pivot;
                if !denom.is_finite() || denom <= 0.0 {
                    return None;
                }
                let transformed = value / denom;
                transformed.is_finite().then_some(transformed)
            }
            Self::Clamp { min, max } => Some(value.clamp(min, max)),
        }
    }
}

/// Modulates a decay term's base half-life using a canonical numeric node
/// property: `base_half_life * (1.0 + gain * transform(prop)).clamp(min_scale, max_scale)`.
#[derive(Debug, Clone, PartialEq)]
pub struct StabilityModulator {
    pub stability_property: String,
    pub transform: TermTransform,
    pub gain: f64,
    pub min_scale: f64,
    pub max_scale: f64,
}

impl StabilityModulator {
    fn validate(&self) -> Result<(), ScoringProgramBuildError> {
        if self.stability_property.is_empty() {
            return Err(ScoringProgramBuildError::EmptyPropertyName);
        }
        self.transform
            .validate()
            .map_err(ScoringProgramBuildError::InvalidTermTransform)?;
        if !self.gain.is_finite() || self.gain < 0.0 {
            return Err(ScoringProgramBuildError::InvalidStabilityModulator(
                "stability gain must be finite and non-negative",
            ));
        }
        if !self.min_scale.is_finite()
            || !self.max_scale.is_finite()
            || self.min_scale <= 0.0
            || self.min_scale > self.max_scale
        {
            return Err(ScoringProgramBuildError::InvalidStabilityModulator(
                "stability scale bounds must be finite with 0 < min_scale <= max_scale",
            ));
        }
        Ok(())
    }

    fn neutral(&self) -> Self {
        Self {
            stability_property: self.stability_property.clone(),
            transform: self.transform.neutral(),
            gain: 1.0,
            min_scale: 1.0,
            max_scale: 1.0,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct DecayStabilityEntry {
    decay_index: usize,
    modulator: StabilityModulator,
    missing_feature: ScoreFeature,
}

/// Validation errors returned when attaching additive extensions to a
/// [`ScoringProgram`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ScoringProgramBuildError {
    TermIndexOutOfBounds { index: usize, len: usize },
    DecayIndexOutOfBounds { index: usize, len: usize },
    EmptyPropertyName,
    InvalidTermTransform(&'static str),
    InvalidStabilityModulator(&'static str),
}

impl fmt::Display for ScoringProgramBuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TermIndexOutOfBounds { index, len } => {
                write!(
                    formatter,
                    "term index {index} is out of bounds for {len} terms"
                )
            }
            Self::DecayIndexOutOfBounds { index, len } => {
                write!(
                    formatter,
                    "decay index {index} is out of bounds for {len} decay terms"
                )
            }
            Self::EmptyPropertyName => {
                formatter.write_str("scoring property name must be nonempty")
            }
            Self::InvalidTermTransform(reason) | Self::InvalidStabilityModulator(reason) => {
                formatter.write_str(reason)
            }
        }
    }
}

impl std::error::Error for ScoringProgramBuildError {}

/// Validated reusable scoring template with coefficients supplied by the host.
///
/// Unlike the legacy sum-only ScoringSpec, a program explicitly declares both
/// composition and missing-signal behavior. Time is an execution input, never
/// captured while constructing or caching a program.
#[derive(Debug, Clone, PartialEq)]
pub struct ScoringProgram {
    combination: ScoringCombination,
    missing: MissingScoringFeature,
    spec: ScoringSpec,
    int_timestamp_units: Vec<(String, TimestampIntUnit)>,
    term_transforms: Vec<(usize, TermTransform)>,
    decay_stabilities: Vec<DecayStabilityEntry>,
}

/// Typed cache identity, deliberately excluding coefficients and request time.
/// Strings remain individual fields; punctuation cannot collide across terms.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScoringProgramShape {
    version: u32,
    combination: ScoringCombination,
    missing: MissingScoringFeature,
    terms: Vec<ScoreFeature>,
    decay: Vec<ScoreFeature>,
    int_timestamp_units: Vec<(String, TimestampIntUnit)>,
    term_transforms: Vec<(usize, TermTransformKind)>,
    decay_stabilities: Vec<(usize, String, TermTransformKind)>,
}

crate::impl_retained_heap_for_copy!(
    ScoringCombination,
    MissingScoringFeature,
    TermTransform,
    TermTransformKind,
);
crate::impl_retained_heap_for_struct!(StabilityModulator {
    stability_property,
    transform,
    gain,
    min_scale,
    max_scale,
});
crate::impl_retained_heap_for_struct!(DecayStabilityEntry {
    decay_index,
    modulator,
    missing_feature,
});
crate::impl_retained_heap_for_struct!(ScoringProgram {
    combination,
    missing,
    spec,
    int_timestamp_units,
    term_transforms,
    decay_stabilities,
});
crate::impl_retained_heap_for_struct!(ScoringProgramShape {
    version,
    combination,
    missing,
    terms,
    decay,
    int_timestamp_units,
    term_transforms,
    decay_stabilities,
});

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScoringProgramError {
    InvalidSpecification(ScoringSpecError),
    MissingFeature(ScoreFeature),
    NonFiniteScore,
}

impl fmt::Display for ScoringProgramError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSpecification(error) => error.fmt(formatter),
            Self::MissingFeature(feature) => {
                write!(formatter, "missing declared scoring feature: {feature:?}")
            }
            Self::NonFiniteScore => {
                formatter.write_str("combined scoring arithmetic is not finite")
            }
        }
    }
}

impl std::error::Error for ScoringProgramError {}

impl ScoringProgram {
    pub fn new(
        combination: ScoringCombination,
        missing: MissingScoringFeature,
        spec: ScoringSpec,
    ) -> Result<Self, ScoringProgramError> {
        spec.validate()
            .map_err(ScoringProgramError::InvalidSpecification)?;
        Ok(Self {
            combination,
            missing,
            spec,
            int_timestamp_units: Vec::new(),
            term_transforms: Vec::new(),
            decay_stabilities: Vec::new(),
        })
    }

    /// Configures the Unix epoch unit used when `property` holds a `Value::Int`.
    pub fn with_int_timestamp_unit(
        mut self,
        property: impl Into<String>,
        unit: TimestampIntUnit,
    ) -> Result<Self, ScoringProgramBuildError> {
        let property = property.into();
        if property.is_empty() {
            return Err(ScoringProgramBuildError::EmptyPropertyName);
        }
        match self
            .int_timestamp_units
            .binary_search_by(|(existing, _)| existing.cmp(&property))
        {
            Ok(slot) => self.int_timestamp_units[slot].1 = unit,
            Err(slot) => self.int_timestamp_units.insert(slot, (property, unit)),
        }
        Ok(self)
    }

    /// Attaches a bounded monotonic transform to `spec.terms[term_index]`.
    pub fn with_term_transform(
        mut self,
        term_index: usize,
        transform: TermTransform,
    ) -> Result<Self, ScoringProgramBuildError> {
        let len = self.spec.terms.len();
        if term_index >= len {
            return Err(ScoringProgramBuildError::TermIndexOutOfBounds {
                index: term_index,
                len,
            });
        }
        transform
            .validate()
            .map_err(ScoringProgramBuildError::InvalidTermTransform)?;
        match self
            .term_transforms
            .binary_search_by_key(&term_index, |(existing, _)| *existing)
        {
            Ok(slot) if transform == TermTransform::Identity => {
                self.term_transforms.remove(slot);
            }
            Ok(slot) => self.term_transforms[slot].1 = transform,
            Err(_) if transform == TermTransform::Identity => {}
            Err(slot) => self.term_transforms.insert(slot, (term_index, transform)),
        }
        Ok(self)
    }

    /// Attaches a read-time stability modulator to `spec.decay[decay_index]`.
    pub fn with_decay_stability(
        mut self,
        decay_index: usize,
        modulator: StabilityModulator,
    ) -> Result<Self, ScoringProgramBuildError> {
        let len = self.spec.decay.len();
        if decay_index >= len {
            return Err(ScoringProgramBuildError::DecayIndexOutOfBounds {
                index: decay_index,
                len,
            });
        }
        modulator.validate()?;
        let missing_feature = ScoreFeature::NodeProperty(modulator.stability_property.clone());
        let entry = DecayStabilityEntry {
            decay_index,
            modulator,
            missing_feature,
        };
        match self
            .decay_stabilities
            .binary_search_by_key(&decay_index, |existing| existing.decay_index)
        {
            Ok(slot) => self.decay_stabilities[slot] = entry,
            Err(slot) => self.decay_stabilities.insert(slot, entry),
        }
        Ok(self)
    }

    pub fn needs_canonical_node_properties(&self) -> bool {
        self.spec.needs_canonical_node_properties() || !self.decay_stabilities.is_empty()
    }

    pub fn extra_property_reads(&self) -> usize {
        self.decay_stabilities.len()
    }

    pub fn specification(&self) -> &ScoringSpec {
        &self.spec
    }

    pub fn shape(&self) -> ScoringProgramShape {
        ScoringProgramShape {
            version: 1,
            combination: self.combination,
            missing: self.missing,
            terms: self
                .spec
                .terms
                .iter()
                .map(|term| term.feature.clone())
                .collect(),
            decay: self
                .spec
                .decay
                .iter()
                .map(|term| term.feature.clone())
                .collect(),
            int_timestamp_units: self.int_timestamp_units.clone(),
            term_transforms: self
                .term_transforms
                .iter()
                .map(|(index, transform)| (*index, transform.kind()))
                .collect(),
            decay_stabilities: self
                .decay_stabilities
                .iter()
                .map(|entry| {
                    (
                        entry.decay_index,
                        entry.modulator.stability_property.clone(),
                        entry.modulator.transform.kind(),
                    )
                })
                .collect(),
        }
    }

    /// A cache template retains no previous request's coefficients.
    pub fn neutral_template(&self) -> Self {
        let mut template = self.clone();
        for term in &mut template.spec.terms {
            term.weight = 1.0;
        }
        for decay in &mut template.spec.decay {
            decay.half_life = 1.0;
            decay.min_factor = 0.0;
        }
        for (_, transform) in &mut template.term_transforms {
            *transform = transform.neutral();
        }
        for entry in &mut template.decay_stabilities {
            entry.modulator = entry.modulator.neutral();
        }
        template
    }

    pub fn evaluate_score(
        &self,
        source: &impl ScoringFeatureSource,
        reference_time_millis: u64,
    ) -> Result<f64, ScoringProgramError> {
        let mut missing = None;
        let (score, non_finite) = self.evaluate_program_into(
            source,
            reference_time_millis,
            &mut |_| {},
            &mut |_| {},
            &mut |feature: &ScoreFeature| {
                if self.missing == MissingScoringFeature::Reject && missing.is_none() {
                    missing = Some(feature.clone());
                }
            },
        );
        self.check_result(score, missing, non_finite)
    }

    pub fn evaluate(
        &self,
        source: &impl ScoringFeatureSource,
        reference_time_millis: u64,
    ) -> Result<ScoringEvaluation, ScoringProgramError> {
        let mut evaluation = ScoringEvaluation {
            combined_score: 0.0,
            term_contributions: Vec::with_capacity(self.spec.terms.len()),
            decay_factors: Vec::with_capacity(self.spec.decay.len()),
            missing_features: Vec::new(),
        };
        let (score, non_finite) = self.evaluate_program_into(
            source,
            reference_time_millis,
            &mut |value| evaluation.term_contributions.push(value),
            &mut |value| evaluation.decay_factors.push(value),
            &mut |feature: &ScoreFeature| evaluation.missing_features.push(feature.clone()),
        );
        evaluation.combined_score = score;
        let first_missing = if self.missing == MissingScoringFeature::Reject {
            evaluation.missing_features.first().cloned()
        } else {
            None
        };
        self.check_result(evaluation.combined_score, first_missing, non_finite)?;
        Ok(evaluation)
    }

    fn int_timestamp_unit(&self, property: &str) -> Option<TimestampIntUnit> {
        self.int_timestamp_units
            .binary_search_by(|(existing, _)| existing.as_str().cmp(property))
            .ok()
            .map(|slot| self.int_timestamp_units[slot].1)
    }

    fn evaluate_program_into(
        &self,
        source: &impl ScoringFeatureSource,
        reference_time_millis: u64,
        term_contribution: &mut impl FnMut(f64),
        decay_factor: &mut impl FnMut(f64),
        missing_feature: &mut impl FnMut(&ScoreFeature),
    ) -> (f64, bool) {
        let mut combined_score = match self.combination {
            ScoringCombination::WeightedSum => 0.0,
            ScoringCombination::WeightedProduct => 1.0,
        };
        let mut non_finite = false;
        let mut transform_cursor = 0usize;
        for (index, term) in self.spec.terms.iter().enumerate() {
            let (has_explicit_transform, transform) = if let Some((entry_index, entry_transform)) =
                self.term_transforms.get(transform_cursor)
                && *entry_index == index
            {
                transform_cursor += 1;
                (true, *entry_transform)
            } else {
                (false, TermTransform::Identity)
            };
            let raw_value = match if has_explicit_transform {
                self.spec.raw_term_value(&term.feature, source)
            } else {
                self.spec.term_value(&term.feature, source)
            } {
                Some(value) => value,
                None => {
                    missing_feature(&term.feature);
                    match self.combination {
                        ScoringCombination::WeightedSum => {
                            term_contribution(0.0);
                            continue;
                        }
                        ScoringCombination::WeightedProduct => {
                            term_contribution(1.0);
                            continue;
                        }
                    }
                }
            };
            let Some(value) = transform.apply(raw_value) else {
                non_finite = true;
                term_contribution(f64::NAN);
                continue;
            };
            let contribution = match self.combination {
                ScoringCombination::WeightedSum => term.weight * value,
                ScoringCombination::WeightedProduct => value.powf(term.weight),
            };
            match self.combination {
                ScoringCombination::WeightedSum => combined_score += contribution,
                ScoringCombination::WeightedProduct => combined_score *= contribution,
            }
            term_contribution(contribution);
        }
        let mut stability_cursor = 0usize;
        for (index, decay) in self.spec.decay.iter().enumerate() {
            let mut effective_half_life = Some(decay.half_life);
            if let Some(entry) = self.decay_stabilities.get(stability_cursor)
                && entry.decay_index == index
            {
                stability_cursor += 1;
                match source.numeric_property(&entry.modulator.stability_property) {
                    Some(raw_stability) => match entry.modulator.transform.apply(raw_stability) {
                        Some(transformed) => {
                            let unscaled = 1.0 + entry.modulator.gain * transformed;
                            if !unscaled.is_finite() {
                                non_finite = true;
                                effective_half_life = None;
                            } else {
                                let scale = unscaled
                                    .clamp(entry.modulator.min_scale, entry.modulator.max_scale);
                                let scaled = decay.half_life * scale;
                                if scaled.is_finite() && scaled > 0.0 {
                                    effective_half_life = Some(scaled);
                                } else {
                                    non_finite = true;
                                    effective_half_life = None;
                                }
                            }
                        }
                        None => {
                            non_finite = true;
                            effective_half_life = None;
                        }
                    },
                    None => missing_feature(&entry.missing_feature),
                }
            }
            let age = match &decay.feature {
                ScoreFeature::HopDistance => source.hop_distance().map(|hops| hops as f64),
                ScoreFeature::TimestampProperty(property) => source
                    .timestamp_instant_millis(property, self.int_timestamp_unit(property))
                    .map(|timestamp| {
                        let ref_ms = i128::from(reference_time_millis);
                        let ts_ms = i128::from(timestamp);
                        let age_millis: u128 = if ts_ms >= ref_ms {
                            0
                        } else {
                            (ref_ms - ts_ms) as u128
                        };
                        age_millis as f64 / 1_000.0
                    }),
                _ => None,
            };
            let Some(age) = age else {
                missing_feature(&decay.feature);
                decay_factor(if effective_half_life.is_none() {
                    f64::NAN
                } else {
                    1.0
                });
                continue;
            };
            let Some(half_life) = effective_half_life else {
                decay_factor(f64::NAN);
                continue;
            };
            let factor = 0.5f64.powf(age / half_life).clamp(decay.min_factor, 1.0);
            combined_score *= factor;
            decay_factor(factor);
        }
        (combined_score, non_finite)
    }

    fn check_result(
        &self,
        score: f64,
        missing: Option<ScoreFeature>,
        non_finite: bool,
    ) -> Result<f64, ScoringProgramError> {
        if self.missing == MissingScoringFeature::Reject
            && let Some(feature) = missing
        {
            return Err(ScoringProgramError::MissingFeature(feature));
        }
        if non_finite || !score.is_finite() {
            return Err(ScoringProgramError::NonFiniteScore);
        }
        Ok(score)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph_rag::{DecayTerm, ScoringTerm};

    struct Features(f64);
    impl ScoringFeatureSource for Features {
        fn search_score(&self) -> Option<f64> {
            Some(self.0)
        }
        fn graph_seed_score(&self) -> Option<f64> {
            Some(0.8)
        }
        fn hop_distance(&self) -> Option<usize> {
            Some(2)
        }
        fn numeric_property(&self, _: &str) -> Option<f64> {
            None
        }
        fn timestamp_millis(&self, _: &str) -> Option<u64> {
            Some(1_000)
        }
    }

    fn spec() -> ScoringSpec {
        ScoringSpec {
            terms: vec![
                ScoringTerm {
                    feature: ScoreFeature::SearchScore,
                    weight: 2.0,
                },
                ScoringTerm {
                    feature: ScoreFeature::GraphSeedScore,
                    weight: 1.0,
                },
            ],
            decay: vec![DecayTerm {
                feature: ScoreFeature::TimestampProperty("created".into()),
                half_life: 1.0,
                min_factor: 0.0,
            }],
        }
    }

    #[test]
    fn product_and_sum_use_declared_weights_decay_and_execution_time() {
        for (combination, expected) in [
            (ScoringCombination::WeightedSum, 1.8),
            (ScoringCombination::WeightedProduct, 0.2),
        ] {
            let specification = spec();
            let program = ScoringProgram::new(
                combination,
                MissingScoringFeature::Reject,
                specification.clone(),
            )
            .unwrap();
            for (anchor, factor) in [(1_000, 1.0), (2_000, 0.5), (3_000, 0.25)] {
                let scalar = program.evaluate_score(&Features(0.5), anchor).unwrap();
                let diagnostic = program.evaluate(&Features(0.5), anchor).unwrap();
                assert_eq!(scalar, expected * factor);
                assert_eq!(scalar.to_bits(), diagnostic.combined_score.to_bits());
                if combination == ScoringCombination::WeightedSum {
                    assert_eq!(
                        scalar.to_bits(),
                        specification
                            .evaluate_score(&Features(0.5), anchor)
                            .to_bits()
                    );
                }
            }
        }
    }

    #[test]
    fn structural_identity_excludes_numbers_but_keeps_composition_and_missing_policy() {
        let original = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            spec(),
        )
        .unwrap();
        let mut changed = spec();
        changed.terms[0].weight = 7.0;
        changed.decay[0].half_life = 50.0;
        changed.decay[0].min_factor = 0.3;
        let rebound = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            changed,
        )
        .unwrap();
        assert_eq!(original.shape(), rebound.shape());
        assert_eq!(original.neutral_template(), rebound.neutral_template());
        assert_ne!(
            original.shape(),
            ScoringProgram::new(
                ScoringCombination::WeightedProduct,
                MissingScoringFeature::Reject,
                spec()
            )
            .unwrap()
            .shape()
        );
        assert_ne!(
            original.shape(),
            ScoringProgram::new(
                ScoringCombination::WeightedSum,
                MissingScoringFeature::Neutral,
                spec()
            )
            .unwrap()
            .shape()
        );
    }

    #[test]
    fn negative_product_bases_preserve_integer_powers_and_reject_fractional_powers() {
        for (weight, expected) in [
            (0.0, Ok(1.0)),
            (0.5, Err(ScoringProgramError::NonFiniteScore)),
            (1.0, Ok(-0.25)),
            (2.0, Ok(0.0625)),
        ] {
            let program = ScoringProgram::new(
                ScoringCombination::WeightedProduct,
                MissingScoringFeature::Reject,
                ScoringSpec {
                    terms: vec![ScoringTerm {
                        feature: ScoreFeature::SearchScore,
                        weight,
                    }],
                    decay: Vec::new(),
                },
            )
            .unwrap();
            assert_eq!(program.evaluate_score(&Features(-0.25), 1_000), expected);
            assert_eq!(
                program
                    .evaluate(&Features(-0.25), 1_000)
                    .map(|evaluation| evaluation.combined_score),
                expected
            );
        }
    }

    #[test]
    fn missing_features_are_explicit_and_nonfinite_products_fail() {
        let mut specification = spec();
        specification.terms[0].feature = ScoreFeature::NodeProperty("absent".into());
        let strict = ScoringProgram::new(
            ScoringCombination::WeightedProduct,
            MissingScoringFeature::Reject,
            specification.clone(),
        )
        .unwrap();
        assert_eq!(
            strict.evaluate_score(&Features(0.5), 1_000),
            Err(ScoringProgramError::MissingFeature(
                ScoreFeature::NodeProperty("absent".into())
            ))
        );
        let neutral = ScoringProgram::new(
            ScoringCombination::WeightedProduct,
            MissingScoringFeature::Neutral,
            specification,
        )
        .unwrap();
        assert_eq!(neutral.evaluate_score(&Features(0.5), 1_000).unwrap(), 0.8);
        let mut specification = spec();
        specification.terms[1].weight = f64::MAX;
        specification.terms[0].weight = f64::MAX;
        // Finite inputs can underflow safely; overflow is checked separately.
        let program = ScoringProgram::new(
            ScoringCombination::WeightedProduct,
            MissingScoringFeature::Reject,
            specification,
        )
        .unwrap();
        assert_eq!(program.evaluate_score(&Features(0.5), 1_000).unwrap(), 0.0);
        assert_eq!(
            program.evaluate_score(&Features(2.0), 1_000),
            Err(ScoringProgramError::NonFiniteScore)
        );
    }

    #[derive(Default)]
    struct TemporalFeatures {
        search: Option<f64>,
        numeric: std::collections::BTreeMap<&'static str, f64>,
        signed_ts: Option<i64>,
        observed_unit: std::cell::Cell<Option<TimestampIntUnit>>,
    }

    impl ScoringFeatureSource for TemporalFeatures {
        fn search_score(&self) -> Option<f64> {
            self.search
        }
        fn graph_seed_score(&self) -> Option<f64> {
            None
        }
        fn hop_distance(&self) -> Option<usize> {
            None
        }
        fn numeric_property(&self, property: &str) -> Option<f64> {
            self.numeric.get(property).copied()
        }
        fn timestamp_millis(&self, _: &str) -> Option<u64> {
            self.signed_ts.and_then(|value| u64::try_from(value).ok())
        }
        fn timestamp_instant_millis(
            &self,
            _: &str,
            int_unit: Option<TimestampIntUnit>,
        ) -> Option<i64> {
            self.observed_unit.set(int_unit);
            self.signed_ts
        }
    }

    #[test]
    fn builder_validation_rejects_out_of_bounds_empty_and_invalid_parameters() {
        let base = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            spec(),
        )
        .unwrap();
        assert_eq!(
            base.clone()
                .with_term_transform(2, TermTransform::Log1p)
                .unwrap_err(),
            ScoringProgramBuildError::TermIndexOutOfBounds { index: 2, len: 2 }
        );
        assert_eq!(
            base.clone()
                .with_int_timestamp_unit("", TimestampIntUnit::Seconds)
                .unwrap_err(),
            ScoringProgramBuildError::EmptyPropertyName
        );
        assert!(matches!(
            base.clone()
                .with_term_transform(0, TermTransform::Saturating { pivot: 0.0 }),
            Err(ScoringProgramBuildError::InvalidTermTransform(_))
        ));
        assert!(matches!(
            base.clone()
                .with_term_transform(0, TermTransform::Saturating { pivot: f64::NAN }),
            Err(ScoringProgramBuildError::InvalidTermTransform(_))
        ));
        assert!(matches!(
            base.clone()
                .with_term_transform(0, TermTransform::Saturating { pivot: -0.0 }),
            Err(ScoringProgramBuildError::InvalidTermTransform(_))
        ));
        assert!(matches!(
            base.clone()
                .with_term_transform(0, TermTransform::Clamp { min: 2.0, max: 1.0 }),
            Err(ScoringProgramBuildError::InvalidTermTransform(_))
        ));
        assert!(matches!(
            base.clone().with_term_transform(
                0,
                TermTransform::Clamp {
                    min: f64::NEG_INFINITY,
                    max: 1.0,
                }
            ),
            Err(ScoringProgramBuildError::InvalidTermTransform(_))
        ));
        assert!(matches!(
            base.clone().with_term_transform(
                0,
                TermTransform::Clamp {
                    min: 0.0,
                    max: f64::NAN,
                }
            ),
            Err(ScoringProgramBuildError::InvalidTermTransform(_))
        ));
        let valid_mod = StabilityModulator {
            stability_property: "access_count".into(),
            transform: TermTransform::Log1p,
            gain: 1.0,
            min_scale: 0.5,
            max_scale: 4.0,
        };
        assert_eq!(
            base.clone()
                .with_decay_stability(1, valid_mod.clone())
                .unwrap_err(),
            ScoringProgramBuildError::DecayIndexOutOfBounds { index: 1, len: 1 }
        );
        assert_eq!(
            base.clone()
                .with_decay_stability(
                    0,
                    StabilityModulator {
                        stability_property: String::new(),
                        ..valid_mod.clone()
                    }
                )
                .unwrap_err(),
            ScoringProgramBuildError::EmptyPropertyName
        );
        assert!(matches!(
            base.clone().with_decay_stability(
                0,
                StabilityModulator {
                    gain: -0.1,
                    ..valid_mod.clone()
                }
            ),
            Err(ScoringProgramBuildError::InvalidStabilityModulator(_))
        ));
        assert!(matches!(
            base.clone().with_decay_stability(
                0,
                StabilityModulator {
                    gain: f64::INFINITY,
                    ..valid_mod.clone()
                }
            ),
            Err(ScoringProgramBuildError::InvalidStabilityModulator(_))
        ));
        assert!(matches!(
            base.clone().with_decay_stability(
                0,
                StabilityModulator {
                    min_scale: 0.0,
                    ..valid_mod.clone()
                }
            ),
            Err(ScoringProgramBuildError::InvalidStabilityModulator(_))
        ));
        assert!(matches!(
            base.clone().with_decay_stability(
                0,
                StabilityModulator {
                    max_scale: f64::NAN,
                    ..valid_mod.clone()
                }
            ),
            Err(ScoringProgramBuildError::InvalidStabilityModulator(_))
        ));
        assert!(matches!(
            base.with_decay_stability(
                0,
                StabilityModulator {
                    min_scale: 5.0,
                    max_scale: 4.0,
                    ..valid_mod
                }
            ),
            Err(ScoringProgramBuildError::InvalidStabilityModulator(_))
        ));
    }

    #[test]
    fn term_transforms_apply_monotonic_math_and_fail_closed_on_invalid_inputs() {
        let single_spec = |weight: f64| ScoringSpec {
            terms: vec![ScoringTerm {
                weight,
                feature: ScoreFeature::SearchScore,
            }],
            decay: Vec::new(),
        };
        let log_program = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            single_spec(2.0),
        )
        .unwrap()
        .with_term_transform(0, TermTransform::Log1p)
        .unwrap();
        let src = TemporalFeatures {
            search: Some(3.0),
            ..Default::default()
        };
        let expected = 2.0 * 3.0_f64.ln_1p();
        assert_eq!(
            log_program.evaluate_score(&src, 0).unwrap().to_bits(),
            expected.to_bits()
        );
        assert_eq!(
            log_program
                .evaluate(&src, 0)
                .unwrap()
                .combined_score
                .to_bits(),
            expected.to_bits()
        );
        let negative = TemporalFeatures {
            search: Some(-0.1),
            ..Default::default()
        };
        assert_eq!(
            log_program.evaluate_score(&negative, 0),
            Err(ScoringProgramError::NonFiniteScore)
        );
        assert_eq!(
            log_program.evaluate(&negative, 0),
            Err(ScoringProgramError::NonFiniteScore)
        );

        let sat_program = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            single_spec(1.0),
        )
        .unwrap()
        .with_term_transform(0, TermTransform::Saturating { pivot: 2.0 })
        .unwrap();
        let sat_src = TemporalFeatures {
            search: Some(6.0),
            ..Default::default()
        };
        assert_eq!(
            sat_program.evaluate_score(&sat_src, 0).unwrap().to_bits(),
            0.75_f64.to_bits()
        );
        // Saturating denom overflow (f64::MAX + f64::MAX == inf) must fail closed, not return 0.0.
        let sat_overflow = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            single_spec(1.0),
        )
        .unwrap()
        .with_term_transform(0, TermTransform::Saturating { pivot: f64::MAX })
        .unwrap();
        let huge = TemporalFeatures {
            search: Some(f64::MAX),
            ..Default::default()
        };
        assert_eq!(
            sat_overflow.evaluate_score(&huge, 0),
            Err(ScoringProgramError::NonFiniteScore)
        );
        assert_eq!(
            sat_program.evaluate_score(&negative, 0),
            Err(ScoringProgramError::NonFiniteScore)
        );

        let clamp_program = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            single_spec(1.0),
        )
        .unwrap()
        .with_term_transform(0, TermTransform::Clamp { min: 0.2, max: 0.8 })
        .unwrap();
        assert_eq!(
            clamp_program
                .evaluate_score(&negative, 0)
                .unwrap()
                .to_bits(),
            0.2_f64.to_bits()
        );
        assert_eq!(
            clamp_program.evaluate_score(&sat_src, 0).unwrap().to_bits(),
            0.8_f64.to_bits()
        );
        // -0.0 must stay finite through Log1p, Saturating, and Clamp.
        let neg_zero = TemporalFeatures {
            search: Some(-0.0),
            ..Default::default()
        };
        assert_eq!(
            log_program.evaluate_score(&neg_zero, 0).unwrap().to_bits(),
            0.0_f64.to_bits()
        );
        assert_eq!(
            sat_program.evaluate_score(&neg_zero, 0).unwrap().to_bits(),
            0.0_f64.to_bits()
        );
        assert_eq!(
            clamp_program
                .evaluate_score(&neg_zero, 0)
                .unwrap()
                .to_bits(),
            0.2_f64.to_bits()
        );
    }

    #[test]
    fn stability_modulator_fails_closed_on_non_finite_gain_and_half_life_overflow_or_underflow() {
        let base_spec = |half_life: f64| ScoringSpec {
            terms: vec![ScoringTerm {
                weight: 1.0,
                feature: ScoreFeature::SearchScore,
            }],
            decay: vec![DecayTerm {
                feature: ScoreFeature::TimestampProperty("created".into()),
                half_life,
                min_factor: 0.0,
            }],
        };
        let make = |half_life: f64, gain: f64, min_scale: f64, max_scale: f64| {
            ScoringProgram::new(
                ScoringCombination::WeightedSum,
                MissingScoringFeature::Reject,
                base_spec(half_life),
            )
            .unwrap()
            .with_decay_stability(
                0,
                StabilityModulator {
                    stability_property: "stability".into(),
                    transform: TermTransform::Identity,
                    gain,
                    min_scale,
                    max_scale,
                },
            )
            .unwrap()
        };
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let src = TemporalFeatures {
                search: Some(1.0),
                numeric: [("stability", bad)].into_iter().collect(),
                signed_ts: Some(0),
                observed_unit: Default::default(),
            };
            assert_eq!(
                make(10.0, 1.0, 0.5, 4.0).evaluate_score(&src, 1_000),
                Err(ScoringProgramError::NonFiniteScore)
            );
        }
        let two = TemporalFeatures {
            search: Some(1.0),
            numeric: [("stability", 2.0)].into_iter().collect(),
            signed_ts: Some(0),
            observed_unit: Default::default(),
        };
        assert_eq!(
            make(10.0, f64::MAX, 0.5, 4.0).evaluate_score(&two, 1_000),
            Err(ScoringProgramError::NonFiniteScore)
        );
        assert_eq!(
            make(f64::MAX, 1.0, 1.0, 4.0).evaluate_score(&two, 1_000),
            Err(ScoringProgramError::NonFiniteScore)
        );
        assert_eq!(
            make(f64::MIN_POSITIVE, 0.0, 1e-300, 1e-300).evaluate_score(&two, 1_000),
            Err(ScoringProgramError::NonFiniteScore)
        );
    }

    #[test]
    fn stability_modulator_scales_half_life_and_respects_missing_policy_and_precedence() {
        let base_spec = ScoringSpec {
            terms: vec![ScoringTerm {
                weight: 1.0,
                feature: ScoreFeature::SearchScore,
            }],
            decay: vec![DecayTerm {
                feature: ScoreFeature::TimestampProperty("created".into()),
                half_life: 10.0,
                min_factor: 0.0,
            }],
        };
        let modulator = StabilityModulator {
            stability_property: "stability".into(),
            transform: TermTransform::Identity,
            gain: 1.0,
            min_scale: 0.5,
            max_scale: 4.0,
        };
        let strict = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            base_spec.clone(),
        )
        .unwrap()
        .with_decay_stability(0, modulator.clone())
        .unwrap();
        assert!(strict.needs_canonical_node_properties());
        assert_eq!(strict.extra_property_reads(), 1);

        // Age is 20s, base half_life is 10s; stability=1 -> scale=2 -> effective_half_life=20s -> factor=0.5.
        let present = TemporalFeatures {
            search: Some(4.0),
            numeric: [("stability", 1.0)].into_iter().collect(),
            signed_ts: Some(10_000),
            observed_unit: Default::default(),
        };
        let scalar = strict.evaluate_score(&present, 30_000).unwrap();
        let diag = strict.evaluate(&present, 30_000).unwrap();
        assert_eq!(scalar.to_bits(), 2.0_f64.to_bits());
        assert_eq!(scalar.to_bits(), diag.combined_score.to_bits());
        assert_eq!(diag.decay_factors, vec![0.5]);

        // Missing stability fails under Reject, stays unmodulated (scale=1 -> age 20s / 10s -> 0.25) under Neutral.
        let missing_stability = TemporalFeatures {
            search: Some(4.0),
            numeric: Default::default(),
            signed_ts: Some(10_000),
            observed_unit: Default::default(),
        };
        assert_eq!(
            strict.evaluate_score(&missing_stability, 30_000),
            Err(ScoringProgramError::MissingFeature(
                ScoreFeature::NodeProperty("stability".into())
            ))
        );
        let neutral = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Neutral,
            base_spec,
        )
        .unwrap()
        .with_decay_stability(0, modulator)
        .unwrap();
        let neutral_eval = neutral.evaluate(&missing_stability, 30_000).unwrap();
        assert_eq!(
            neutral
                .evaluate_score(&missing_stability, 30_000)
                .unwrap()
                .to_bits(),
            1.0_f64.to_bits()
        );
        assert_eq!(neutral_eval.combined_score.to_bits(), 1.0_f64.to_bits());
        assert_eq!(
            neutral_eval.missing_features,
            vec![ScoreFeature::NodeProperty("stability".into())]
        );

        // Precedence: earlier missing feature under Reject wins over a later transform failure.
        let precedence = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            ScoringSpec {
                terms: vec![
                    ScoringTerm {
                        weight: 1.0,
                        feature: ScoreFeature::NodeProperty("absent".into()),
                    },
                    ScoringTerm {
                        weight: 1.0,
                        feature: ScoreFeature::SearchScore,
                    },
                ],
                decay: Vec::new(),
            },
        )
        .unwrap()
        .with_term_transform(1, TermTransform::Log1p)
        .unwrap();
        let bad_and_missing = TemporalFeatures {
            search: Some(-1.0),
            ..Default::default()
        };
        assert_eq!(
            precedence.evaluate_score(&bad_and_missing, 0),
            Err(ScoringProgramError::MissingFeature(
                ScoreFeature::NodeProperty("absent".into())
            ))
        );
        assert_eq!(
            precedence.evaluate(&bad_and_missing, 0),
            Err(ScoringProgramError::MissingFeature(
                ScoreFeature::NodeProperty("absent".into())
            ))
        );
    }

    #[test]
    fn signed_pre_1970_timestamps_and_int_units_forward_and_decay_monotonically() {
        let program = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            ScoringSpec {
                terms: vec![ScoringTerm {
                    weight: 1.0,
                    feature: ScoreFeature::SearchScore,
                }],
                decay: vec![DecayTerm {
                    feature: ScoreFeature::TimestampProperty("created".into()),
                    half_life: 86_400.0,
                    min_factor: 0.0,
                }],
            },
        )
        .unwrap()
        .with_int_timestamp_unit("created", TimestampIntUnit::Seconds)
        .unwrap();
        let pre_epoch = TemporalFeatures {
            search: Some(8.0),
            numeric: Default::default(),
            signed_ts: Some(-86_400_000),
            observed_unit: Default::default(),
        };
        // -86_400s to +86_400s = 2 days = 2 half-lives -> factor 0.25 -> score 2.0.
        let score = program.evaluate_score(&pre_epoch, 86_400_000).unwrap();
        assert_eq!(
            pre_epoch.observed_unit.get(),
            Some(TimestampIntUnit::Seconds)
        );
        assert_eq!(score.to_bits(), 2.0_f64.to_bits());
        assert_eq!(
            program
                .evaluate(&pre_epoch, 86_400_000)
                .unwrap()
                .combined_score
                .to_bits(),
            2.0_f64.to_bits()
        );
    }

    #[test]
    fn shape_and_neutral_template_ignore_coefficients_and_separate_kinds_and_units() {
        let base = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            spec(),
        )
        .unwrap();
        let identity_added = base
            .clone()
            .with_term_transform(0, TermTransform::Identity)
            .unwrap();
        assert_eq!(base.shape(), identity_added.shape());
        let identity_reverted = base
            .clone()
            .with_term_transform(0, TermTransform::Log1p)
            .unwrap()
            .with_term_transform(0, TermTransform::Identity)
            .unwrap();
        assert_eq!(base.shape(), identity_reverted.shape());

        let ordered_units = base
            .clone()
            .with_int_timestamp_unit("b", TimestampIntUnit::Nanos)
            .unwrap()
            .with_int_timestamp_unit("a", TimestampIntUnit::Seconds)
            .unwrap()
            .with_int_timestamp_unit("b", TimestampIntUnit::Millis)
            .unwrap();
        let canonical_units = base
            .clone()
            .with_int_timestamp_unit("a", TimestampIntUnit::Seconds)
            .unwrap()
            .with_int_timestamp_unit("b", TimestampIntUnit::Millis)
            .unwrap();
        assert_eq!(ordered_units.shape(), canonical_units.shape());

        let first = base
            .clone()
            .with_term_transform(0, TermTransform::Saturating { pivot: 2.0 })
            .unwrap()
            .with_decay_stability(
                0,
                StabilityModulator {
                    stability_property: "hits".into(),
                    transform: TermTransform::Clamp { min: 0.1, max: 3.0 },
                    gain: 0.5,
                    min_scale: 0.5,
                    max_scale: 2.0,
                },
            )
            .unwrap();
        let rebound = base
            .clone()
            .with_term_transform(0, TermTransform::Saturating { pivot: 9.0 })
            .unwrap()
            .with_decay_stability(
                0,
                StabilityModulator {
                    stability_property: "hits".into(),
                    transform: TermTransform::Clamp { min: 0.4, max: 8.0 },
                    gain: 4.0,
                    min_scale: 0.25,
                    max_scale: 10.0,
                },
            )
            .unwrap();
        assert_eq!(first.shape(), rebound.shape());
        assert_eq!(first.neutral_template(), rebound.neutral_template());

        let diff_transform = base
            .clone()
            .with_term_transform(0, TermTransform::Log1p)
            .unwrap();
        assert_ne!(first.shape(), diff_transform.shape());

        let diff_unit = base
            .with_int_timestamp_unit("created", TimestampIntUnit::Nanos)
            .unwrap();
        assert_ne!(first.shape(), diff_unit.shape());
    }

    #[test]
    fn explicit_term_transforms_reject_present_non_finite_inputs_and_preserve_legacy_untransformed()
    {
        struct TermSource {
            search: Option<f64>,
            graph: Option<f64>,
            prop: Option<f64>,
            extra: Option<f64>,
        }
        impl ScoringFeatureSource for TermSource {
            fn search_score(&self) -> Option<f64> {
                self.search
            }
            fn graph_seed_score(&self) -> Option<f64> {
                self.graph
            }
            fn hop_distance(&self) -> Option<usize> {
                None
            }
            fn numeric_property(&self, property: &str) -> Option<f64> {
                match property {
                    "x" => self.prop,
                    "extra" => self.extra,
                    _ => None,
                }
            }
            fn timestamp_millis(&self, _property: &str) -> Option<u64> {
                None
            }
        }

        let transforms = [
            TermTransform::Log1p,
            TermTransform::Saturating { pivot: 2.0 },
            TermTransform::Clamp { min: 0.0, max: 1.0 },
        ];
        let features = [
            (
                ScoreFeature::SearchScore,
                TermSource {
                    search: Some(f64::NAN),
                    graph: None,
                    prop: None,
                    extra: None,
                },
                TermSource {
                    search: Some(f64::INFINITY),
                    graph: None,
                    prop: None,
                    extra: None,
                },
                TermSource {
                    search: Some(f64::NEG_INFINITY),
                    graph: None,
                    prop: None,
                    extra: None,
                },
            ),
            (
                ScoreFeature::GraphSeedScore,
                TermSource {
                    search: None,
                    graph: Some(f64::NAN),
                    prop: None,
                    extra: None,
                },
                TermSource {
                    search: None,
                    graph: Some(f64::INFINITY),
                    prop: None,
                    extra: None,
                },
                TermSource {
                    search: None,
                    graph: Some(f64::NEG_INFINITY),
                    prop: None,
                    extra: None,
                },
            ),
            (
                ScoreFeature::NodeProperty("x".into()),
                TermSource {
                    search: None,
                    graph: None,
                    prop: Some(f64::NAN),
                    extra: None,
                },
                TermSource {
                    search: None,
                    graph: None,
                    prop: Some(f64::INFINITY),
                    extra: None,
                },
                TermSource {
                    search: None,
                    graph: None,
                    prop: Some(f64::NEG_INFINITY),
                    extra: None,
                },
            ),
        ];
        let absent = TermSource {
            search: None,
            graph: None,
            prop: None,
            extra: None,
        };

        for missing_policy in [
            MissingScoringFeature::Neutral,
            MissingScoringFeature::Reject,
        ] {
            for (feature, nan_src, pos_inf_src, neg_inf_src) in &features {
                let spec = ScoringSpec {
                    terms: vec![ScoringTerm {
                        feature: feature.clone(),
                        weight: 1.0,
                    }],
                    decay: Vec::new(),
                };
                for transform in transforms {
                    let program = ScoringProgram::new(
                        ScoringCombination::WeightedSum,
                        missing_policy,
                        spec.clone(),
                    )
                    .unwrap()
                    .with_term_transform(0, transform)
                    .unwrap();
                    for source in [nan_src, pos_inf_src, neg_inf_src] {
                        assert_eq!(
                            program.evaluate_score(source, 0),
                            Err(ScoringProgramError::NonFiniteScore),
                            "{feature:?} {transform:?} {missing_policy:?}"
                        );
                        assert_eq!(
                            program.evaluate(source, 0),
                            Err(ScoringProgramError::NonFiniteScore),
                            "{feature:?} {transform:?} {missing_policy:?}"
                        );
                    }
                    // Truly absent input still follows missing policy.
                    match missing_policy {
                        MissingScoringFeature::Neutral => {
                            assert_eq!(program.evaluate_score(&absent, 0).unwrap(), 0.0);
                            let eval = program.evaluate(&absent, 0).unwrap();
                            assert_eq!(eval.combined_score, 0.0);
                            assert_eq!(eval.missing_features, vec![feature.clone()]);
                        }
                        MissingScoringFeature::Reject => {
                            assert_eq!(
                                program.evaluate_score(&absent, 0),
                                Err(ScoringProgramError::MissingFeature(feature.clone()))
                            );
                            assert_eq!(
                                program.evaluate(&absent, 0),
                                Err(ScoringProgramError::MissingFeature(feature.clone()))
                            );
                        }
                    }
                }

                // Untransformed and Identity-normalized terms preserve legacy missing behavior.
                let base_untransformed =
                    ScoringProgram::new(ScoringCombination::WeightedSum, missing_policy, spec)
                        .unwrap();
                let identity_reverted = base_untransformed
                    .clone()
                    .with_term_transform(0, TermTransform::Log1p)
                    .unwrap()
                    .with_term_transform(0, TermTransform::Identity)
                    .unwrap();
                for program in [base_untransformed, identity_reverted] {
                    for source in [nan_src, pos_inf_src] {
                        match missing_policy {
                            MissingScoringFeature::Neutral => {
                                assert_eq!(program.evaluate_score(source, 0).unwrap(), 0.0);
                                let eval = program.evaluate(source, 0).unwrap();
                                assert_eq!(eval.combined_score, 0.0);
                                assert_eq!(eval.missing_features, vec![feature.clone()]);
                            }
                            MissingScoringFeature::Reject => {
                                assert_eq!(
                                    program.evaluate_score(source, 0),
                                    Err(ScoringProgramError::MissingFeature(feature.clone()))
                                );
                                assert_eq!(
                                    program.evaluate(source, 0),
                                    Err(ScoringProgramError::MissingFeature(feature.clone()))
                                );
                            }
                        }
                    }
                }
            }
        }

        // Independent missing feature precedence: Reject reports MissingFeature(extra)
        // even when term 0 has an explicit transform receiving NaN or infinity.
        let prec_spec = ScoringSpec {
            terms: vec![
                ScoringTerm {
                    feature: ScoreFeature::SearchScore,
                    weight: 1.0,
                },
                ScoringTerm {
                    feature: ScoreFeature::NodeProperty("extra".into()),
                    weight: 1.0,
                },
            ],
            decay: Vec::new(),
        };
        let reject_prog = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            prec_spec.clone(),
        )
        .unwrap()
        .with_term_transform(0, TermTransform::Log1p)
        .unwrap();
        let neutral_prog = ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Neutral,
            prec_spec,
        )
        .unwrap()
        .with_term_transform(0, TermTransform::Log1p)
        .unwrap();
        for bad in [f64::NAN, f64::INFINITY] {
            let src = TermSource {
                search: Some(bad),
                graph: None,
                prop: None,
                extra: None,
            };
            assert_eq!(
                reject_prog.evaluate_score(&src, 0),
                Err(ScoringProgramError::MissingFeature(
                    ScoreFeature::NodeProperty("extra".into())
                ))
            );
            assert_eq!(
                reject_prog.evaluate(&src, 0),
                Err(ScoringProgramError::MissingFeature(
                    ScoreFeature::NodeProperty("extra".into())
                ))
            );
            assert_eq!(
                neutral_prog.evaluate_score(&src, 0),
                Err(ScoringProgramError::NonFiniteScore)
            );
            assert_eq!(
                neutral_prog.evaluate(&src, 0),
                Err(ScoringProgramError::NonFiniteScore)
            );
        }
    }
}
