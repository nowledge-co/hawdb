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

use super::*;

pub(super) fn write_projection_list(output: &mut String, items: &[Projection]) {
    output.push('[');
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        write_projection(output, item);
    }
    output.push(']');
}

pub(super) fn write_set_return_mode(output: &mut String, returns: &SetNodePropertiesReturnMode) {
    match returns {
        SetNodePropertiesReturnMode::Project(items) => write_projection_list(output, items),
        SetNodePropertiesReturnMode::Count { name } => {
            output.push_str("Count(");
            write_identifier(output, name);
            output.push(')');
        }
    }
}

pub(super) fn write_mutation_return_bindings(
    output: &mut String,
    bindings: &[MutationReturnBinding],
) {
    output.push('[');
    for (index, binding) in bindings.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        output.push_str(match binding.entity {
            MutationReturnEntity::Node => "node(",
            MutationReturnEntity::Relationship => "relationship(",
            MutationReturnEntity::RelationshipSource => "relationship_source(",
            MutationReturnEntity::RelationshipTarget => "relationship_target(",
        });
        write_identifier(output, &binding.variable);
        output.push(',');
        write_identifier(output, &binding.column);
        output.push(')');
    }
    output.push(']');
}

pub(super) fn write_relationship_count_leg(output: &mut String, leg: &RelationshipCountLeg) {
    output.push_str("RelationshipCountLeg(");
    match leg.direction {
        RelationshipDirection::Incoming => output.push_str("in,"),
        RelationshipDirection::Outgoing => output.push_str("out,"),
        RelationshipDirection::Undirected => output.push_str("both,"),
    }
    write_identifier(output, &leg.rel_type);
    output.push_str(",distinct=");
    output.push_str(if leg.distinct { "true" } else { "false" });
    if let Some(filter) = &leg.filter {
        output.push_str(",filter=");
        match filter {
            RelationshipCountFilter::PropertyNotEqOrEmpty { property, value } => {
                output.push_str("not_eq_or_empty(");
                write_identifier(output, property);
                output.push(',');
                write_value(output, value);
                output.push(')');
            }
        }
    }
    output.push(')');
}

fn write_projection(output: &mut String, item: &Projection) {
    output.push_str("Projection(");
    write_projection_expression(output, &item.expression);
    output.push_str(" as ");
    write_identifier(output, &item.name);
    output.push(')');
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
pub fn write_projection_expression(output: &mut String, expression: &ProjectionExpression) {
    match expression {
        ProjectionExpression::Case {
            operand,
            branches,
            otherwise,
        } => {
            output.push_str("Case(");
            if let Some(operand) = operand {
                write_projection_expression(output, operand);
            }
            output.push(';');
            for (condition, result) in branches {
                write_projection_expression(output, condition);
                output.push(':');
                write_projection_expression(output, result);
                output.push(';');
            }
            if let Some(otherwise) = otherwise {
                write_projection_expression(output, otherwise);
            }
            output.push(')');
        }
        ProjectionExpression::Binary { left, op, right } => {
            output.push_str(&format!("Binary({op:?},"));
            write_projection_expression(output, left);
            output.push(',');
            write_projection_expression(output, right);
            output.push(')');
        }
        ProjectionExpression::Conversion { function, argument } => {
            output.push_str(function.function_name());
            output.push('(');
            write_projection_expression(output, argument);
            output.push(')');
        }
        ProjectionExpression::Not(child) => {
            output.push_str("Not(");
            write_projection_expression(output, child);
            output.push(')');
        }
        ProjectionExpression::IsNull {
            expression,
            negated,
        } => {
            output.push_str(if *negated { "IsNotNull(" } else { "IsNull(" });
            write_projection_expression(output, expression);
            output.push(')');
        }

        ProjectionExpression::Variable { variable } => {
            write_identifier(output, variable);
        }
        ProjectionExpression::Property { variable, property } => {
            write_identifier(output, variable);
            output.push('.');
            write_identifier(output, property);
        }
        ProjectionExpression::Id { variable } => {
            output.push_str("id(");
            write_identifier(output, variable);
            output.push(')');
        }
        ProjectionExpression::RelationshipType { variable } => {
            output.push_str("label(");
            write_identifier(output, variable);
            output.push(')');
        }
        // Distinct from `type(r)` above, which also renders as `label(`:
        // this form also reads node labels.
        ProjectionExpression::Label { function, variable } => {
            output.push_str("entity_");
            output.push_str(function.function_name());
            output.push('(');
            write_identifier(output, variable);
            output.push(')');
        }
        ProjectionExpression::Literal(value) => {
            write_value(output, value);
        }
        ProjectionExpression::Coalesce(expressions) => {
            output.push_str("coalesce(");
            for (index, expression) in expressions.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                write_projection_expression(output, expression);
            }
            output.push(')');
        }
        ProjectionExpression::JsonString {
            expression,
            path,
            null_on_error,
        } => {
            output.push_str(if *null_on_error {
                "try_json_string("
            } else {
                "json_string("
            });
            write_projection_expression(output, expression);
            output.push(',');
            write_identifier(output, path);
            output.push(')');
        }
        ProjectionExpression::JsonValue {
            expression,
            path,
            null_on_non_scalar,
            null_on_error,
        } => {
            output.push_str(if *null_on_error {
                "try_json_value("
            } else {
                "json_value("
            });
            write_projection_expression(output, expression);
            output.push(',');
            write_identifier(output, path);
            if *null_on_non_scalar {
                output.push_str(" null on nonscalar");
            }
            output.push(')');
        }
        ProjectionExpression::Left { expression, length } => {
            output.push_str("left(");
            write_projection_expression(output, expression);
            output.push(',');
            output.push_str(&length.to_string());
            output.push(')');
        }
        ProjectionExpression::VectorDistance {
            metric,
            left,
            right,
        } => {
            output.push_str(metric.function_name());
            output.push('(');
            write_projection_expression(output, left);
            output.push(',');
            write_projection_expression(output, right);
            output.push(')');
        }
        ProjectionExpression::Lower(expression) => {
            output.push_str("lower(");
            write_projection_expression(output, expression);
            output.push(')');
        }
        ProjectionExpression::DatePart {
            part,
            variable,
            property,
        } => {
            output.push_str("date_part(");
            output.push_str(match part {
                crate::DatePart::Year => "year",
                crate::DatePart::Month => "month",
            });
            output.push(',');
            write_identifier(output, variable);
            output.push('.');
            write_identifier(output, property);
            output.push(')');
        }
        ProjectionExpression::DefaultIfNullOrEq {
            variable,
            property,
            empty,
            default,
        } => {
            output.push_str("default_if_null_or_eq(");
            write_identifier(output, variable);
            output.push('.');
            write_identifier(output, property);
            output.push(',');
            write_value(output, empty);
            output.push(',');
            write_value(output, default);
            output.push(')');
        }
        ProjectionExpression::DefaultIfNull {
            variable,
            property,
            default,
        } => {
            output.push_str("default_if_null(");
            write_identifier(output, variable);
            output.push('.');
            write_identifier(output, property);
            output.push(',');
            write_value(output, default);
            output.push(')');
        }
        ProjectionExpression::CasePropertyNotNullOrEq {
            variable,
            property,
            empty,
            non_empty,
            null_or_empty,
        } => {
            output.push_str("case_property_not_null_or_eq(");
            write_identifier(output, variable);
            output.push('.');
            write_identifier(output, property);
            output.push(',');
            write_value(output, empty);
            output.push(',');
            write_value(output, non_empty);
            output.push(',');
            write_value(output, null_or_empty);
            output.push(')');
        }
        ProjectionExpression::CasePropertyEqualsRank {
            variable,
            property,
            branches,
            default,
        } => {
            output.push_str("case_property_equals_rank(");
            write_identifier(output, variable);
            output.push('.');
            write_identifier(output, property);
            for (candidate, rank) in branches {
                output.push(',');
                write_value(output, candidate);
                output.push_str("=>");
                write_value(output, rank);
            }
            output.push_str(",default=>");
            write_value(output, default);
            output.push(')');
        }
        ProjectionExpression::CaseLowerPropertyDefault {
            variable,
            property,
            default,
        } => {
            output.push_str("case_lower_property_default(");
            write_identifier(output, variable);
            output.push('.');
            write_identifier(output, property);
            output.push(',');
            write_value(output, default);
            output.push(')');
        }
        ProjectionExpression::CaseCoalesceDifferenceFloorZero { variable, terms } => {
            output.push_str("case_coalesce_difference_floor_zero(");
            for (index, term) in terms.iter().enumerate() {
                if index > 0 {
                    output.push('-');
                }
                output.push_str("coalesce(");
                write_identifier(output, variable);
                output.push('.');
                write_identifier(output, &term.property);
                output.push(',');
                write_value(output, &term.default);
                output.push(')');
            }
            output.push(')');
        }
        ProjectionExpression::CaseEntitySearchRank(expression) => {
            output.push_str("case_entity_search_rank(");
            write_identifier(output, &expression.variable);
            output.push('.');
            write_identifier(output, &expression.name_property);
            output.push(',');
            write_identifier(output, &expression.variable);
            output.push('.');
            write_identifier(output, &expression.aliases_property);
            output.push(',');
            write_value(output, &expression.raw_query);
            output.push(',');
            write_value(output, &expression.normalized_query);
            output.push(',');
            write_value(output, &expression.raw_input);
            output.push(',');
            write_value(output, &expression.exact_rank);
            output.push(',');
            write_value(output, &expression.alias_rank);
            output.push(',');
            write_value(output, &expression.fallback_rank);
            output.push(')');
        }
        ProjectionExpression::CaseColumnSearchRank(expression) => {
            output.push_str("case_column_search_rank(");
            write_identifier(output, &expression.column);
            output.push(',');
            write_value(output, &expression.raw_query);
            output.push(',');
            write_value(output, &expression.normalized_query);
            output.push(',');
            write_value(output, &expression.exact_rank);
            output.push(',');
            write_value(output, &expression.contains_rank);
            output.push(',');
            write_value(output, &expression.fallback_rank);
            output.push(')');
        }
        ProjectionExpression::ColumnDefaultIfNullOrEq {
            column,
            property,
            empty,
            default,
        } => {
            output.push_str("column_default_if_null_or_eq(");
            write_identifier(output, column);
            output.push('.');
            write_identifier(output, property);
            output.push(',');
            write_value(output, empty);
            output.push(',');
            write_value(output, default);
            output.push(')');
        }
        ProjectionExpression::ColumnValueDefaultIfNull { column, default } => {
            output.push_str("column_value_default_if_null(");
            write_identifier(output, column);
            output.push(',');
            write_value(output, default);
            output.push(')');
        }
        ProjectionExpression::ColumnValueCasePropertyNotNullOrEq {
            column,
            empty,
            non_empty,
            null_or_empty,
        } => {
            output.push_str("column_value_case_property_not_null_or_eq(");
            write_identifier(output, column);
            output.push(',');
            write_value(output, empty);
            output.push(',');
            write_value(output, non_empty);
            output.push(',');
            write_value(output, null_or_empty);
            output.push(')');
        }
        ProjectionExpression::Column(name) => {
            output.push_str("column(");
            write_identifier(output, name);
            output.push(')');
        }
        ProjectionExpression::ColumnProperty { column, property } => {
            output.push_str("column_property(");
            write_identifier(output, column);
            output.push('.');
            write_identifier(output, property);
            output.push(')');
        }
        ProjectionExpression::List(elements) => {
            output.push_str("list(");
            for (index, element) in elements.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                write_projection_expression(output, element);
            }
            output.push(')');
        }
        ProjectionExpression::ListFunction {
            function,
            arguments,
        } => {
            output.push_str("list_function(");
            output.push_str(function.function_name());
            for argument in arguments {
                output.push(',');
                write_projection_expression(output, argument);
            }
            output.push(')');
        }
        ProjectionExpression::StringFunction {
            function,
            arguments,
            ..
        } => {
            output.push_str("string_function(");
            output.push_str(function.function_name());
            for argument in arguments {
                output.push(',');
                write_projection_expression(output, argument);
            }
            output.push(')');
        }
        ProjectionExpression::ListComprehension(comprehension) => {
            output.push_str("list_comprehension(");
            write_identifier(output, &comprehension.variable);
            output.push(',');
            write_projection_expression(output, &comprehension.list);
            output.push_str(",where=");
            if let Some(predicate) = &comprehension.predicate {
                write_projection_expression(output, predicate);
            }
            output.push_str(",map=");
            if let Some(projection) = &comprehension.projection {
                write_projection_expression(output, projection);
            }
            output.push(')');
        }
        ProjectionExpression::ListQuantifier(quantifier) => {
            output.push_str("list_quantifier(");
            output.push_str(quantifier.quantifier.function_name());
            output.push(',');
            write_identifier(output, &quantifier.variable);
            output.push(',');
            write_projection_expression(output, &quantifier.list);
            output.push_str(",where=");
            write_projection_expression(output, &quantifier.predicate);
            output.push(')');
        }
        ProjectionExpression::NumericFunction { function, argument } => {
            output.push_str("numeric_function(");
            output.push_str(function.function_name());
            output.push(',');
            write_projection_expression(output, argument);
            output.push(')');
        }
        ProjectionExpression::Reduce(reduce) => {
            output.push_str("reduce(");
            write_identifier(output, &reduce.accumulator);
            output.push('=');
            write_projection_expression(output, &reduce.initial);
            output.push(',');
            write_identifier(output, &reduce.variable);
            output.push_str(",in=");
            write_projection_expression(output, &reduce.list);
            output.push_str(",map=");
            write_projection_expression(output, &reduce.expression);
            output.push(')');
        }
        ProjectionExpression::RelationshipEndpoint {
            endpoint,
            variable,
            endpoints,
        } => {
            output.push_str(endpoint.function_name());
            output.push('(');
            write_identifier(output, variable);
            for node in endpoints.iter().flatten() {
                output.push(',');
                write_identifier(output, node);
            }
            output.push(')');
        }
        ProjectionExpression::RelationshipValueEndpoint {
            endpoint,
            relationship,
            visibility,
        } => {
            output.push_str(endpoint.function_name());
            output.push_str("_value(");
            write_projection_expression(output, relationship);
            if let Some(visibility) = visibility {
                output.push_str(",visible=");
                super::predicate::write_predicate(output, visibility);
            }
            output.push(')');
        }
        ProjectionExpression::Pattern(pattern) => {
            output.push_str("pattern(");
            super::graph_match::write_program(output, &pattern.program);
            output.push_str(",graph=");
            super::common::write_identifier_list(output, &pattern.graph_variables);
            output.push_str(",arguments=");
            for (column, argument) in &pattern.arguments {
                write_identifier(output, column);
                output.push(':');
                write_projection_expression(output, argument);
                output.push(';');
            }
            if let Some(seeds) = &pattern.seeds {
                output.push_str(",seeds=");
                write_identifier(output, &seeds.variable);
                output.push(':');
                write_identifier(output, &seeds.column);
                output.push(':');
                for expression in &seeds.expressions {
                    write_projection_expression(output, expression);
                    output.push(';');
                }
                super::graph_match::write_program(output, &seeds.program);
            }
            output.push_str(",identity=");
            super::common::write_identifier_list(output, &pattern.identity_columns);
            output.push_str(",columns=");
            super::common::write_identifier_list(output, &pattern.columns);
            output.push_str(",where=");
            if let Some(predicate) = &pattern.predicate {
                write_projection_expression(output, predicate);
            }
            if let Some((direction, limit)) = pattern.per_input_top {
                output.push_str(&format!(",per_input_top={direction:?}/{limit}"));
            }
            output.push_str(",map=");
            if let Some(projection) = &pattern.projection {
                write_projection_expression(output, projection);
            }
            output.push(')');
        }
        ProjectionExpression::LocalVariable { name, property } => {
            output.push_str("local(");
            write_identifier(output, name);
            if let Some(property) = property {
                output.push('.');
                write_identifier(output, property);
            }
            output.push(')');
        }
        ProjectionExpression::ListIndex { list, index } => {
            output.push_str("list_index(");
            write_projection_expression(output, list);
            output.push(',');
            write_projection_expression(output, index);
            output.push(')');
        }
        ProjectionExpression::ListSlice { list, start, end } => {
            output.push_str("list_slice(");
            write_projection_expression(output, list);
            output.push_str(",start=");
            if let Some(start) = start {
                write_projection_expression(output, start);
            }
            output.push_str(",end=");
            if let Some(end) = end {
                write_projection_expression(output, end);
            }
            output.push(')');
        }
        ProjectionExpression::Path { function, column } => {
            output.push_str("path_");
            match function {
                PathFunction::Length => output.push_str("length("),
                PathFunction::Nodes => output.push_str("nodes("),
                PathFunction::Relationships => output.push_str("relationships("),
                PathFunction::NodeProperties(property) => {
                    output.push_str("node_properties(");
                    write_identifier(output, property);
                    output.push(',');
                }
            }
            write_identifier(output, column);
            output.push(')');
        }
        ProjectionExpression::TemporalFunction {
            function,
            arguments,
        } => {
            output.push_str("temporal_function(");
            output.push_str(&function.function_name());
            for argument in arguments {
                output.push(',');
                write_projection_expression(output, argument);
            }
            output.push(')');
        }
        ProjectionExpression::PropertyAccess { expression, key } => {
            output.push_str("property_access(");
            write_projection_expression(output, expression);
            output.push('.');
            write_identifier(output, key);
            output.push(')');
        }
        ProjectionExpression::MapLiteral(entries) => {
            output.push_str("map(");
            for (index, (key, value)) in entries.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                write_identifier(output, key);
                output.push(':');
                write_projection_expression(output, value);
            }
            output.push(')');
        }
    }
}

pub(super) fn write_aggregation_list(output: &mut String, items: &[Aggregation]) {
    output.push('[');
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        write_aggregation(output, item);
    }
    output.push(']');
}

fn write_aggregation(output: &mut String, item: &Aggregation) {
    output.push_str("Aggregation(");
    match item.function {
        AggregateFunction::Count => output.push_str("count"),
        AggregateFunction::Sum => output.push_str("sum"),
        AggregateFunction::Min => output.push_str("min"),
        AggregateFunction::Max => output.push_str("max"),
        AggregateFunction::Avg => output.push_str("avg"),
        AggregateFunction::Collect => output.push_str("collect"),
    }
    output.push('(');
    if item.distinct {
        output.push_str("distinct ");
    }
    match &item.target {
        AggregateTarget::Ranked {
            document_id,
            score,
            limit,
        } => {
            output.push_str("ranked:");
            write_identifier(output, document_id);
            write_identifier(output, score);
            output.push_str(&limit.to_string());
        }
        AggregateTarget::Column(column) => {
            output.push_str("column:");
            write_identifier(output, column);
        }
        AggregateTarget::ColumnProperty { column, property } => {
            output.push_str("column_property:");
            write_identifier(output, column);
            write_identifier(output, property);
        }
        AggregateTarget::All => output.push('*'),
        AggregateTarget::Variable(variable) => write_identifier(output, variable),
        AggregateTarget::Property { variable, property } => {
            write_identifier(output, variable);
            output.push('.');
            write_identifier(output, property);
        }
        AggregateTarget::Expression(expression) => {
            output.push_str("expression:");
            write_projection_expression(output, expression);
        }
    }
    output.push_str(") as ");
    write_identifier(output, &item.name);
    output.push(')');
}

pub(super) fn write_sort_list(output: &mut String, items: &[SortItem]) {
    output.push('[');
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        output.push_str("Sort(");
        match &item.key {
            SortKey::Property { variable, property } => {
                write_identifier(output, variable);
                output.push('.');
                write_identifier(output, property);
            }
            SortKey::Id { variable } => {
                output.push_str("id(");
                write_identifier(output, variable);
                output.push(')');
            }
            SortKey::Expression(expression) => write_projection_expression(output, expression),
            SortKey::Column(column) => write_identifier(output, column),
        }
        output.push(' ');
        match item.direction {
            SortDirection::Asc => output.push_str("asc"),
            SortDirection::Desc => output.push_str("desc"),
        }
        output.push(')');
    }
    output.push(']');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json_value_fingerprint(null_on_non_scalar: bool, null_on_error: bool) -> String {
        let expression = ProjectionExpression::JsonValue {
            expression: Box::new(ProjectionExpression::Column("metadata".into())),
            path: "$.state".into(),
            null_on_non_scalar,
            null_on_error,
        };
        let mut output = String::new();
        write_projection_expression(&mut output, &expression);
        output
    }

    #[test]
    fn json_string_has_a_distinct_fingerprint() {
        let strict = {
            let expression = ProjectionExpression::JsonString {
                expression: Box::new(ProjectionExpression::Column("metadata".into())),
                path: "$.state".into(),
                null_on_error: false,
            };
            let mut fingerprint = String::new();
            write_projection_expression(&mut fingerprint, &expression);
            fingerprint
        };
        let tolerant = {
            let expression = ProjectionExpression::JsonString {
                expression: Box::new(ProjectionExpression::Column("metadata".into())),
                path: "$.state".into(),
                null_on_error: true,
            };
            let mut fingerprint = String::new();
            write_projection_expression(&mut fingerprint, &expression);
            fingerprint
        };
        assert!(strict.starts_with("json_string("), "{strict}");
        assert!(tolerant.starts_with("try_json_string("), "{tolerant}");
        assert_ne!(strict, tolerant);
        assert_ne!(strict, json_value_fingerprint(false, false));
        assert_ne!(strict, json_value_fingerprint(true, false));
        assert_ne!(strict, json_value_fingerprint(false, true));
        assert_ne!(tolerant, json_value_fingerprint(false, true));
    }

    #[test]
    fn json_value_nonscalar_mode_has_a_distinct_fingerprint() {
        let strict = json_value_fingerprint(false, false);
        let null_on_non_scalar = json_value_fingerprint(true, false);
        let tolerant = json_value_fingerprint(false, true);
        assert_ne!(strict, null_on_non_scalar);
        assert_ne!(strict, tolerant);
        assert_ne!(null_on_non_scalar, tolerant);
        assert!(!strict.contains("null on nonscalar"), "{strict}");
        assert!(
            null_on_non_scalar.contains("null on nonscalar"),
            "{null_on_non_scalar}"
        );
        assert!(tolerant.starts_with("try_json_value("), "{tolerant}");
    }
}
