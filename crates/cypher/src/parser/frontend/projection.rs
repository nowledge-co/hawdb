// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Projection and aggregate grammar with direct AST lowering.
use super::lexer::TokenKind as T;
use super::Transformer;
use crate::*;
use hawdb_core::{ListFunction, Result, Value};
use hawdb_sql_syntax::peg::NodeId;
impl Transformer<'_> {
    pub(super) fn projection_clause(
        &mut self,
        node: NodeId,
        depth: usize,
        anonymous: &mut usize,
    ) -> Result<Clause> {
        let projection = self.tree.required(node, rule_id!("r_projection"));
        let distinct = self
            .tree
            .child(projection, rule_id!("r_distinct"))
            .is_some();
        let items = if let Some(items) = self.tree.take_projection(projection) {
            items?
        } else {
            let mut items = Vec::new();
            for item in self.iter_named_children(projection, rule_id!("r_item")) {
                items.push(self.projection_item(item, depth)?);
            }
            items
        };
        let predicate = self.fold_where(node, depth, anonymous)?;
        let mut order_by = Vec::new();
        if let Some(order) = self.tree.child(node, rule_id!("r_order")) {
            if let Some(items) = self.tree.take_order(order) {
                order_by = items?;
            } else {
                for item in self.iter_named_children(order, rule_id!("r_order_item")) {
                    order_by.push(self.order_item(item, depth)?);
                }
            }
        }
        let offset = self
            .tree
            .child(node, rule_id!("r_offset"))
            .map(|id| self.value(self.tree.required(id, rule_id!("v_value")), depth))
            .transpose()?;
        let limit = self
            .tree
            .child(node, rule_id!("r_limit"))
            .map(|id| self.value(self.tree.required(id, rule_id!("v_value")), depth))
            .transpose()?;
        let projection = ProjectionClause {
            distinct,
            items,
            predicate,
            order_by,
            offset,
            limit,
        };
        Ok(self.source(
            node,
            if self.tree.rule_id(node) == rule_id!("with_clause") {
                ClauseKind::With(projection)
            } else {
                ClauseKind::Return(projection)
            },
        ))
    }
    pub(super) fn projection_item(&mut self, item: NodeId, depth: usize) -> Result<ReturnItem> {
        let expression = self.projection_expression(item, depth)?;
        let alias = self.tree.child(item, rule_id!("r_alias")).map(|id| {
            self.ident(self.tree.required(id, rule_id!("v_identifier")))
                .into_owned()
        });
        Ok(self.source(item, ReturnItemKind { expression, alias }))
    }
    fn projection_expression(&mut self, node: NodeId, depth: usize) -> Result<ReturnExpression> {
        let mut expression =
            self.return_expression(self.tree.required(node, rule_id!("r_sum")), depth)?;
        if return_depth(&expression) > super::super::MAX_CYPHER_PARSER_DEPTH {
            return Err(self.error(node, "arithmetic expression exceeds maximum nesting depth"));
        }
        // `r_item` wraps trailing predicates inside `x_condition_tail`, while
        // `r_order_expression` still captures a direct `x_is_null` child.
        if let Some(tail) = self
            .tree
            .child(node, rule_id!("x_condition_tail"))
            .map(|tail| self.tree.children(tail)[0])
            .or_else(|| self.tree.child(node, rule_id!("x_is_null")))
        {
            let span = Some(SourceSpan {
                start: self.tree.span(node, self.tokens).start,
                end: self.tree.span(tail, self.tokens).end,
            });
            expression = match self.tree.node(tail).name {
                Some("x_is_null") => {
                    let negated = self.tree.child(tail, rule_id!("x_negated")).is_some();
                    if expression.kind.contains_aggregate() {
                        AstNode {
                            kind: ReturnExpressionKind::IsNull {
                                expression: Box::new(expression),
                                negated,
                            },
                            span,
                        }
                    } else {
                        let operand = match expression.kind {
                            ReturnExpressionKind::Value(value) => value,
                            ReturnExpressionKind::Path(path) => AstNode {
                                kind: ScalarExpressionKind::Path(path),
                                span: expression.span,
                            },
                            _ => {
                                return Err(self.error(
                                    node,
                                    "IS NULL in a projection requires a non-aggregate operand",
                                ))
                            }
                        };
                        let scalar = AstNode {
                            kind: ScalarExpressionKind::IsNull {
                                expression: Box::new(operand),
                                negated,
                            },
                            span,
                        };
                        AstNode {
                            kind: ReturnExpressionKind::Value(scalar),
                            span,
                        }
                    }
                }
                Some("x_contains") => {
                    let right = self.case_scalar(
                        self.tree.required(tail, rule_id!("x_case_scalar")),
                        depth + 1,
                    )?;
                    let op = self
                        .contains_binary_op(self.tree.required(tail, rule_id!("x_contains_op")));
                    let right_span = right.span;
                    let right = AstNode {
                        kind: ReturnExpressionKind::Value(right),
                        span: right_span,
                    };
                    combine_return_binary(expression, op, right, span)
                }
                Some("x_comparisons") => {
                    let comparisons = self.named_children(tail, rule_id!("x_comparison"));
                    let mut combined: Option<ReturnExpression> = None;
                    let mut previous = expression;
                    for comparison in comparisons {
                        let op = self.comparison_operator(
                            self.tree.required(comparison, rule_id!("x_comparison_op")),
                        );
                        let right = self.case_scalar(
                            self.tree.required(comparison, rule_id!("x_case_scalar")),
                            depth + 1,
                        )?;
                        let right_span = right.span;
                        let right_expr = AstNode {
                            kind: ReturnExpressionKind::Value(right),
                            span: right_span,
                        };
                        let link_span =
                            previous.span.zip(right_expr.span).map(|(l, r)| SourceSpan {
                                start: l.start,
                                end: r.end,
                            });
                        let link =
                            combine_return_binary(previous, op, right_expr.clone(), link_span);
                        combined = Some(match combined {
                            Some(left) => {
                                let and_span = left.span.zip(link.span).map(|(l, r)| SourceSpan {
                                    start: l.start,
                                    end: r.end,
                                });
                                combine_return_binary(left, ScalarBinaryOp::And, link, and_span)
                            }
                            None => link,
                        });
                        previous = right_expr;
                    }
                    combined.expect("comparison")
                }
                _ => unreachable!("projection condition tail"),
            };
        }
        // Fast path: avoid copying child `NodeId`s or allocating a
        // `Vec<ReturnExpression>` when no trailing `AND` / `OR` exists (#2341).
        let has_connective =
            self.tree.children(node).iter().any(|&child| {
                matches!(self.tree.node(child).name, Some("x_and_rest" | "x_or_rest"))
            });
        if !has_connective {
            return Ok(expression);
        }
        // Fold trailing `AND` / `OR` boolean connectives with standard
        // precedence (`AND` binds tighter than `OR`, left-associative).
        let mut pending_or: Option<ReturnExpression> = None;
        let mut current_and = expression;
        for child in self.tree.children(node).to_vec() {
            match self.tree.node(child).name {
                Some("x_and_rest") => {
                    let rhs = self.case_condition(
                        self.tree.required(child, rule_id!("x_condition")),
                        depth + 1,
                    )?;
                    let rhs_span = rhs.span;
                    let rhs_expr = AstNode {
                        kind: ReturnExpressionKind::Value(rhs),
                        span: rhs_span,
                    };
                    let span = current_and
                        .span
                        .zip(rhs_expr.span)
                        .map(|(l, r)| SourceSpan {
                            start: l.start,
                            end: r.end,
                        });
                    current_and =
                        combine_return_binary(current_and, ScalarBinaryOp::And, rhs_expr, span);
                }
                Some("x_or_rest") => {
                    pending_or = Some(match pending_or {
                        Some(prev) => {
                            let span = prev.span.zip(current_and.span).map(|(l, r)| SourceSpan {
                                start: l.start,
                                end: r.end,
                            });
                            combine_return_binary(prev, ScalarBinaryOp::Or, current_and, span)
                        }
                        None => current_and,
                    });
                    let rhs =
                        self.case_and(self.tree.required(child, rule_id!("x_and")), depth + 1)?;
                    let rhs_span = rhs.span;
                    current_and = AstNode {
                        kind: ReturnExpressionKind::Value(rhs),
                        span: rhs_span,
                    };
                }
                _ => {}
            }
        }
        Ok(match pending_or {
            Some(prev) => {
                let span = prev.span.zip(current_and.span).map(|(l, r)| SourceSpan {
                    start: l.start,
                    end: r.end,
                });
                combine_return_binary(prev, ScalarBinaryOp::Or, current_and, span)
            }
            None => current_and,
        })
    }
    pub(super) fn return_expression(
        &mut self,
        node: NodeId,
        depth: usize,
    ) -> Result<ReturnExpression> {
        let product = self.tree.rule_id(node) == rule_id!("r_product");
        let first_name = if product {
            rule_id!("r_atom")
        } else {
            rule_id!("r_product")
        };
        let first = self.tree.required(node, first_name);
        let first = if product {
            self.return_atom(first, depth)?
        } else {
            self.return_expression(first, depth)?
        };
        let mut rest = Vec::new();
        for item in self.iter_named_children(
            node,
            if product {
                rule_id!("r_product_rest")
            } else {
                rule_id!("r_sum_rest")
            },
        ) {
            let op = self.tree.required(
                item,
                if product {
                    rule_id!("r_product_op")
                } else {
                    rule_id!("r_sum_op")
                },
            );
            let op = match self.text(op) {
                "+" => ArithmeticOp::Add,
                "-" => ArithmeticOp::Subtract,
                "*" => ArithmeticOp::Multiply,
                "/" => ArithmeticOp::Divide,
                _ => ArithmeticOp::Remainder,
            };
            let rhs = self.tree.required(item, first_name);
            let rhs = if product {
                self.return_atom(rhs, depth)?
            } else {
                self.return_expression(rhs, depth)?
            };
            rest.push((op, rhs));
        }
        Ok(if rest.is_empty() {
            first
        } else {
            self.source(
                node,
                ReturnExpressionKind::Arithmetic {
                    first: Box::new(first),
                    rest,
                },
            )
        })
    }
    fn return_atom(&mut self, node: NodeId, depth: usize) -> Result<ReturnExpression> {
        self.expression_budget(node, depth + 1)?;
        let selected = self.tree.children(node)[0];
        let kind = match self.tree.node(selected).name.expect("return atom") {
            "r_paren" => {
                self.return_expression(
                    self.tree.required(
                        self.tree.required(selected, rule_id!("r_nested_sum")),
                        rule_id!("r_sum"),
                    ),
                    depth + 1,
                )?
                .kind
            }
            "r_unary" => {
                let operand = self.return_atom(
                    self.tree.required(
                        self.tree.required(selected, rule_id!("r_unary_contents")),
                        rule_id!("r_atom"),
                    ),
                    depth + 1,
                )?;
                let minus_one = self.source(
                    node,
                    ReturnExpressionKind::Value(AstNode::synthetic(ScalarExpressionKind::Value(
                        AstNode::synthetic(ValueExpressionKind::Literal(Value::Int(-1))),
                    ))),
                );
                ReturnExpressionKind::Arithmetic {
                    first: Box::new(minus_one),
                    rest: vec![(ArithmeticOp::Multiply, operand)],
                }
            }
            "x_timestamp_value" => {
                let value =
                    self.value(self.tree.required(selected, rule_id!("v_value")), depth + 1)?;
                ReturnExpressionKind::Value(
                    self.source(selected, ScalarExpressionKind::Value(value)),
                )
            }
            "x_scalar" => {
                if self.subtree_has_aggregate(selected) {
                    return self.return_scalar(selected, depth + 1);
                }
                ReturnExpressionKind::Value(self.scalar(selected, depth + 1)?)
            }
            "r_path" => {
                let path = if let Some(properties) =
                    self.tree.child(selected, rule_id!("x_path_properties"))
                {
                    self.scalar_path(properties, depth + 1)?
                } else {
                    ShortestPathReturnExpression::Length {
                        path_variable: self
                            .ident(self.tree.required(selected, rule_id!("v_identifier")))
                            .into_owned(),
                    }
                };
                ReturnExpressionKind::Path(path)
            }
            "r_collect_top" => {
                let (document_id, score) = self.identifier_pair(selected);
                let limit =
                    self.value(self.tree.required(selected, rule_id!("v_value")), depth + 1)?;
                ReturnExpressionKind::Aggregate(AggregateExpression::CollectTop {
                    document_id,
                    score,
                    limit,
                })
            }
            "r_aggregate" => ReturnExpressionKind::Aggregate(self.aggregate(selected, depth + 1)?),
            "r_list_function" => {
                let call = self.tree.required(selected, rule_id!("r_list_call"));
                let name = self.text(self.tree.required(call, rule_id!("x_list_function_name")));
                let string_function = hawdb_core::StringFunction::from_function_name(name);
                if name.eq_ignore_ascii_case("reduce") {
                    // The well-formed call is a scalar `x_list_function`.
                    return Err(self.error(
                        selected,
                        "reduce() requires `accumulator = initial, variable IN list | expression`",
                    ));
                }
                let numeric_function = hawdb_core::NumericFunction::from_function_name(name);
                let list_function = ListFunction::from_function_name(name);
                let mut arguments = Vec::new();
                for argument in self
                    .tree
                    .children(call)
                    .iter()
                    .copied()
                    .filter(|id| self.tree.rule_id(*id) == rule_id!("r_sum"))
                {
                    arguments.push(self.return_expression(argument, depth + 1)?)
                }
                if let Some(function) = string_function {
                    self.string_arity(selected, function, arguments.len())?;
                    if arguments.iter().any(contains_aggregate) {
                        if self
                            .iter_named_children(selected, rule_id!("x_postfix"))
                            .next()
                            .is_some()
                        {
                            return Err(self.error(
                                selected,
                                "aggregate string functions do not support postfixes",
                            ));
                        }
                        return Ok(self.source(
                            node,
                            ReturnExpressionKind::StringFunction {
                                function,
                                arguments,
                            },
                        ));
                    }
                    let scalars = arguments
                        .into_iter()
                        .map(|argument| self.scalar_return_argument(argument, selected, depth + 1))
                        .collect::<Result<Vec<_>>>()?;
                    let scalar = self.source(
                        call,
                        ScalarExpressionKind::StringFunction {
                            function,
                            arguments: scalars,
                        },
                    );
                    let scalar = self.scalar_postfixes(selected, scalar, depth + 1)?;
                    return Ok(self.source(node, ReturnExpressionKind::Value(scalar)));
                }
                if let Some(function) = numeric_function {
                    let argument = self.numeric_argument(selected, function, arguments)?;
                    if contains_aggregate(&argument) {
                        if self
                            .iter_named_children(selected, rule_id!("x_postfix"))
                            .next()
                            .is_some()
                        {
                            return Err(self.error(
                                selected,
                                "aggregate numeric functions do not support postfixes",
                            ));
                        }
                        return Ok(self.source(
                            node,
                            ReturnExpressionKind::NumericFunction {
                                function,
                                argument: Box::new(argument),
                            },
                        ));
                    }
                    let argument = self.scalar_return_argument(argument, selected, depth + 1)?;
                    let scalar = self.source(
                        call,
                        ScalarExpressionKind::NumericFunction {
                            function,
                            argument: Box::new(argument),
                        },
                    );
                    let scalar = self.scalar_postfixes(selected, scalar, depth + 1)?;
                    return Ok(self.source(node, ReturnExpressionKind::Value(scalar)));
                }
                let function = list_function.expect("list function");
                self.list_arity(selected, function, arguments.len())?;
                if arguments.iter().any(contains_aggregate) {
                    if self
                        .iter_named_children(selected, rule_id!("x_postfix"))
                        .next()
                        .is_some()
                    {
                        return Err(self.error(
                            selected,
                            "aggregate list functions do not support postfixes",
                        ));
                    }
                    ReturnExpressionKind::ListFunction {
                        function,
                        arguments,
                    }
                } else {
                    let mut scalars = Vec::new();
                    for argument in arguments {
                        scalars.push(self.scalar_return_argument(argument, selected, depth + 1)?);
                    }
                    let scalar = self.source(
                        call,
                        ScalarExpressionKind::ListFunction {
                            function,
                            arguments: scalars,
                        },
                    );
                    ReturnExpressionKind::Value(self.scalar_postfixes(
                        selected,
                        scalar,
                        depth + 1,
                    )?)
                }
            }
            _ => unreachable!("return atom rule"),
        };
        Ok(self.source(node, kind))
    }
    fn aggregate(&mut self, node: NodeId, depth: usize) -> Result<AggregateExpression> {
        let function = match self
            .text(self.tree.required(node, rule_id!("r_aggregate_name")))
            .to_ascii_uppercase()
            .as_str()
        {
            "COUNT" => AggregateFunctionName::Count,
            "SUM" => AggregateFunctionName::Sum,
            "MIN" => AggregateFunctionName::Min,
            "MAX" => AggregateFunctionName::Max,
            "AVG" => AggregateFunctionName::Avg,
            _ => AggregateFunctionName::Collect,
        };
        let contents = self.tree.required(node, rule_id!("r_aggregate_contents"));
        let distinct = self.tree.child(contents, rule_id!("r_distinct")).is_some();
        if self.tree.child(contents, rule_id!("r_star")).is_some() {
            if function != AggregateFunctionName::Count || distinct {
                return Err(self.error(node, "COUNT(DISTINCT *) is not supported"));
            }
            return Ok(AggregateExpression::CountAll);
        }
        let arg = self.tree.required(contents, rule_id!("r_sum"));
        let tokens = &self.tokens[self.tree.node(arg).start..self.tree.node(arg).end];
        let ordinary_word = |token: &super::lexer::Token| {
            token.kind == T::QuotedIdentifier
                || (token.kind == T::Word
                    && !["true", "false", "null"]
                        .iter()
                        .any(|word| token.is_keyword(self.input, word)))
        };
        let simple = match tokens {
            [token] => ordinary_word(token),
            [left, dot, right] => {
                ordinary_word(left)
                    && dot.kind == T::Dot
                    && matches!(right.kind, T::Word | T::QuotedIdentifier)
            }
            _ => false,
        };
        if simple
            && (!distinct
                || matches!(
                    function,
                    AggregateFunctionName::Count | AggregateFunctionName::Collect
                ))
        {
            let variable =
                super::lexer::unquote_identifier(tokens[0].text(self.input)).into_owned();
            let property = tokens
                .get(2)
                .map(|token| super::lexer::unquote_identifier(token.text(self.input)).into_owned());
            let fixed = match (function, property) {
                (AggregateFunctionName::Count, Some(property)) => {
                    Some(AggregateExpression::CountProperty {
                        variable,
                        property,
                        distinct,
                    })
                }
                (AggregateFunctionName::Count, None) => {
                    Some(AggregateExpression::CountVariable { variable, distinct })
                }
                (AggregateFunctionName::Collect, Some(property)) => {
                    Some(AggregateExpression::CollectProperty {
                        variable,
                        property,
                        distinct,
                    })
                }
                (AggregateFunctionName::Collect, None) => {
                    Some(AggregateExpression::CollectVariable { variable, distinct })
                }
                (AggregateFunctionName::Min, Some(property)) => {
                    Some(AggregateExpression::MinProperty { variable, property })
                }
                (AggregateFunctionName::Max, Some(property)) => {
                    Some(AggregateExpression::MaxProperty { variable, property })
                }
                (AggregateFunctionName::Max, None) => {
                    Some(AggregateExpression::MaxVariable { variable })
                }
                (AggregateFunctionName::Avg, Some(property)) => {
                    Some(AggregateExpression::AvgProperty { variable, property })
                }
                _ => None,
            };
            if let Some(fixed) = fixed {
                return Ok(fixed);
            }
        }
        let argument = Box::new(self.return_expression(arg, depth)?);
        Ok(AggregateExpression::Expression {
            function,
            distinct,
            argument,
        })
    }
    pub(super) fn order_item(&mut self, node: NodeId, depth: usize) -> Result<OrderItem> {
        let expression = self.tree.required(node, rule_id!("r_order_expression"));
        let expression = order_expression(self.projection_expression(expression, depth)?);
        let direction = if self
            .tree
            .child(node, rule_id!("r_direction"))
            .is_some_and(|id| self.text(id).eq_ignore_ascii_case("DESC"))
        {
            OrderDirection::Desc
        } else {
            OrderDirection::Asc
        };
        Ok(self.source(
            node,
            OrderItemKind {
                expression,
                direction,
            },
        ))
    }
    fn subtree_has_aggregate(&self, node: NodeId) -> bool {
        if self.tree.rule_id(node) == rule_id!("r_aggregate") {
            return true;
        }
        self.tree
            .children(node)
            .iter()
            .copied()
            .any(|child| self.subtree_has_aggregate(child))
    }
    fn return_scalar(&mut self, node: NodeId, depth: usize) -> Result<ReturnExpression> {
        if !self.subtree_has_aggregate(node) {
            let scalar = self.scalar(node, depth)?;
            return Ok(self.source(node, ReturnExpressionKind::Value(scalar)));
        }
        self.expression_budget(node, depth + 1)?;
        let primary = self.tree.required(node, rule_id!("x_primary"));
        if let Some(postfix) = self.iter_named_children(node, rule_id!("x_postfix")).next() {
            return Err(self.error(
                postfix,
                "postfixes are not supported on expressions containing aggregates",
            ));
        }
        let selected = self.tree.children(primary)[0];
        let kind = match self.tree.node(selected).name.expect("scalar atom") {
            "r_aggregate" => ReturnExpressionKind::Aggregate(self.aggregate(selected, depth + 1)?),
            "x_coalesce" => {
                let mut args = Vec::new();
                for child in self.iter_named_children(selected, rule_id!("x_scalar")) {
                    args.push(self.return_scalar(child, depth + 1)?);
                }
                ReturnExpressionKind::Coalesce(args)
            }
            "x_lower" => ReturnExpressionKind::Lower(Box::new(self.return_scalar(
                self.tree.required(selected, rule_id!("x_scalar")),
                depth + 1,
            )?)),
            "x_conversion" => {
                let function = hawdb_core::ConversionFunction::from_function_name(
                    self.text(self.tree.required(selected, rule_id!("v_identifier"))),
                )
                .expect("matched conversion function");
                let argument = match self.tree.child(selected, rule_id!("x_scalar")) {
                    Some(argument) => self.return_scalar(argument, depth + 1)?,
                    None => self.return_case_scalar(
                        self.tree.required(selected, rule_id!("x_case_scalar")),
                        depth + 1,
                    )?,
                };
                ReturnExpressionKind::Conversion {
                    function,
                    argument: Box::new(argument),
                }
            }
            "x_condition_paren" => {
                let inner = self.return_case_boolean(
                    self.tree.required(selected, rule_id!("x_or")),
                    depth + 2,
                )?;
                ReturnExpressionKind::Not(Box::new(self.source(selected, inner.kind)))
            }
            "x_list_function" => {
                let name = self.text(
                    self.tree
                        .required(selected, rule_id!("x_list_function_name")),
                );
                if name.eq_ignore_ascii_case("reduce")
                    || hawdb_core::ListQuantifier::from_function_name(name).is_some()
                {
                    return Err(self.error(
                        selected,
                        "aggregate functions are not supported inside list quantifiers or reduce()",
                    ));
                }
                let string_function = hawdb_core::StringFunction::from_function_name(name);
                let numeric_function = hawdb_core::NumericFunction::from_function_name(name);
                let list_function = ListFunction::from_function_name(name);
                let mut arguments = Vec::new();
                for arg in self
                    .tree
                    .children(selected)
                    .iter()
                    .copied()
                    .filter(|id| self.tree.rule_id(*id) == rule_id!("x_case_scalar"))
                {
                    arguments.push(self.return_case_scalar(arg, depth + 1)?);
                }
                if let Some(function) = string_function {
                    self.string_arity(selected, function, arguments.len())?;
                    ReturnExpressionKind::StringFunction {
                        function,
                        arguments,
                    }
                } else if let Some(function) = numeric_function {
                    ReturnExpressionKind::NumericFunction {
                        function,
                        argument: Box::new(self.numeric_argument(selected, function, arguments)?),
                    }
                } else {
                    let function = list_function.expect("list function");
                    self.list_arity(selected, function, arguments.len())?;
                    ReturnExpressionKind::ListFunction {
                        function,
                        arguments,
                    }
                }
            }
            "x_list" => {
                let list = self.tree.children(selected)[0];
                if self.tree.node(list).name != Some("x_expression_list") {
                    return Err(self.error(
                        selected,
                        "aggregate functions are not supported in list comprehensions",
                    ));
                }
                let mut elements = Vec::new();
                for child in self
                    .tree
                    .children(
                        self.tree
                            .required(list, rule_id!("x_expression_list_contents")),
                    )
                    .iter()
                    .copied()
                {
                    let element = self.return_case_boolean(child, depth + 1)?;
                    if matches!(
                        element.kind,
                        ReturnExpressionKind::Value(AstNode {
                            kind: ScalarExpressionKind::PatternPredicate(_),
                            ..
                        })
                    ) {
                        return Err(self.error(
                            child,
                            "a pattern is not a list element; use a pattern comprehension [pattern | expression]",
                        ));
                    }
                    elements.push(element);
                }
                ReturnExpressionKind::List(elements)
            }
            "x_case" => self.return_case_expression(selected, depth + 1)?,
            _ => {
                return Err(self.error(
                    selected,
                    "aggregate functions are not supported in this expression position",
                ));
            }
        };
        Ok(self.source(node, kind))
    }
    fn return_case_scalar(&mut self, node: NodeId, depth: usize) -> Result<ReturnExpression> {
        if !self.subtree_has_aggregate(node) {
            let scalar = self.case_scalar(node, depth)?;
            return Ok(self.source(node, ReturnExpressionKind::Value(scalar)));
        }
        self.return_scalar_arithmetic(self.tree.required(node, rule_id!("x_sum")), depth)
    }
    fn return_scalar_arithmetic(&mut self, node: NodeId, depth: usize) -> Result<ReturnExpression> {
        if !self.subtree_has_aggregate(node) {
            let scalar = self.scalar_arithmetic(node, depth)?;
            return Ok(self.source(node, ReturnExpressionKind::Value(scalar)));
        }
        let product = self.tree.rule_id(node) == rule_id!("x_product");
        let children = self.tree.children(node);
        let first = if product {
            self.return_scalar_operand(children[0], depth)?
        } else {
            self.return_scalar_arithmetic(children[0], depth)?
        };
        let mut rest = Vec::new();
        for (index, pair) in children[1..].as_chunks::<2>().0.iter().enumerate() {
            self.expression_budget(pair[0], depth + index + 3)?;
            let op = match self.text(pair[0]) {
                "+" => ArithmeticOp::Add,
                "-" => ArithmeticOp::Subtract,
                "*" => ArithmeticOp::Multiply,
                "/" => ArithmeticOp::Divide,
                _ => ArithmeticOp::Remainder,
            };
            let right = if product {
                self.return_scalar_operand(pair[1], depth)?
            } else {
                self.return_scalar_arithmetic(pair[1], depth)?
            };
            rest.push((op, right));
        }
        Ok(if rest.is_empty() {
            first
        } else {
            self.source(
                node,
                ReturnExpressionKind::Arithmetic {
                    first: Box::new(first),
                    rest,
                },
            )
        })
    }
    fn return_scalar_operand(&mut self, node: NodeId, depth: usize) -> Result<ReturnExpression> {
        if !self.subtree_has_aggregate(node) {
            return self.return_case_scalar_fallback(node, depth);
        }
        self.expression_budget(node, depth + 1)?;
        let child = self.tree.children(node)[0];
        match self.tree.node(child).name {
            Some("x_scalar") => self.return_scalar(child, depth),
            Some("x_or") => self.return_case_boolean(child, depth + 1),
            Some("x_operand") => {
                let operand = self.return_scalar_operand(child, depth + 1)?;
                let minus_one = self.source(
                    node,
                    ReturnExpressionKind::Value(AstNode::synthetic(ScalarExpressionKind::Value(
                        AstNode::synthetic(ValueExpressionKind::Literal(Value::Int(-1))),
                    ))),
                );
                Ok(self.source(
                    node,
                    ReturnExpressionKind::Arithmetic {
                        first: Box::new(minus_one),
                        rest: vec![(ArithmeticOp::Multiply, operand)],
                    },
                ))
            }
            _ => Err(self.error(
                child,
                "aggregate functions are not supported in this operand position",
            )),
        }
    }
    fn return_case_scalar_fallback(
        &mut self,
        node: NodeId,
        depth: usize,
    ) -> Result<ReturnExpression> {
        self.expression_budget(node, depth + 1)?;
        let child = self.tree.children(node)[0];
        let scalar = match self.tree.node(child).name {
            Some("x_scalar") => self.scalar(child, depth)?,
            Some("x_timestamp_value") => {
                let value = self.value(self.tree.required(child, rule_id!("v_value")), depth)?;
                self.source(child, ScalarExpressionKind::Value(value))
            }
            Some("x_or") => {
                let expr = self.case_boolean(child, depth + 1)?;
                self.source(node, expr.kind)
            }
            Some("x_operand") => {
                let operand = self.return_case_scalar_fallback(child, depth + 1)?;
                let minus_one = self.source(
                    node,
                    ReturnExpressionKind::Value(AstNode::synthetic(ScalarExpressionKind::Value(
                        AstNode::synthetic(ValueExpressionKind::Literal(Value::Int(-1))),
                    ))),
                );
                return Ok(self.source(
                    node,
                    ReturnExpressionKind::Arithmetic {
                        first: Box::new(minus_one),
                        rest: vec![(ArithmeticOp::Multiply, operand)],
                    },
                ));
            }
            _ => unreachable!("scalar operand capture"),
        };
        Ok(self.source(node, ReturnExpressionKind::Value(scalar)))
    }
    fn return_case_boolean(&mut self, node: NodeId, depth: usize) -> Result<ReturnExpression> {
        if !self.subtree_has_aggregate(node) {
            let scalar = self.case_boolean(node, depth)?;
            return Ok(self.source(node, ReturnExpressionKind::Value(scalar)));
        }
        let mut terms = Vec::new();
        for (index, and) in self
            .iter_named_children(node, rule_id!("x_and"))
            .enumerate()
        {
            self.expression_budget(and, depth + index)?;
            terms.push(self.return_case_and(and, depth + index)?);
        }
        for rest in self.iter_named_children(node, rule_id!("x_or_rest")) {
            let index = terms.len();
            self.expression_budget(rest, depth + index)?;
            terms.push(
                self.return_case_and(self.tree.required(rest, rule_id!("x_and")), depth + index)?,
            );
        }
        Ok(join_return_boolean(terms, ScalarBinaryOp::Or))
    }
    fn return_case_and(&mut self, node: NodeId, depth: usize) -> Result<ReturnExpression> {
        let mut terms =
            vec![self
                .return_case_condition(self.tree.required(node, rule_id!("x_condition")), depth)?];
        for rest in self.iter_named_children(node, rule_id!("x_and_rest")) {
            let index = terms.len();
            self.expression_budget(rest, depth + index)?;
            terms.push(self.return_case_condition(
                self.tree.required(rest, rule_id!("x_condition")),
                depth + index,
            )?);
        }
        Ok(join_return_boolean(terms, ScalarBinaryOp::And))
    }
    fn return_case_condition(&mut self, node: NodeId, depth: usize) -> Result<ReturnExpression> {
        self.expression_budget(node, depth + 1)?;
        if let Some(not) = self.tree.child(node, rule_id!("x_not")) {
            let expression = self.return_case_condition(
                self.tree.required(
                    self.tree.required(not, rule_id!("x_not_contents")),
                    rule_id!("x_condition"),
                ),
                depth + 1,
            )?;
            return Ok(self.source(node, ReturnExpressionKind::Not(Box::new(expression))));
        }
        let base = self.tree.required(node, rule_id!("x_condition_base"));
        let selected = self.tree.children(base)[0];
        let left = match self.tree.node(selected).name {
            Some("w_graph") => {
                let pattern = Box::new(self.expression_pattern(selected, depth + 1)?);
                self.source(
                    selected,
                    ReturnExpressionKind::Value(
                        self.source(selected, ScalarExpressionKind::PatternPredicate(pattern)),
                    ),
                )
            }
            Some("x_condition_paren") => {
                let inner = self.return_case_boolean(
                    self.tree.required(selected, rule_id!("x_or")),
                    depth + 1,
                )?;
                self.source(selected, inner.kind)
            }
            Some("x_list_contains") => {
                let args = self.named_children(selected, rule_id!("x_case_scalar"));
                let left = self.return_case_scalar(args[0], depth + 1)?;
                let right = self.return_case_scalar(args[1], depth + 1)?;
                return_binary_node(selected, left, ScalarBinaryOp::ListContains, right)
            }
            Some("x_case_scalar") => self.return_case_scalar(selected, depth + 1)?,
            _ => unreachable!("condition base"),
        };
        let Some(tail) = self.tree.child(node, rule_id!("x_condition_tail")) else {
            return Ok(left);
        };
        let tail = self.tree.children(tail)[0];
        Ok(match self.tree.node(tail).name {
            Some("x_is_null") => self.source(
                node,
                ReturnExpressionKind::IsNull {
                    expression: Box::new(left),
                    negated: self.tree.child(tail, rule_id!("x_negated")).is_some(),
                },
            ),
            Some("x_contains") => {
                let right = self.return_case_scalar(
                    self.tree.required(tail, rule_id!("x_case_scalar")),
                    depth + 1,
                )?;
                let op =
                    self.contains_binary_op(self.tree.required(tail, rule_id!("x_contains_op")));
                self.source(
                    node,
                    ReturnExpressionKind::Binary {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    },
                )
            }
            Some("x_comparisons") => {
                let comparisons = self.named_children(tail, rule_id!("x_comparison"));
                let chained = comparisons.len() > 1;
                let mut links = Vec::new();
                let mut previous = left;
                for comparison in comparisons {
                    let op = self.comparison_operator(
                        self.tree.required(comparison, rule_id!("x_comparison_op")),
                    );
                    let right = self.return_case_scalar(
                        self.tree.required(comparison, rule_id!("x_case_scalar")),
                        depth + 1,
                    )?;
                    links.push(return_binary(previous, op, right.clone()));
                    previous = right;
                }
                let mut iter = links.into_iter();
                let mut expression = iter.next().expect("comparison");
                for link in iter {
                    expression = return_binary(expression, ScalarBinaryOp::And, link);
                }
                if chained {
                    expression
                } else {
                    self.source(node, expression.kind)
                }
            }
            _ => unreachable!("condition suffix"),
        })
    }
    fn return_case_branch_result(
        &mut self,
        node: NodeId,
        depth: usize,
    ) -> Result<ReturnExpression> {
        if self.tree.child(node, rule_id!("x_or_rest")).is_none() {
            let and = self.tree.required(node, rule_id!("x_and"));
            if self.tree.child(and, rule_id!("x_and_rest")).is_none() {
                let condition = self.tree.required(and, rule_id!("x_condition"));
                if self.tree.child(condition, rule_id!("x_not")).is_none()
                    && self
                        .tree
                        .child(condition, rule_id!("x_condition_tail"))
                        .is_none()
                {
                    let base = self.tree.required(condition, rule_id!("x_condition_base"));
                    let selected = self.tree.children(base)[0];
                    if self.tree.node(selected).name == Some("x_case_scalar") {
                        return self.return_case_scalar(selected, depth);
                    }
                }
            }
        }
        self.return_case_boolean(node, depth)
    }
    fn return_case_expression(
        &mut self,
        node: NodeId,
        depth: usize,
    ) -> Result<ReturnExpressionKind> {
        let selected = self.tree.children(node)[0];
        let body = if self.tree.rule_id(selected) == rule_id!("x_special_case") {
            self.tree.required(selected, rule_id!("x_case_body"))
        } else {
            selected
        };
        let inner = self.tree.children(body)[0];
        let simple = self.tree.rule_id(inner) == rule_id!("x_simple_case");
        let operand = if simple {
            Some(Box::new(self.return_case_boolean(
                self.tree.required(inner, rule_id!("x_or")),
                depth,
            )?))
        } else {
            None
        };
        let mut branches = Vec::new();
        for branch in self.iter_named_children(
            inner,
            if simple {
                rule_id!("x_simple_branch")
            } else {
                rule_id!("x_searched_branch")
            },
        ) {
            let (condition, result) = if simple {
                (
                    self.return_case_scalar(
                        self.tree.required(branch, rule_id!("x_case_scalar")),
                        depth,
                    )?,
                    self.return_case_branch_result(
                        self.tree.required(branch, rule_id!("x_or")),
                        depth,
                    )?,
                )
            } else {
                let ors = self.named_children(branch, rule_id!("x_or"));
                (
                    self.return_case_boolean(ors[0], depth)?,
                    self.return_case_branch_result(ors[1], depth)?,
                )
            };
            branches.push((condition, result));
        }
        let otherwise = self
            .tree
            .child(inner, rule_id!("x_else"))
            .map(|id| {
                self.return_case_branch_result(self.tree.required(id, rule_id!("x_or")), depth)
                    .map(Box::new)
            })
            .transpose()?;
        Ok(ReturnExpressionKind::Case {
            operand,
            branches,
            otherwise,
        })
    }
}
fn combine_return_binary(
    left: ReturnExpression,
    op: ScalarBinaryOp,
    right: ReturnExpression,
    span: Option<SourceSpan>,
) -> ReturnExpression {
    if !left.kind.contains_aggregate()
        && !right.kind.contains_aggregate()
        && matches!(
            left.kind,
            ReturnExpressionKind::Value(_) | ReturnExpressionKind::Path(_)
        )
        && matches!(
            right.kind,
            ReturnExpressionKind::Value(_) | ReturnExpressionKind::Path(_)
        )
    {
        let left_scalar = match left.kind {
            ReturnExpressionKind::Value(value) => value,
            ReturnExpressionKind::Path(path) => AstNode {
                kind: ScalarExpressionKind::Path(path),
                span: left.span,
            },
            _ => unreachable!("checked scalar/path left operand"),
        };
        let right_scalar = match right.kind {
            ReturnExpressionKind::Value(value) => value,
            ReturnExpressionKind::Path(path) => AstNode {
                kind: ScalarExpressionKind::Path(path),
                span: right.span,
            },
            _ => unreachable!("checked scalar/path right operand"),
        };
        return AstNode {
            kind: ReturnExpressionKind::Value(AstNode {
                kind: ScalarExpressionKind::Binary {
                    left: Box::new(left_scalar),
                    op,
                    right: Box::new(right_scalar),
                },
                span,
            }),
            span,
        };
    }
    AstNode {
        kind: ReturnExpressionKind::Binary {
            left: Box::new(left),
            op,
            right: Box::new(right),
        },
        span,
    }
}
fn return_binary(
    left: ReturnExpression,
    op: ScalarBinaryOp,
    right: ReturnExpression,
) -> ReturnExpression {
    let span = left.span.zip(right.span).map(|(l, r)| SourceSpan {
        start: l.start,
        end: r.end,
    });
    AstNode {
        kind: ReturnExpressionKind::Binary {
            left: Box::new(left),
            op,
            right: Box::new(right),
        },
        span,
    }
}
fn return_binary_node(
    _node: NodeId,
    left: ReturnExpression,
    op: ScalarBinaryOp,
    right: ReturnExpression,
) -> ReturnExpression {
    return_binary(left, op, right)
}
fn join_return_boolean(mut terms: Vec<ReturnExpression>, op: ScalarBinaryOp) -> ReturnExpression {
    let mut expression = terms.pop().expect("boolean operand");
    while let Some(left) = terms.pop() {
        expression = return_binary(left, op, expression);
    }
    expression
}
fn return_depth(value: &ReturnExpression) -> usize {
    match &value.kind {
        ReturnExpressionKind::Arithmetic { first, rest } => {
            rest.iter().fold(return_depth(first), |depth, (_, right)| {
                depth.max(return_depth(right)) + 1
            })
        }
        kind => {
            let mut max = 0;
            kind.all_children(|child| {
                max = max.max(return_depth(child));
                true
            });
            max + 1
        }
    }
}
fn contains_aggregate(value: &ReturnExpression) -> bool {
    value.kind.contains_aggregate()
}

fn order_expression(expression: ReturnExpression) -> OrderExpression {
    let span = expression.span;
    match expression.kind {
        ReturnExpressionKind::Value(value) => match value.kind {
            ScalarExpressionKind::Variable(name) => OrderExpression::Column(name),
            ScalarExpressionKind::Property { variable, property } => {
                OrderExpression::Property { variable, property }
            }
            ScalarExpressionKind::Id(variable) => OrderExpression::Id { variable },
            kind => OrderExpression::Value(AstNode {
                kind,
                span: value.span,
            }),
        },
        ReturnExpressionKind::Path(path) => OrderExpression::Value(AstNode {
            kind: ScalarExpressionKind::Path(path),
            span,
        }),
        kind => OrderExpression::Projection(AstNode { kind, span }),
    }
}
