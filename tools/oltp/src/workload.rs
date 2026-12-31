// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use crate::backend::{Cell, Result, Session};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Scale {
    pub warehouses: i64,
    pub districts: i64,
    pub customers: i64,
    pub items: i64,
}
impl Default for Scale {
    fn default() -> Self {
        Self {
            warehouses: 1,
            districts: 10,
            customers: 30,
            items: 100,
        }
    }
}
impl Scale {
    pub fn validate(&self) -> Result<()> {
        if !(1..=100).contains(&self.warehouses)
            || !(1..=10).contains(&self.districts)
            || !(10..=3000).contains(&self.customers)
            || !(15..=100000).contains(&self.items)
        {
            return Err(crate::backend::Error::fatal("scale outside supported bounds: warehouses 1..100, districts 1..10, customers 10..3000, items 15..100000"));
        }
        if self.warehouses * self.items > 1_000_000 {
            return Err(crate::backend::Error::fatal(
                "fixture stock budget exceeds 1,000,000 rows",
            ));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Line {
    pub item: i64,
    pub warehouse: i64,
    pub quantity: i64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Request {
    NewOrder {
        warehouse: i64,
        district: i64,
        customer: i64,
        lines: Vec<Line>,
    },
    Payment {
        warehouse: i64,
        district: i64,
        customer_warehouse: i64,
        customer_district: i64,
        customer: i64,
        by_name: bool,
        amount: i64,
    },
    OrderStatus {
        warehouse: i64,
        district: i64,
        customer: i64,
        by_name: bool,
    },
    Delivery {
        warehouse: i64,
        carrier: i64,
    },
    StockLevel {
        warehouse: i64,
        district: i64,
        threshold: i64,
    },
}
impl Request {
    pub fn validate(&self, s: &Scale) -> Result<()> {
        let warehouse = |w: &i64| (1..=s.warehouses).contains(w);
        let district = |d: &i64| (1..=s.districts).contains(d);
        let customer = |c: &i64| (1..=s.customers).contains(c);
        let valid = match self {
            Self::NewOrder {
                warehouse: w,
                district: d,
                customer: c,
                lines,
            } => {
                warehouse(w)
                    && district(d)
                    && customer(c)
                    && (5..=15).contains(&lines.len())
                    && lines.iter().enumerate().all(|(i, l)| {
                        warehouse(&l.warehouse)
                            && (1..=10).contains(&l.quantity)
                            && ((1..=s.items).contains(&l.item)
                                || (i == lines.len() - 1 && l.item == s.items + 1))
                    })
            }
            Self::Payment {
                warehouse: w,
                district: d,
                customer_warehouse: cw,
                customer_district: cd,
                customer: c,
                amount,
                ..
            } => {
                warehouse(w)
                    && district(d)
                    && warehouse(cw)
                    && district(cd)
                    && customer(c)
                    && (100..=500000).contains(amount)
            }
            Self::OrderStatus {
                warehouse: w,
                district: d,
                customer: c,
                ..
            } => warehouse(w) && district(d) && customer(c),
            Self::Delivery {
                warehouse: w,
                carrier,
            } => warehouse(w) && (1..=10).contains(carrier),
            Self::StockLevel {
                warehouse: w,
                district: d,
                threshold,
            } => warehouse(w) && district(d) && (10..=20).contains(threshold),
        };
        if valid {
            Ok(())
        } else {
            Err(crate::backend::Error::fatal(
                "request violates workload scale/budget",
            ))
        }
    }

    /// Derive the intended outcome from frozen input, never from database rows.
    pub fn expected_rollback(&self, scale: &Scale) -> bool {
        matches!(self, Self::NewOrder { lines, .. }
            if lines.last().is_some_and(|line| line.item == scale.items + 1))
    }

    pub fn read_only(&self) -> bool {
        matches!(self, Self::OrderStatus { .. } | Self::StockLevel { .. })
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::NewOrder { .. } => "new_order",
            Self::Payment { .. } => "payment",
            Self::OrderStatus { .. } => "order_status",
            Self::Delivery { .. } => "delivery",
            Self::StockLevel { .. } => "stock_level",
        }
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Committed(Vec<Cell>),
    ExpectedRollback,
}
#[derive(Default)]
pub struct CommitInventory {
    pub payments: BTreeSet<i64>,
    pub new_orders: BTreeSet<i64>,
}

/// Pure workload logic is shared by every database adapter.
pub trait Workload: Sync {
    fn name(&self) -> &'static str;
    fn load(&self, session: &mut dyn Session, scale: &Scale) -> Result<()>;
    fn execute(
        &self,
        session: &mut dyn Session,
        request: &Request,
        id: i64,
        scale: &Scale,
    ) -> Result<Outcome>;
    fn validate(
        &self,
        session: &mut dyn Session,
        scale: &Scale,
        expected: Option<&CommitInventory>,
    ) -> Result<String>;
}
pub struct Rng(u64);
impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }
    pub fn next(&mut self, n: i64) -> i64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 32) % (n as u64)) as i64
    }
}
pub fn requests(scale: &Scale, seed: u64, count: usize) -> Vec<Request> {
    let mut rng = Rng::new(seed);
    (0..count)
        .map(|_| {
            let warehouse = rng.next(scale.warehouses) + 1;
            let district = rng.next(scale.districts) + 1;
            let customer = rng.next(scale.customers) + 1;
            match rng.next(100) {
                0..=44 => {
                    let len = rng.next(11) + 5;
                    let invalid = rng.next(100) == 0;
                    let lines = (0..len)
                        .map(|index| {
                            let remote = scale.warehouses > 1 && rng.next(100) == 0;
                            Line {
                                item: if invalid && index == len - 1 {
                                    scale.items + 1
                                } else {
                                    rng.next(scale.items) + 1
                                },
                                warehouse: if remote {
                                    (warehouse % scale.warehouses) + 1
                                } else {
                                    warehouse
                                },
                                quantity: rng.next(10) + 1,
                            }
                        })
                        .collect();
                    Request::NewOrder {
                        warehouse,
                        district,
                        customer,
                        lines,
                    }
                }
                45..=87 => {
                    let remote = scale.warehouses > 1 && rng.next(100) < 15;
                    Request::Payment {
                        warehouse,
                        district,
                        customer_warehouse: if remote {
                            (warehouse % scale.warehouses) + 1
                        } else {
                            warehouse
                        },
                        customer_district: if remote {
                            rng.next(scale.districts) + 1
                        } else {
                            district
                        },
                        customer,
                        by_name: rng.next(100) < 60,
                        amount: rng.next(499901) + 100,
                    }
                }
                88..=91 => Request::OrderStatus {
                    warehouse,
                    district,
                    customer,
                    by_name: rng.next(100) < 60,
                },
                92..=95 => Request::Delivery {
                    warehouse,
                    carrier: rng.next(10) + 1,
                },
                _ => Request::StockLevel {
                    warehouse,
                    district,
                    threshold: rng.next(11) + 10,
                },
            }
        })
        .collect()
}
