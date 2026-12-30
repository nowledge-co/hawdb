// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Independent, post-measurement ledger reconstruction from complete paged rows.
use crate::{
    backend::{integer, Cell, Error, Result, Session},
    workload::{CommitInventory, Scale},
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

type Pair = (i64, i64);
type Triple = (i64, i64, i64);
#[derive(Default)]
struct District {
    next: i64,
    ytd: i64,
    paid: i64,
    max_order: i64,
    orders: i64,
}
#[derive(Default)]
struct Customer {
    balance: i64,
    ytd: i64,
    payments: i64,
    deliveries: i64,
    paid: i64,
    history: i64,
    delivered_amount: i64,
    delivered_count: i64,
}
#[derive(Default)]
struct Stock {
    quantity: i64,
    ytd: i64,
    orders: i64,
    remote: i64,
    expected_ytd: i64,
    expected_orders: i64,
    expected_remote: i64,
}
#[derive(Default)]
struct Order {
    customer: i64,
    carrier: Option<i64>,
    lines: i64,
    entry: i64,
    actual_lines: i64,
    delivered_amount: i64,
    delivered: bool,
}
fn require(ok: bool, detail: impl ToString) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::fatal(format!(
            "TPC-C invariant failed: {}",
            detail.to_string()
        )))
    }
}
fn pair(r: &[Cell]) -> Result<Pair> {
    Ok((integer(r, 0)?, integer(r, 1)?))
}
fn triple(r: &[Cell]) -> Result<Triple> {
    Ok((integer(r, 0)?, integer(r, 1)?, integer(r, 2)?))
}
fn optional(r: &[Cell], i: usize) -> Result<Option<i64>> {
    match r.get(i) {
        Some(Cell::Null) => Ok(None),
        _ => Ok(Some(integer(r, i)?)),
    }
}

pub fn validate(
    s: &mut dyn Session,
    scale: &Scale,
    tables: &[(&str, &str, &str)],
    expected: Option<&CommitInventory>,
) -> Result<String> {
    let mut warehouses: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    let mut districts: BTreeMap<Pair, District> = BTreeMap::new();
    let mut customers: BTreeMap<Triple, Customer> = BTreeMap::new();
    let mut stocks: BTreeMap<Pair, Stock> = BTreeMap::new();
    let mut orders: BTreeMap<Triple, Order> = BTreeMap::new();
    let mut pending = BTreeSet::new();
    let mut payments = BTreeSet::new();
    let mut new_orders = BTreeSet::new();
    let mut item_count = 0;
    let mut hash = Sha256::new();
    for (table, _, order) in tables {
        hash.update(table.as_bytes());
        let mut offset = 0;
        loop {
            let rows = s.query(
                &format!("SELECT * FROM tpcc_{table} ORDER BY {order} LIMIT 500 OFFSET {offset}"),
                &[],
            )?;
            if rows.is_empty() {
                break;
            }
            offset += rows.len();
            for r in rows {
                hash.update(serde_json::to_vec(&r).map_err(Error::fatal)?);
                hash.update(b"\n");
                match *table {
                    "warehouse" => {
                        warehouses.insert(integer(&r, 0)?, (integer(&r, 2)?, 0));
                    }
                    "district" => {
                        districts.insert(
                            pair(&r)?,
                            District {
                                next: integer(&r, 4)?,
                                ytd: integer(&r, 3)?,
                                ..District::default()
                            },
                        );
                    }
                    "customer" => {
                        customers.insert(
                            triple(&r)?,
                            Customer {
                                balance: integer(&r, 7)?,
                                ytd: integer(&r, 8)?,
                                payments: integer(&r, 9)?,
                                deliveries: integer(&r, 10)?,
                                ..Customer::default()
                            },
                        );
                    }
                    "history" => {
                        let id = integer(&r, 0)?;
                        require(id > 0 && payments.insert(id), "unique positive Payment ID")?;
                        let amount = integer(&r, 6)?;
                        let c = customers
                            .get_mut(&(integer(&r, 1)?, integer(&r, 2)?, integer(&r, 3)?))
                            .ok_or_else(|| Error::fatal("history customer absent"))?;
                        c.paid += amount;
                        c.history += 1;
                        warehouses
                            .get_mut(&integer(&r, 4)?)
                            .ok_or_else(|| Error::fatal("history warehouse absent"))?
                            .1 += amount;
                        districts
                            .get_mut(&(integer(&r, 4)?, integer(&r, 5)?))
                            .ok_or_else(|| Error::fatal("history district absent"))?
                            .paid += amount;
                    }
                    "item" => {
                        item_count += 1;
                        require(
                            integer(&r, 1)? == 100 + integer(&r, 0)? % 9900,
                            "item price",
                        )?;
                    }
                    "stock" => {
                        stocks.insert(
                            pair(&r)?,
                            Stock {
                                quantity: integer(&r, 2)?,
                                ytd: integer(&r, 3)?,
                                orders: integer(&r, 4)?,
                                remote: integer(&r, 5)?,
                                ..Stock::default()
                            },
                        );
                    }
                    "orders" => {
                        let key = triple(&r)?;
                        let entry = integer(&r, 7)?;
                        if key.2 > scale.customers {
                            require(
                                entry > 0 && new_orders.insert(entry),
                                "unique positive New-Order request ID",
                            )?;
                        } else {
                            require(entry == 0, "fixture order entry marker")?;
                        }
                        let d = districts
                            .get_mut(&(key.0, key.1))
                            .ok_or_else(|| Error::fatal("order district absent"))?;
                        d.orders += 1;
                        d.max_order = d.max_order.max(key.2);
                        orders.insert(
                            key,
                            Order {
                                customer: integer(&r, 3)?,
                                carrier: optional(&r, 4)?,
                                lines: integer(&r, 5)?,
                                entry: integer(&r, 7)?,
                                ..Order::default()
                            },
                        );
                    }
                    "new_orders" => {
                        pending.insert(triple(&r)?);
                    }
                    "order_line" => {
                        let key = triple(&r)?;
                        let item = integer(&r, 4)?;
                        let supply = integer(&r, 5)?;
                        let quantity = integer(&r, 6)?;
                        let amount = integer(&r, 7)?;
                        let delivered = optional(&r, 8)?;
                        let o = orders
                            .get_mut(&key)
                            .ok_or_else(|| Error::fatal("orphan order line"))?;
                        o.actual_lines += 1;
                        require(
                            o.carrier.is_some() == delivered.is_some(),
                            "carrier/delivery agreement",
                        )?;
                        require((1..=scale.items).contains(&item), "order line item")?;
                        let stock = stocks
                            .get_mut(&(supply, item))
                            .ok_or_else(|| Error::fatal("order line stock absent"))?;
                        if o.entry > 0 {
                            require(
                                amount == quantity * (100 + item % 9900),
                                "line quantity/price/amount",
                            )?;
                            stock.expected_ytd += quantity;
                            stock.expected_orders += 1;
                            stock.expected_remote += i64::from(supply != key.0);
                        }
                        if delivered.is_some_and(|tick| tick > 0) {
                            o.delivered_amount += amount;
                            o.delivered = true;
                        }
                    }
                    _ => return Err(Error::fatal("unknown validation table")),
                }
            }
        }
    }
    require(
        warehouses.len() as i64 == scale.warehouses,
        "warehouse count",
    )?;
    require(
        districts.len() as i64 == scale.warehouses * scale.districts,
        "district count",
    )?;
    require(
        customers.len() as i64 == scale.warehouses * scale.districts * scale.customers,
        "customer count",
    )?;
    require(
        stocks.len() as i64 == scale.warehouses * scale.items,
        "stock count",
    )?;
    require(item_count == scale.items, "item count")?;
    for (actual, paid) in warehouses.values() {
        require(
            *actual == 300000 * scale.districts + paid,
            "warehouse payment ledger",
        )?;
    }
    for d in districts.values() {
        require(
            d.next == d.max_order + 1 && d.orders == d.max_order,
            "next order/count",
        )?;
        require(d.ytd == 300000 + d.paid, "district payment ledger")?;
    }
    for (key, o) in &orders {
        require(o.lines == o.actual_lines, "order line count")?;
        require(
            pending.contains(key) == o.carrier.is_none(),
            "pending order/carrier",
        )?;
        let c = customers
            .get_mut(&(key.0, key.1, o.customer))
            .ok_or_else(|| Error::fatal("order customer absent"))?;
        if o.delivered {
            c.delivered_amount += o.delivered_amount;
            c.delivered_count += 1;
        }
    }
    require(
        pending.iter().all(|key| orders.contains_key(key)),
        "orphan pending order",
    )?;
    for c in customers.values() {
        require(
            c.ytd == 1000 + c.paid && c.payments == 1 + c.history,
            "customer payment ledger",
        )?;
        require(
            c.balance == -1000 - c.paid + c.delivered_amount && c.deliveries == c.delivered_count,
            "customer balance/delivery ledger",
        )?;
    }
    for stock in stocks.values() {
        require((10..=100).contains(&stock.quantity), "stock bounds")?;
        require(
            stock.ytd == stock.expected_ytd
                && stock.orders == stock.expected_orders
                && stock.remote == stock.expected_remote,
            "stock committed line ledger",
        )?;
        require(
            (stock.quantity - 100 + stock.ytd) % 91 == 0,
            "stock quantity conservation",
        )?;
    }
    if let Some(expected) = expected {
        require(
            payments == expected.payments,
            "committed Payment IDs differ from frozen requests (including warmup)",
        )?;
        require(new_orders == expected.new_orders, "committed New-Order IDs differ from frozen requests (including warmup, excluding expected aborts)")?;
    }
    Ok(hash.finalize().iter().map(|b| format!("{b:02x}")).collect())
}
