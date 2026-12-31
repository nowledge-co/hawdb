// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use crate::backend::{integer, one, Cell, Error, Result, Session};
use crate::workload::{CommitInventory, Outcome, Request, Scale, Workload};

pub struct Tpcc;
// Monetary amounts are exact integer cents; tax/discount are basis points.
const TABLES: &[(&str,&str,&str)] = &[
 ("warehouse","w_id BIGINT PRIMARY KEY, w_tax BIGINT, w_ytd BIGINT","w_id"),
 ("district","d_w_id BIGINT, d_id BIGINT, d_tax BIGINT, d_ytd BIGINT, d_next_o_id BIGINT, PRIMARY KEY(d_w_id,d_id)","d_w_id,d_id"),
 ("customer","c_w_id BIGINT, c_d_id BIGINT, c_id BIGINT, c_first TEXT, c_last TEXT, c_credit TEXT, c_discount BIGINT, c_balance BIGINT, c_ytd_payment BIGINT, c_payment_cnt BIGINT, c_delivery_cnt BIGINT, c_data TEXT, PRIMARY KEY(c_w_id,c_d_id,c_id)","c_w_id,c_d_id,c_id"),
 ("history","h_id BIGINT PRIMARY KEY, h_c_w_id BIGINT, h_c_d_id BIGINT, h_c_id BIGINT, h_w_id BIGINT, h_d_id BIGINT, h_amount BIGINT","h_id"),
 ("item","i_id BIGINT PRIMARY KEY, i_price BIGINT, i_data TEXT","i_id"),
 ("stock","s_w_id BIGINT, s_i_id BIGINT, s_quantity BIGINT, s_ytd BIGINT, s_order_cnt BIGINT, s_remote_cnt BIGINT, s_data TEXT, PRIMARY KEY(s_w_id,s_i_id)","s_w_id,s_i_id"),
 ("orders","o_w_id BIGINT, o_d_id BIGINT, o_id BIGINT, o_c_id BIGINT, o_carrier_id BIGINT, o_ol_cnt BIGINT, o_all_local BIGINT, o_entry_d BIGINT, PRIMARY KEY(o_w_id,o_d_id,o_id)","o_w_id,o_d_id,o_id"),
 ("new_orders","no_w_id BIGINT, no_d_id BIGINT, no_o_id BIGINT, PRIMARY KEY(no_w_id,no_d_id,no_o_id)","no_w_id,no_d_id,no_o_id"),
 ("order_line","ol_w_id BIGINT, ol_d_id BIGINT, ol_o_id BIGINT, ol_number BIGINT, ol_i_id BIGINT, ol_supply_w_id BIGINT, ol_quantity BIGINT, ol_amount BIGINT, ol_delivery_d BIGINT, PRIMARY KEY(ol_w_id,ol_d_id,ol_o_id,ol_number)","ol_w_id,ol_d_id,ol_o_id,ol_number"),
];
fn ints(values: &[i64]) -> Vec<Cell> {
    values.iter().copied().map(Cell::Int).collect()
}
fn insert(s: &mut dyn Session, table: &str, values: &[Cell]) -> Result<()> {
    let placeholders = (1..=values.len())
        .map(|i| format!("${i}"))
        .collect::<Vec<_>>()
        .join(",");
    s.query(
        &format!("INSERT INTO tpcc_{table} VALUES ({placeholders})"),
        values,
    )?;
    Ok(())
}
fn q(s: &mut dyn Session, sql: &str, values: &[i64]) -> Result<Vec<Vec<Cell>>> {
    s.query(sql, &ints(values))
}
fn row(s: &mut dyn Session, sql: &str, values: &[i64]) -> Result<Vec<Cell>> {
    one(s, sql, &ints(values))
}
fn customer(s: &mut dyn Session, w: i64, d: i64, c: i64, by_name: bool) -> Result<i64> {
    if !by_name {
        return Ok(c);
    }
    let matches=s.query("SELECT c_id FROM tpcc_customer WHERE c_w_id=$1 AND c_d_id=$2 AND c_last=$3 ORDER BY c_first,c_id",&[w.into(),d.into(),format!("LAST{}",(c-1)%10).as_str().into()])?;
    if matches.is_empty() {
        return Err(Error::fatal("missing customer surname"));
    }
    integer(&matches[(matches.len() - 1) / 2], 0)
}
impl Workload for Tpcc {
    fn name(&self) -> &'static str {
        "tpcc"
    }
    fn load(&self, s: &mut dyn Session, scale: &Scale) -> Result<()> {
        for (name, ddl, _) in TABLES {
            s.query(&format!("CREATE TABLE tpcc_{name} ({ddl})"), &[])?;
        }
        s.query(
            "CREATE INDEX tpcc_customer_name ON tpcc_customer(c_w_id,c_d_id,c_last,c_first)",
            &[],
        )?;
        s.query(
            "CREATE INDEX tpcc_order_customer ON tpcc_orders(o_w_id,o_d_id,o_c_id,o_id)",
            &[],
        )?;
        // Bounded load transactions, outside all measurement windows.
        s.begin(false)?;
        for i in 1..=scale.items {
            insert(
                s,
                "item",
                &[i.into(), (100 + i % 9900).into(), "original".into()],
            )?;
            if i % 500 == 0 {
                s.commit()?;
                s.begin(false)?;
            }
        }
        s.commit()?;
        for w in 1..=scale.warehouses {
            s.begin(false)?;
            insert(s, "warehouse", &ints(&[w, 1000, 300000 * scale.districts]))?;
            s.commit()?;
            for i in 1..=scale.items {
                if (i - 1) % 500 == 0 {
                    s.begin(false)?;
                }
                insert(
                    s,
                    "stock",
                    &[
                        w.into(),
                        i.into(),
                        100.into(),
                        0.into(),
                        0.into(),
                        0.into(),
                        "original".into(),
                    ],
                )?;
                if i % 500 == 0 || i == scale.items {
                    s.commit()?;
                }
            }
            for d in 1..=scale.districts {
                s.begin(false)?;
                insert(
                    s,
                    "district",
                    &ints(&[w, d, 1000, 300000, scale.customers + 1]),
                )?;
                s.commit()?;
                for c in 1..=scale.customers {
                    s.begin(false)?;
                    insert(
                        s,
                        "customer",
                        &[
                            w.into(),
                            d.into(),
                            c.into(),
                            format!("FIRST{c:04}").as_str().into(),
                            format!("LAST{}", (c - 1) % 10).as_str().into(),
                            if c % 10 == 0 { "BC" } else { "GC" }.into(),
                            500.into(),
                            (-1000).into(),
                            1000.into(),
                            1.into(),
                            0.into(),
                            "".into(),
                        ],
                    )?;
                    let delivered = c <= scale.customers * 7 / 10;
                    insert(
                        s,
                        "orders",
                        &[
                            w.into(),
                            d.into(),
                            c.into(),
                            c.into(),
                            if delivered { Cell::Int(1) } else { Cell::Null },
                            10.into(),
                            1.into(),
                            0.into(),
                        ],
                    )?;
                    if !delivered {
                        insert(s, "new_orders", &ints(&[w, d, c]))?;
                    }
                    for n in 1..=10 {
                        insert(
                            s,
                            "order_line",
                            &[
                                w.into(),
                                d.into(),
                                c.into(),
                                n.into(),
                                ((c + n) % scale.items + 1).into(),
                                w.into(),
                                5.into(),
                                if delivered { 0 } else { 1000 }.into(),
                                if delivered { Cell::Int(0) } else { Cell::Null },
                            ],
                        )?;
                    }
                    s.commit()?;
                }
            }
        }
        Ok(())
    }
    fn execute(&self, s: &mut dyn Session, r: &Request, id: i64, scale: &Scale) -> Result<Outcome> {
        let output = match r {
            Request::NewOrder {
                warehouse: w,
                district: d,
                customer: c,
                lines,
            } => {
                let taxes = row(s, "SELECT w_tax FROM tpcc_warehouse WHERE w_id=$1", &[*w])?;
                let district = row(
                    s,
                    "SELECT d_next_o_id,d_tax FROM tpcc_district WHERE d_w_id=$1 AND d_id=$2",
                    &[*w, *d],
                )?;
                let discount=row(s,"SELECT c_discount FROM tpcc_customer WHERE c_w_id=$1 AND c_d_id=$2 AND c_id=$3",&[*w,*d,*c])?;
                let order = integer(&district, 0)?;
                q(s,"UPDATE tpcc_district SET d_next_o_id=d_next_o_id+1 WHERE d_w_id=$1 AND d_id=$2",&[*w,*d])?;
                insert(
                    s,
                    "orders",
                    &[*w, *d, order, *c]
                        .into_iter()
                        .map(Cell::Int)
                        .chain([
                            Cell::Null,
                            (lines.len() as i64).into(),
                            i64::from(lines.iter().all(|l| l.warehouse == *w)).into(),
                            id.into(),
                        ])
                        .collect::<Vec<_>>(),
                )?;
                insert(s, "new_orders", &ints(&[*w, *d, order]))?;
                let mut total = 0;
                for (n, line) in lines.iter().enumerate() {
                    let item = q(
                        s,
                        "SELECT i_price FROM tpcc_item WHERE i_id=$1",
                        &[line.item],
                    )?;
                    let sentinel = n + 1 == lines.len() && line.item == scale.items + 1;
                    if item.is_empty() {
                        if sentinel {
                            return Ok(Outcome::ExpectedRollback);
                        }
                        return Err(Error::fatal(format!(
                            "missing valid New-Order item {} at line {}",
                            line.item,
                            n + 1
                        )));
                    }
                    if sentinel {
                        return Err(Error::fatal("invalid final sentinel unexpectedly present"));
                    }
                    let stock = row(
                        s,
                        "SELECT s_quantity FROM tpcc_stock WHERE s_w_id=$1 AND s_i_id=$2",
                        &[line.warehouse, line.item],
                    )?;
                    let quantity = integer(&stock, 0)?;
                    let new_quantity = if quantity >= line.quantity + 10 {
                        quantity - line.quantity
                    } else {
                        quantity - line.quantity + 91
                    };
                    q(s,"UPDATE tpcc_stock SET s_quantity=$3,s_ytd=s_ytd+$4,s_order_cnt=s_order_cnt+1,s_remote_cnt=s_remote_cnt+$5 WHERE s_w_id=$1 AND s_i_id=$2",&[line.warehouse,line.item,new_quantity,line.quantity,i64::from(line.warehouse!=*w)])?;
                    let amount = line.quantity * integer(&item[0], 0)?;
                    insert(
                        s,
                        "order_line",
                        &ints(&[
                            *w,
                            *d,
                            order,
                            n as i64 + 1,
                            line.item,
                            line.warehouse,
                            line.quantity,
                            amount,
                        ])
                        .into_iter()
                        .chain([Cell::Null])
                        .collect::<Vec<_>>(),
                    )?;
                    total += amount;
                }
                vec![
                    order.into(),
                    (total
                        * (10000 + integer(&taxes, 0)? + integer(&district, 1)?)
                        * (10000 - integer(&discount, 0)?)
                        / 100000000)
                        .into(),
                ]
            }
            Request::Payment {
                warehouse: w,
                district: d,
                customer_warehouse: cw,
                customer_district: cd,
                customer: c,
                by_name,
                amount,
            } => {
                let c = customer(s, *cw, *cd, *c, *by_name)?;
                q(
                    s,
                    "UPDATE tpcc_warehouse SET w_ytd=w_ytd+$2 WHERE w_id=$1",
                    &[*w, *amount],
                )?;
                q(
                    s,
                    "UPDATE tpcc_district SET d_ytd=d_ytd+$3 WHERE d_w_id=$1 AND d_id=$2",
                    &[*w, *d, *amount],
                )?;
                q(s,"UPDATE tpcc_customer SET c_balance=c_balance-$4,c_ytd_payment=c_ytd_payment+$4,c_payment_cnt=c_payment_cnt+1 WHERE c_w_id=$1 AND c_d_id=$2 AND c_id=$3",&[*cw,*cd,c,*amount])?;
                let customer=row(s,"SELECT c_credit,c_data FROM tpcc_customer WHERE c_w_id=$1 AND c_d_id=$2 AND c_id=$3",&[*cw,*cd,c])?;
                if customer[0] == Cell::Text("BC".into()) {
                    let Cell::Text(old) = &customer[1] else {
                        return Err(Error::fatal("invalid customer data"));
                    };
                    let data = format!("{c} {cd} {cw} {d} {w} {amount}|{old}")
                        .chars()
                        .take(500)
                        .collect::<String>();
                    s.query("UPDATE tpcc_customer SET c_data=$4 WHERE c_w_id=$1 AND c_d_id=$2 AND c_id=$3",&[*cw,*cd,c].into_iter().map(Cell::Int).chain([Cell::Text(data)]).collect::<Vec<_>>())?;
                }
                insert(s, "history", &ints(&[id, *cw, *cd, c, *w, *d, *amount]))?;
                row(
                    s,
                    "SELECT c_balance FROM tpcc_customer WHERE c_w_id=$1 AND c_d_id=$2 AND c_id=$3",
                    &[*cw, *cd, c],
                )?
            }
            Request::OrderStatus {
                warehouse: w,
                district: d,
                customer: c,
                by_name,
            } => {
                let c = customer(s, *w, *d, *c, *by_name)?;
                let mut output = row(
                    s,
                    "SELECT c_balance FROM tpcc_customer WHERE c_w_id=$1 AND c_d_id=$2 AND c_id=$3",
                    &[*w, *d, c],
                )?;
                let order=row(s,"SELECT o_id,o_carrier_id FROM tpcc_orders WHERE o_w_id=$1 AND o_d_id=$2 AND o_c_id=$3 ORDER BY o_id DESC LIMIT 1",&[*w,*d,c])?;
                output.extend(order.clone());
                for line in q(s,"SELECT ol_i_id,ol_supply_w_id,ol_quantity,ol_amount,ol_delivery_d FROM tpcc_order_line WHERE ol_w_id=$1 AND ol_d_id=$2 AND ol_o_id=$3 ORDER BY ol_number",&[*w,*d,integer(&order,0)?])? {output.extend(line);}
                output
            }
            Request::Delivery {
                warehouse: w,
                carrier,
            } => {
                let districts = q(
                    s,
                    "SELECT d_id FROM tpcc_district WHERE d_w_id=$1 ORDER BY d_id",
                    &[*w],
                )?;
                let mut delivered = 0;
                for district in districts {
                    let d = integer(&district, 0)?;
                    let orders=q(s,"SELECT no_o_id FROM tpcc_new_orders WHERE no_w_id=$1 AND no_d_id=$2 ORDER BY no_o_id LIMIT 1",&[*w,d])?;
                    if orders.is_empty() {
                        continue;
                    }
                    let o = integer(&orders[0], 0)?;
                    let c=integer(&row(s,"SELECT o_c_id FROM tpcc_orders WHERE o_w_id=$1 AND o_d_id=$2 AND o_id=$3",&[*w,d,o])?,0)?;
                    let amounts=q(s,"SELECT ol_amount FROM tpcc_order_line WHERE ol_w_id=$1 AND ol_d_id=$2 AND ol_o_id=$3 ORDER BY ol_number LIMIT 16", &[*w,d,o])?;
                    if amounts.len() > 15 {
                        return Err(Error::fatal("delivery line budget exceeded"));
                    }
                    let amount = amounts
                        .iter()
                        .try_fold(0i64, |sum, r| Ok::<_, Error>(sum + integer(r, 0)?))?;
                    q(s,"DELETE FROM tpcc_new_orders WHERE no_w_id=$1 AND no_d_id=$2 AND no_o_id=$3",&[*w,d,o])?;
                    q(s,"UPDATE tpcc_orders SET o_carrier_id=$4 WHERE o_w_id=$1 AND o_d_id=$2 AND o_id=$3",&[*w,d,o,*carrier])?;
                    q(s,"UPDATE tpcc_order_line SET ol_delivery_d=$4 WHERE ol_w_id=$1 AND ol_d_id=$2 AND ol_o_id=$3",&[*w,d,o,id])?;
                    q(s,"UPDATE tpcc_customer SET c_balance=c_balance+$4,c_delivery_cnt=c_delivery_cnt+1 WHERE c_w_id=$1 AND c_d_id=$2 AND c_id=$3",&[*w,d,c,amount])?;
                    delivered += 1;
                }
                vec![delivered.into()]
            }
            Request::StockLevel {
                warehouse: w,
                district: d,
                threshold,
            } => {
                let next = integer(
                    &row(
                        s,
                        "SELECT d_next_o_id FROM tpcc_district WHERE d_w_id=$1 AND d_id=$2",
                        &[*w, *d],
                    )?,
                    0,
                )?;
                let rows=q(s,"SELECT ol_i_id FROM tpcc_order_line JOIN tpcc_stock ON s_w_id=ol_w_id AND s_i_id=ol_i_id WHERE ol_w_id=$1 AND ol_d_id=$2 AND ol_o_id>=$3 AND ol_o_id<$4 AND s_quantity<$5 ORDER BY ol_o_id,ol_number LIMIT 301", &[*w,*d,next-20,next,*threshold])?;
                if rows.len() > 300 {
                    return Err(Error::fatal("stock-level line budget exceeded"));
                }
                let items = rows
                    .iter()
                    .map(|r| integer(r, 0))
                    .collect::<Result<std::collections::BTreeSet<_>>>()?;
                vec![(items.len() as i64).into()]
            }
        };
        Ok(Outcome::Committed(output))
    }
    fn validate(
        &self,
        s: &mut dyn Session,
        scale: &Scale,
        expected: Option<&CommitInventory>,
    ) -> Result<String> {
        super::tpcc_validate::validate(s, scale, TABLES, expected)
    }
}
