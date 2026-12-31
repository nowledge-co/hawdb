// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb::bulk_import::ldbc_snb_interactive_v1_plan;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufRead, BufReader, BufWriter, Write};

const PEOPLE: &str = "person_0_0.csv";
const LINKS: &str = "person_knows_person_0_0.csv";

#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub version: u32,
    pub workload: String,
    pub start: i64,
    pub end: i64,
    pub nodes: u64,
    pub edges: u64,
    pub data_sha256: String,
    pub cases: Vec<Case>,
}
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub name: String,
    pub query: String,
    pub params: BTreeMap<String, i64>,
    pub expected: Vec<Vec<i64>>,
}

fn generate(root: &Path, degree: Option<i64>) -> Result<()> {
    let mut nodes = BufWriter::new(File::create_new(root.join(PEOPLE))?);
    let mut edges = BufWriter::new(File::create_new(root.join(LINKS))?);
    writeln!(nodes, "id|firstName")?;
    writeln!(edges, "Person.id|Person.id|creationDate")?;
    let n = degree.unwrap_or(8);
    for id in 0..=n {
        writeln!(nodes, "{id}|user{id}")?;
    }
    if degree.is_some() {
        for id in 1..=n {
            writeln!(edges, "0|{id}|{}", 1000 + id)?;
        }
    } else {
        for (a, b, t) in [
            (0, 1, 5),
            (2, 0, 9),
            (0, 3, 9),
            (1, 4, 3),
            (2, 4, 1),
            (4, 5, 2),
            (5, 6, 7),
            (3, 7, 1),
        ] {
            writeln!(edges, "{a}|{b}|{t}")?;
        }
    }
    nodes.flush()?;
    edges.flush()?;
    Ok(())
}

// Freeze just the numeric IDs and edge dates. Never read other entity payloads into the store.
fn project(source: &Path, root: &Path) -> Result<()> {
    let plan = ldbc_snb_interactive_v1_plan(source, Default::default())?;
    let mut nodes = BufWriter::new(File::create_new(root.join(PEOPLE))?);
    let mut edges = BufWriter::new(File::create_new(root.join(LINKS))?);
    writeln!(nodes, "id|firstName")?;
    writeln!(edges, "Person.id|Person.id|creationDate")?;
    for node in plan
        .nodes
        .into_iter()
        .filter(|n| n.default_label.as_deref() == Some("Person"))
    {
        let mut lines = BufReader::new(File::open(node.path)?).lines();
        let header = lines.next().ok_or("empty person shard")??;
        if header.split('|').next() != Some("id") {
            return Err("expected id first in Person".into());
        }
        for line in lines {
            let id = line?
                .split('|')
                .next()
                .ok_or("missing id")?
                .parse::<i64>()?;
            writeln!(nodes, "{id}|user{id}")?;
        }
    }
    for edge in plan
        .relationships
        .into_iter()
        .filter(|r| r.default_type.as_deref() == Some("KNOWS"))
    {
        let mut lines = BufReader::new(File::open(edge.path)?).lines();
        if lines.next().ok_or("empty KNOWS shard")?? != "Person.id|Person.id|creationDate" {
            return Err("expected SNB v1 KNOWS header".into());
        }
        for line in lines {
            writeln!(edges, "{}", line?)?;
        }
    }
    nodes.flush()?;
    edges.flush()?;
    Ok(())
}

fn distance(graph: &HashMap<i64, Vec<(i64, i64)>>, start: i64, end: i64) -> Vec<Vec<i64>> {
    let mut seen = HashSet::from([start]);
    let mut queue = VecDeque::from([(start, 0)]);
    while let Some((v, d)) = queue.pop_front() {
        if d == 6 {
            continue;
        }
        for &(w, _) in &graph[&v] {
            if w == end {
                return vec![vec![d + 1]];
            }
            if seen.insert(w) {
                queue.push_back((w, d + 1));
            }
        }
    }
    vec![]
}

pub fn derive(root: &Path, kind: &str, start: i64, end: i64) -> Result<Manifest> {
    let mut hash = Sha256::new();
    let mut graph = HashMap::new();
    for (i, line) in BufReader::new(File::open(root.join(PEOPLE))?)
        .lines()
        .enumerate()
    {
        let line = line?;
        hash.update(line.as_bytes());
        hash.update(b"\n");
        if i == 0 {
            if line != "id|firstName" {
                return Err("bad person header".into());
            }
            continue;
        }
        let id = line
            .split('|')
            .next()
            .ok_or("missing person")?
            .parse::<i64>()?;
        if id < 0 || line != format!("{id}|user{id}") || graph.insert(id, Vec::new()).is_some() {
            return Err("invalid or duplicate person".into());
        }
    }
    if start == end || !graph.contains_key(&start) || !graph.contains_key(&end) {
        return Err("select two distinct person IDs in the dataset".into());
    }
    let mut edges = 0;
    for (i, line) in BufReader::new(File::open(root.join(LINKS))?)
        .lines()
        .enumerate()
    {
        let line = line?;
        hash.update(line.as_bytes());
        hash.update(b"\n");
        if i == 0 {
            if line != "Person.id|Person.id|creationDate" {
                return Err("bad edge header".into());
            }
            continue;
        }
        let [a, b, t]: [i64; 3] = line
            .split('|')
            .map(str::parse)
            .collect::<std::result::Result<Vec<_>, _>>()?
            .try_into()
            .map_err(|_| "expected three integers per KNOWS edge")?;
        if a == b {
            return Err("self friendship".into());
        }
        graph.get_mut(&a).ok_or("missing source")?.push((b, t));
        graph.get_mut(&b).ok_or("missing target")?.push((a, t));
        edges += 1;
    }
    if edges == 0 {
        return Err("empty KNOWS dataset".into());
    }
    let mut cases = Vec::new();
    let mut add = |name: &str, query: &str, extra: Option<(&str, i64)>, expected| {
        let mut params = BTreeMap::from([("start".into(), start)]);
        if let Some((k, v)) = extra {
            params.insert(k.into(), v);
        }
        cases.push(Case {
            name: name.into(),
            query: query.into(),
            params,
            expected,
        });
    };
    let friends = graph.get_mut(&start).unwrap();
    friends.sort_unstable();
    if friends.windows(2).any(|p| p[0].0 == p[1].0) {
        return Err("duplicate friendship at start".into());
    }
    add(
        "degree",
        "MATCH (a:Person {id:$start})-[:KNOWS]-(b:Person) RETURN count(b) AS x",
        None,
        vec![vec![friends.len() as i64]],
    );
    match kind {
        "supernode" => {
            if !(10..=1_000_000).contains(&end)
                || start != 0
                || end != edges as i64
                || friends.len() as u64 != edges
                || graph.len() as u64 != edges + 1
            {
                return Err("invalid star".into());
            }
            for (name, cursor) in [
                ("first_page", 0),
                ("deep_page", end - 10),
                ("empty_page", end),
            ] {
                add(
                    name,
                    "MATCH (a:Person {id:$start})-[:KNOWS]-(b:Person) WHERE b.id > $cursor RETURN b.id AS x ORDER BY x LIMIT 10",
                    Some(("cursor",cursor)),
                    (cursor+1..=end).take(10).map(|id|vec![id]).collect());
            }
        }
        "snb" => {
            friends.sort_unstable_by_key(|&(id, t)| (std::cmp::Reverse(t), id));
            add(
                "is3_top20",
                "MATCH (a:Person {id:$start})-[r:KNOWS]-(b:Person) RETURN b.id AS x, r.creationDate AS y ORDER BY y DESC, x LIMIT 20",
                None,
                friends.iter().take(20).map(|&(id,t)|vec![id,t]).collect());
            add(
                "ic13_depth6",
                "MATCH p = shortestPath((a:Person {id:$start})-[:KNOWS*..6]-(b:Person {id:$end})) RETURN length(p) AS x",
                Some(("end",end)),
                distance(&graph,start,end));
        }
        _ => return Err("unknown workload".into()),
    }
    Ok(Manifest {
        version: 1,
        workload: kind.into(),
        start,
        end,
        nodes: graph.len() as u64,
        edges,
        data_sha256: hash.finalize().iter().map(|b| format!("{b:02x}")).collect(),
        cases,
    })
}

pub fn freeze(root: &Path, kind: &str, args: &[String]) -> Result<()> {
    let (start, end) = match (kind, args) {
        ("snb", []) => (0, 6),
        ("snb", [_, a, b]) => (a.parse()?, b.parse()?),
        ("supernode", [n]) if (10..=1_000_000).contains(&n.parse::<i64>()?) => (0, n.parse()?),
        _ => return Err(HELP.into()),
    };
    fs::create_dir(root)?;
    if kind == "supernode" {
        generate(root, Some(end))?
    } else if args.is_empty() {
        generate(root, None)?
    } else {
        project(Path::new(&args[0]), root)?
    }
    let manifest = derive(root, kind, start, end)?;
    save(&root.join("manifest.json"), &manifest)
}
