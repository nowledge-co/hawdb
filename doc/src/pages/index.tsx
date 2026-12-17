/*
 * Copyright 2026 Nowledge
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import React from 'react';
import Link from '@docusaurus/Link';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import Layout from '@theme/Layout';
import clsx from 'clsx';
import MemphisGraph from '@site/src/components/MemphisGraph';
import styles from './index.module.css';

const PILLARS = [
  {
    tag: 'Graph · Cypher',
    tone: styles.toneSun,
    title: 'Property graph & Cypher',
    body: 'Store connected entities and relationships on one crash-safe graph. Query with parameterized Cypher, variable-length trails, shortest paths, and graph analytics.',
    to: '/develop/graph-cypher/',
    link: 'Explore Cypher & graph',
  },
  {
    tag: 'SQL · PostgreSQL',
    tone: styles.toneLilac,
    title: 'PostgreSQL-dialect SQL',
    body: 'Run relational tables and append-only event logs on the same handle and transaction model — with CTEs, subqueries, exact NUMERIC, timestamps, and indexes.',
    to: '/develop/sql/',
    link: 'Explore SQL support',
  },
  {
    tag: 'Vector · BM25',
    tone: styles.toneCoral,
    title: 'Vector & full-text search',
    body: 'Combine filtered DiskANN and RaBitQ vector retrieval with BM25 lexical search over graph and SQL data — all rebuildable from canonical state.',
    to: '/develop/search-and-vectors/',
    link: 'Explore search projections',
  },
  {
    tag: 'Live views · Sync',
    tone: styles.toneSky,
    title: 'Synchronous materialized views',
    body: "Maintain filtered projections and grouped COUNT, SUM, MIN, and MAX summaries inside the base table's commit — zero refresh jobs, zero async lag, indexed reads.",
    to: '/develop/materialized-views/',
    link: 'Explore live views',
  },
];

const HIGHLIGHTS = [
  {
    title: 'Durable branches for agents',
    body: 'Spin up writable copy-on-write branches sharing sealed parent data. Agents isolate graph, SQL, and schema work without disturbing main.',
    to: '/develop/transactions-and-branches/',
    link: 'Transactions & branches',
  },
  {
    title: 'Shared Cascades-style optimizer',
    body: 'Cypher and SQL plan through one shared memo with plan caching, early predicate pushdown, and EXPLAIN inspection.',
    to: '/architecture/',
    link: 'Architecture & verification',
  },
  {
    title: 'Crash-safe, single-process storage',
    body: 'WAL commits sync on every write by default, backed by compact copy-on-write checkpoints, native backups, and verifiable logical dumps.',
    to: '/operations/storage-and-durability/',
    link: 'Storage & durability',
  },
  {
    title: 'Fail-closed resource budgets',
    body: 'Reads enforce explicit row, payload, and memory budgets under local QoS admission — over-budget requests fail cleanly rather than truncating context.',
    to: '/develop/budgets-and-limits/',
    link: 'Budgets & result limits',
  },
  {
    title: 'SQL full-text & exact math',
    body: 'Add BM25 text_search indexes directly on SQL columns, use exact DECIMAL/NUMERIC arithmetic up to 38 digits, and store keyless tables.',
    to: '/develop/sql-search-indexes/',
    link: 'SQL search indexes',
  },
  {
    title: 'Verified by TLA+ & fuzzing',
    body: 'Executable TLA+ models check storage publication, MVCC, and retrieval invariants alongside continuous SQL and Cypher differential fuzzing.',
    to: '/architecture/',
    link: 'Verification & Shiro',
  },
];

const PIPELINE = [
  {
    stage: 'search_candidate',
    body: 'Lexical or vector hits from the published search projection.',
  },
  {
    stage: 'metadata_filter',
    body: 'Relevance predicates on projection metadata.',
  },
  {
    stage: 'authorized_graph_expand',
    body: 'Neighborhood expansion that rechecks scope on canonical nodes.',
  },
  {
    stage: 'rerank',
    body: 'Max, a weighted sum, or a host-supplied ScoringSpec with decay.',
  },
  {
    stage: 'top_k',
    body: 'Truncate before any output entity is built.',
  },
  {
    stage: 'canonical_hydration',
    body: 'Identity, properties, and graph context from the pinned snapshot.',
  },
];

const DIRECTORY = [
  {
    title: 'About & Compatibility',
    desc: 'Features, PostgreSQL & openCypher compatibility, and scope.',
    to: '/overview/',
  },
  {
    title: 'Quick Start & Import',
    desc: 'Rust, Python, hybrid workloads, and LOAD CSV import.',
    to: '/get-started/',
  },
  {
    title: 'Developer Guide',
    desc: 'SQL sessions, temporal types, search indexes, and budgets.',
    to: '/develop/',
  },
  {
    title: 'Bindings & Integrations',
    desc: 'Rust, Python, Bun, Node.js, Go, Swift, C, MoonBit, AI frameworks.',
    to: '/bindings/',
  },
  {
    title: 'Operations & Upgrades',
    desc: 'Durability policies, logical dumps, compression, and builds.',
    to: '/operations/backup-and-upgrade/',
  },
  {
    title: 'Best Practices & Tuning',
    desc: 'Plan caching, EXPLAIN, profiles, and write durability trade-offs.',
    to: '/best-practices/',
  },
  {
    title: 'Troubleshooting',
    desc: 'Writer leases, format mismatches, budget errors, and diagnostics.',
    to: '/troubleshoot/',
  },
  {
    title: 'Code-Generated Reference',
    desc: 'DatabaseConfig, Cargo features, LogicalType, functions, format.',
    to: '/reference/configuration/',
  },
];

const HERO_CYPHER = `MATCH (h:Hawk)-[:HUNTS]->(p:Prey)
WHERE h.wingspan_cm > 100
RETURN h.name AS hawk, p.name AS prey
ORDER BY h.wingspan_cm DESC`;

const MV_SQL = `CREATE MATERIALIZED VIEW sightings_by_hawk AS
SELECT hawk, COUNT(*) AS sightings
FROM sightings
GROUP BY hawk;

CREATE INDEX idx_sightings_by_hawk
ON sightings_by_hawk (hawk);

-- Base write and view update share one commit:
INSERT INTO sightings (id, hawk, spotted_at)
VALUES (3, 'Aurelia', '2026-10-29');

SELECT hawk, sightings
FROM sightings_by_hawk
ORDER BY hawk;

-- Aurelia | 2
-- Talon   | 1`;

export default function Home(): React.ReactElement {
  const {siteConfig} = useDocusaurusContext();
  const version = String(siteConfig.customFields?.hawdbVersion ?? '');
  const formatVersion = String(
    siteConfig.customFields?.persistentFormatVersion ?? '',
  );
  const repoUrl = String(
    siteConfig.customFields?.repoUrl ?? 'https://github.com/nowledge-co/hawdb',
  );
  const mainSiteUrl = String(
    siteConfig.customFields?.mainSiteUrl ?? 'https://hawdb.ai',
  );

  return (
    <Layout
      title="HawDB Docs — Embedded Graph, SQL, Vector & Materialized Views"
      description="Official documentation for HawDB, an embedded Rust database unifying property graph, PostgreSQL SQL, vector & full-text search, and synchronous materialized views."
    >
      <header className={styles.hero}>
        <div className={styles.container}>
          <div className={styles.heroGrid}>
            <div>
              <p className={styles.eyebrow}>
                Graph · SQL · Vector · Materialized Views · Rust
              </p>
              <h1 className={styles.title}>
                The context layer,
                <br />
                <em className={styles.titleHighlight}>inside your process.</em>
              </h1>
              <p className={styles.lead}>
                HawDB unifies property graph, PostgreSQL SQL, vector &amp;
                full-text search, and synchronous materialized views in one
                embedded Rust database. Connect entities, documents, and events
                on a shared snapshot — no separate server, no sync jobs.
              </p>
              <div className={styles.actions}>
                <Link className={styles.btnPrimary} to="/get-started/">
                  Get Started
                </Link>
                <a
                  className={styles.btnSecondary}
                  href={`${mainSiteUrl}/playground/`}
                >
                  Run in your browser
                </a>
                <a
                  className={styles.btnGhost}
                  href={repoUrl}
                  target="_blank"
                  rel="noreferrer"
                >
                  View on GitHub
                </a>
              </div>
              <p className={styles.metaLine}>
                <a
                  href={`${repoUrl}/releases/tag/v${version}`}
                  target="_blank"
                  rel="noreferrer"
                >
                  HawDB {version}
                </a>{' '}
                · Format v{formatVersion} · Apache-2.0 · Single-process embedded
                Rust engine.
              </p>
            </div>
            <MemphisGraph />
          </div>

          <div className={clsx(styles.codeWindow, styles.heroCode)}>
            <div className={styles.codeTitlebar}>
              <span className={styles.dotCoral} />
              <span className={styles.dotSun} />
              <span className={styles.dotMint} />
              <span style={{marginLeft: '0.35rem'}}>cypher</span>
            </div>
            <pre>
              <code>{HERO_CYPHER}</code>
            </pre>
          </div>
        </div>
      </header>

      <main>
        <section className={clsx(styles.band, styles.bandMint)}>
          <div className={styles.container}>
            <p className={styles.kicker}>Four core workloads</p>
            <h2 className={styles.sectionTitle}>
              Graph, SQL, vector search, and materialized views — side by side
            </h2>
            <p className={styles.sectionLead}>
              One embedded engine and one commit boundary, instead of stitching
              together a graph store, a SQL database, a vector index, and a
              summary worker.
            </p>
            <div className={styles.pillarGrid}>
              {PILLARS.map((pillar) => (
                <article
                  key={pillar.to}
                  className={clsx(styles.pillarCard, pillar.tone)}
                >
                  <span className={styles.pillarTag}>{pillar.tag}</span>
                  <h3 className={styles.cardTitle}>{pillar.title}</h3>
                  <p className={styles.cardBody}>{pillar.body}</p>
                  <Link className={styles.cardLink} to={pillar.to}>
                    {pillar.link} →
                  </Link>
                </article>
              ))}
            </div>
          </div>
        </section>

        <section className={clsx(styles.band, styles.bandLilac)}>
          <div className={clsx(styles.container, styles.splitGrid)}>
            <div>
              <p className={styles.kicker}>Synchronous materialized views</p>
              <h2 className={styles.sectionTitle}>
                Write the fact.
                <br />
                Read the updated summary.
              </h2>
              <p className={styles.sectionLead}>
                Materialized views update synchronously inside the base
                table&apos;s transaction. Inserts, updates, upserts, and deletes
                keep summaries current before commit returns — no refresh job,
                no stale cache, and full rollback safety.
              </p>
              <p className={styles.sectionLead} style={{fontSize: '0.92rem'}}>
                Supports filtered projections, grouped or ungrouped{' '}
                <code>COUNT</code>, <code>SUM</code>, <code>MIN</code>, and{' '}
                <code>MAX</code> aggregates, plus secondary or unique indexes
                directly on view columns.
              </p>
              <div className={styles.inlineLinks}>
                <a
                  className={styles.cardLink}
                  style={{marginTop: 0}}
                  href={`${mainSiteUrl}/playground/#q=${encodeURIComponent(
                    'SELECT hawk, sightings FROM sightings_by_hawk ORDER BY hawk',
                  )}`}
                >
                  Query a live view in the playground →
                </a>
                <Link
                  className={styles.cardLink}
                  style={{marginTop: 0, color: 'var(--haw-ink)'}}
                  to="/develop/materialized-views/"
                >
                  Read the view guide →
                </Link>
              </div>
            </div>
            <div className={styles.codeWindow}>
              <div className={styles.codeTitlebar}>
                <span>sql · transactional materialized views</span>
              </div>
              <pre>
                <code>{MV_SQL}</code>
              </pre>
            </div>
          </div>
        </section>

        <section className={styles.band}>
          <div className={styles.container}>
            <h2 className={styles.sectionTitle}>
              Built for agents and embedded apps
            </h2>
            <p className={styles.sectionLead}>
              Copy-on-write branching, bounded execution, and formal
              verification under the same engine.
            </p>
            <div className={styles.cardGridThree}>
              {HIGHLIGHTS.map((item, idx) => (
                <article key={item.title} className={styles.capabilityCard}>
                  <span className={styles.marker} aria-hidden="true">
                    {String(idx + 1).padStart(2, '0')}
                  </span>
                  <h3 className={styles.cardTitle}>{item.title}</h3>
                  <p className={styles.cardBody} style={{marginTop: '0.45rem'}}>
                    {item.body}
                  </p>
                  <Link className={styles.cardLink} to={item.to}>
                    {item.link} →
                  </Link>
                </article>
              ))}
            </div>
          </div>
        </section>

        <section className={clsx(styles.band, styles.bandMint)}>
          <div className={styles.container}>
            <h2 className={styles.sectionTitle}>Context, in one pipeline</h2>
            <p className={styles.sectionLead}>
              <code>retrieve_knowledge</code> runs one fixed pipeline against a
              pinned snapshot — filtering search hits, expanding the authorized
              graph, reranking, and hydrating bounded context without partial
              results.
            </p>
            <ol className={styles.pipelineList}>
              {PIPELINE.map((step, idx) => (
                <li key={step.stage} className={styles.pipelineCard}>
                  <p className={styles.pipelineNumber}>
                    {String(idx + 1).padStart(2, '0')}
                  </p>
                  <p className={styles.pipelineStage}>{step.stage}</p>
                  <p className={styles.cardBody}>{step.body}</p>
                </li>
              ))}
            </ol>
            <div className={styles.inlineLinks}>
              <Link className={styles.cardLink} to="/develop/retrieval-pipeline/">
                Read the retrieval pipeline guide →
              </Link>
            </div>
          </div>
        </section>

        <section className={clsx(styles.band, styles.bandSun)}>
          <div className={styles.container}>
            <p className={styles.kicker} style={{background: 'var(--haw-surface)'}}>
              Browse documentation
            </p>
            <h2 className={styles.sectionTitle}>Explore by topic</h2>
            <div className={styles.directoryGrid}>
              {DIRECTORY.map((item) => (
                <Link
                  key={item.to}
                  to={item.to}
                  className={styles.directoryCard}
                >
                  <strong>{item.title} →</strong>
                  <span>{item.desc}</span>
                </Link>
              ))}
            </div>

            <div className={styles.aiRow}>
              <p>
                <strong>Reading with an AI agent?</strong> Every page is also
                served as clean Markdown. Fetch <code>/llms.txt</code> for the
                structured index or <code>/llms-full.txt</code> for the complete
                documentation bundle.
              </p>
              <div className={styles.actions} style={{marginTop: 0}}>
                <a className={styles.btnGhost} href="/llms.txt">
                  llms.txt
                </a>
                <a className={styles.btnGhost} href="/llms-full.txt">
                  llms-full.txt
                </a>
              </div>
            </div>
          </div>
        </section>
      </main>
    </Layout>
  );
}
