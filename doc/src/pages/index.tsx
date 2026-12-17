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
import styles from './index.module.css';

interface GuideCard {
  tag: string;
  title: string;
  description: string;
  to: string;
  tone: string;
}

const PILLARS: GuideCard[] = [
  {
    tag: 'Start',
    title: 'Quick Start',
    description:
      'Open a database in Rust or Python, run parameterized Cypher and SQL, and configure host-provided compression.',
    to: '/get-started/',
    tone: styles.toneSun,
  },
  {
    tag: 'Graph',
    title: 'Property Graph & Cypher',
    description:
      'Parameterized Cypher clauses, variable-length trails, bounded shortest paths, and rebuildable graph analytics.',
    to: '/develop/graph-cypher/',
    tone: styles.toneLilac,
  },
  {
    tag: 'Relational',
    title: 'PostgreSQL-Dialect SQL',
    description:
      'Tables, keyless tables, strict-append event logs, CTEs, exact DECIMAL/NUMERIC, and synchronous materialized views.',
    to: '/develop/sql/',
    tone: styles.toneSky,
  },
  {
    tag: 'Retrieval',
    title: 'Search, Vectors & Pipeline',
    description:
      'BM25 lexical search, Filtered DiskANN & RaBitQ vector retrieval, and the 6-stage retrieve_knowledge pipeline.',
    to: '/develop/retrieval-pipeline/',
    tone: styles.toneMint,
  },
  {
    tag: 'Agents',
    title: 'Transactions & Branches',
    description:
      'MVCC snapshot isolation and durable copy-on-write branches that isolate agent work without copying parent data.',
    to: '/develop/transactions-and-branches/',
    tone: styles.toneCoral,
  },
  {
    tag: 'Reference',
    title: 'Code-Generated Reference',
    description:
      'DatabaseConfig fields, Cargo feature flags, LogicalType variants, scalar functions, and persistent format constants.',
    to: '/reference/configuration/',
    tone: styles.toneSun,
  },
];

const ECOSYSTEM: GuideCard[] = [
  {
    tag: 'SDKs',
    title: 'Language Bindings',
    description:
      'Rust, Python (+SQLAlchemy), Bun, Node.js/Electron, Go, Swift/iOS, C/C++, MoonBit, and experimental WebAssembly.',
    to: '/bindings/',
    tone: styles.toneSky,
  },
  {
    tag: 'Frameworks',
    title: 'AI Integrations',
    description:
      'Use HawDB with LlamaIndex, LangChain, RAGFlow, and Dify as an embedded graph and hybrid context store.',
    to: '/integrations/',
    tone: styles.toneMint,
  },
  {
    tag: 'Operations',
    title: 'Storage & Durability',
    description:
      'WAL policies (SyncOnEveryWrite vs SyncOnCheckpoint), checkpoints, QoS budgets, and logical dumps for upgrades.',
    to: '/operations/storage-and-durability/',
    tone: styles.toneLilac,
  },
  {
    tag: 'Internals',
    title: 'Architecture & Verification',
    description:
      'Shared Cascades-style optimizer, crate boundaries, TLA+ models, and Shiro multi-oracle differential fuzzing.',
    to: '/architecture/',
    tone: styles.toneCoral,
  },
];

export default function Home(): React.ReactElement {
  const {siteConfig} = useDocusaurusContext();
  const version = String(siteConfig.customFields?.hawdbVersion ?? '');
  const formatVersion = String(
    siteConfig.customFields?.persistentFormatVersion ?? '',
  );

  return (
    <Layout
      title="HawDB Documentation"
      description={siteConfig.tagline}
    >
      <header className={styles.hero}>
        <div className={styles.heroInner}>
          <span className={styles.eyebrow}>
            HawDB v{version} · Format v{formatVersion} · Apache-2.0
          </span>
          <h1 className={styles.title}>
            Embedded context layer for{' '}
            <span className={styles.titleAccent}>AI agents</span>
          </h1>
          <p className={styles.lead}>
            HawDB is a single-process embedded Rust database that unifies
            property graph (Cypher), PostgreSQL-dialect SQL, vector and BM25
            full-text search, synchronous materialized views, and durable
            copy-on-write branches on one canonical snapshot and transaction
            boundary.
          </p>
          <div className={styles.actions}>
            <Link className={styles.btnPrimary} to="/get-started/">
              Get Started
            </Link>
            <Link className={styles.btnSecondary} to="/overview/">
              What is HawDB?
            </Link>
            <Link className={styles.btnSecondary} to="/reference/configuration/">
              API &amp; Config Reference
            </Link>
          </div>
        </div>
      </header>

      <main>
        <section className={styles.section}>
          <h2 className={styles.sectionHeading}>Core guides</h2>
          <div className={styles.grid}>
            {PILLARS.map((card) => (
              <Link
                key={card.to}
                to={card.to}
                className={clsx(styles.card, card.tone)}
              >
                <span className={styles.cardTag}>{card.tag}</span>
                <h3 className={styles.cardTitle}>{card.title}</h3>
                <p className={styles.cardBody}>{card.description}</p>
              </Link>
            ))}
          </div>
        </section>

        <section className={styles.section}>
          <h2 className={styles.sectionHeading}>Ecosystem &amp; operations</h2>
          <div className={styles.grid}>
            {ECOSYSTEM.map((card) => (
              <Link
                key={card.to}
                to={card.to}
                className={clsx(styles.card, card.tone)}
              >
                <span className={styles.cardTag}>{card.tag}</span>
                <h3 className={styles.cardTitle}>{card.title}</h3>
                <p className={styles.cardBody}>{card.description}</p>
              </Link>
            ))}
          </div>
        </section>

        <section className={styles.section}>
          <div className={styles.aiBanner}>
            <div>
              <h2 className={styles.sectionHeading} style={{marginBottom: '0.35rem'}}>
                Reading with an AI agent?
              </h2>
              <p>
                Every documentation page is also published as clean Markdown. Use{' '}
                <code>/llms.txt</code> for the index or <code>/llms-full.txt</code>{' '}
                for the full documentation bundle.
              </p>
            </div>
            <div className={styles.actions} style={{marginTop: 0}}>
              <a className={styles.btnSecondary} href="/llms.txt">
                llms.txt
              </a>
              <a className={styles.btnSecondary} href="/llms-full.txt">
                llms-full.txt
              </a>
            </div>
          </div>
        </section>
      </main>
    </Layout>
  );
}
