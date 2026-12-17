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

import type {SidebarsConfig} from '@docusaurus/plugin-content-docs';

/**
 * Single source of truth for documentation navigation, modeled on pingcap/docs
 * lifecycle-oriented TOC structure (TOC.md / TOC-develop.md / TOC-best-practices.md)
 * and adapted for a single-process embedded database.
 */
const sidebars: SidebarsConfig = {
  docsSidebar: [
    {
      type: 'category',
      label: 'About HawDB',
      collapsed: false,
      items: [
        'overview/index',
        'overview/features',
        'overview/compatibility',
        'overview/scope-and-limits',
        'overview/releases',
      ],
    },
    {
      type: 'category',
      label: 'Get Started',
      collapsed: false,
      items: [
        'get-started/index',
        'get-started/explore-workloads',
        'get-started/import-data',
      ],
    },
    {
      type: 'category',
      label: 'Develop',
      collapsed: false,
      items: [
        'develop/index',
        {
          type: 'category',
          label: 'Graph & Cypher',
          items: ['develop/graph-cypher', 'develop/cypher-temporal'],
        },
        {
          type: 'category',
          label: 'SQL & Views',
          items: [
            'develop/sql',
            'develop/sql-sessions',
            'develop/sql-search-indexes',
            'develop/materialized-views',
          ],
        },
        {
          type: 'category',
          label: 'Search & Retrieval',
          items: ['develop/search-and-vectors', 'develop/retrieval-pipeline'],
        },
        'develop/transactions-and-branches',
        'develop/budgets-and-limits',
      ],
    },
    {
      type: 'category',
      label: 'Bindings & Integrations',
      items: ['bindings/index', 'integrations/index'],
    },
    {
      type: 'category',
      label: 'Operations & Maintain',
      items: [
        'operations/storage-and-durability',
        'operations/backup-and-upgrade',
        'operations/build-and-runtime',
      ],
    },
    'best-practices/index',
    'troubleshoot/index',
    {
      type: 'category',
      label: 'Reference',
      items: [
        'reference/configuration',
        'reference/feature-flags',
        'reference/data-types',
        'reference/functions',
        'reference/storage-format',
        'reference/query-limits',
      ],
    },
    {
      type: 'category',
      label: 'Architecture & Verification',
      items: ['architecture/index'],
    },
    'faq',
    'glossary',
  ],
};

export default sidebars;
