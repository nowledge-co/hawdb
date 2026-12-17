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
 * lifecycle-oriented TOC structure and adapted for an embedded database.
 */
const sidebars: SidebarsConfig = {
  docsSidebar: [
    {
      type: 'category',
      label: 'About HawDB',
      collapsed: false,
      items: ['overview/index', 'overview/scope-and-limits'],
    },
    {
      type: 'category',
      label: 'Get Started',
      collapsed: false,
      items: ['get-started/index'],
    },
    {
      type: 'category',
      label: 'Develop',
      collapsed: false,
      items: [
        'develop/graph-cypher',
        'develop/sql',
        'develop/search-and-vectors',
        'develop/materialized-views',
        'develop/retrieval-pipeline',
        'develop/transactions-and-branches',
      ],
    },
    {
      type: 'category',
      label: 'Bindings & Integrations',
      items: ['bindings/index', 'integrations/index'],
    },
    {
      type: 'category',
      label: 'Operations & Storage',
      items: ['operations/storage-and-durability', 'operations/build-and-runtime'],
    },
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
