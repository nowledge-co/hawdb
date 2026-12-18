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

import {themes as prismThemes} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';
import meta from './src/data/generated-meta.json';

const SITE_URL = 'https://docs.hawdb.ai';
const MAIN_SITE_URL = 'https://hawdb.ai';
const REPO_URL = meta.repository;
const SOCIAL_IMAGE = `${SITE_URL}/img/social-card.png`;
const SOCIAL_IMAGE_ALT =
  'HawDB: an embedded Rust database for graph, SQL, vector & full-text search, and synchronous materialized views.';

const baseStructuredData = {
  '@context': 'https://schema.org',
  '@graph': [
    {
      '@type': 'Organization',
      '@id': `${MAIN_SITE_URL}/#organization`,
      name: 'Nowledge',
      url: 'https://github.com/nowledge-co',
    },
    {
      '@type': 'WebSite',
      '@id': `${SITE_URL}/#website`,
      name: 'HawDB Documentation',
      url: `${SITE_URL}/`,
      inLanguage: 'en',
      publisher: {'@id': `${MAIN_SITE_URL}/#organization`},
      about: {'@id': `${MAIN_SITE_URL}/#software`},
    },
    {
      '@type': ['SoftwareApplication', 'SoftwareSourceCode'],
      '@id': `${MAIN_SITE_URL}/#software`,
      name: 'HawDB',
      alternateName: ['hawdb', 'HawDB Embedded Database'],
      url: `${MAIN_SITE_URL}/`,
      description:
        'An open-source (Apache-2.0), single-process embedded Rust database unifying property graph (Cypher), PostgreSQL-dialect SQL, vector & BM25 full-text search, and synchronous materialized views.',
      applicationCategory: 'DeveloperApplication',
      applicationSubCategory: 'Embedded Database',
      operatingSystem: 'Linux, macOS, Windows, iOS, WebAssembly',
      softwareVersion: meta.version,
      isAccessibleForFree: true,
      offers: {
        '@type': 'Offer',
        price: '0',
        priceCurrency: 'USD',
      },
      codeRepository: REPO_URL,
      downloadUrl: 'https://crates.io/crates/hawdb',
      programmingLanguage: [
        'Rust',
        'Python',
        'JavaScript',
        'TypeScript',
        'Go',
        'Swift',
        'C',
        'MoonBit',
        'WebAssembly',
      ],
      license: 'https://www.apache.org/licenses/LICENSE-2.0',
      author: {'@id': `${MAIN_SITE_URL}/#organization`},
      publisher: {'@id': `${MAIN_SITE_URL}/#organization`},
      sameAs: [
        REPO_URL,
        'https://crates.io/crates/hawdb',
        'https://docs.rs/hawdb',
        'https://pypi.org/project/hawdb/',
        'https://www.npmjs.com/package/@nowledge/hawdb-bun',
      ],
    },
  ],
};

const config: Config = {
  title: 'HawDB Docs',
  tagline:
    'HawDB unifies property graph, PostgreSQL SQL, vector & full-text search, and synchronous materialized views in one embedded Rust database.',
  favicon: 'img/favicon.svg',

  url: SITE_URL,
  baseUrl: '/',
  trailingSlash: true,

  organizationName: 'nowledge-co',
  projectName: 'hawdb',

  onBrokenLinks: 'throw',
  onBrokenAnchors: 'throw',

  markdown: {
    format: 'detect',
    hooks: {
      onBrokenMarkdownLinks: 'throw',
    },
  },

  customFields: {
    hawdbVersion: meta.version,
    rustVersion: meta.rustVersion,
    persistentFormatVersion: meta.persistentFormatVersion,
    repoUrl: REPO_URL,
    mainSiteUrl: MAIN_SITE_URL,
  },

  i18n: {
    defaultLocale: 'en',
    locales: ['en', 'zh-Hans'],
    localeConfigs: {
      en: {
        label: 'English',
        htmlLang: 'en-US',
      },
      'zh-Hans': {
        label: '简体中文',
        htmlLang: 'zh-Hans',
      },
    },
  },

  headTags: [
    {
      tagName: 'link',
      attributes: {
        rel: 'preconnect',
        href: 'https://fonts.googleapis.com',
      },
    },
    {
      tagName: 'link',
      attributes: {
        rel: 'preconnect',
        href: 'https://fonts.gstatic.com',
        crossorigin: 'anonymous',
      },
    },
    {
      tagName: 'link',
      attributes: {
        rel: 'stylesheet',
        href: 'https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@500;600;700&family=Manrope:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500;600&display=swap',
      },
    },
    {
      tagName: 'link',
      attributes: {
        rel: 'alternate',
        type: 'text/plain',
        title: 'LLM summary (llms.txt)',
        href: `${SITE_URL}/llms.txt`,
      },
    },
    {
      tagName: 'link',
      attributes: {
        rel: 'sitemap',
        type: 'application/xml',
        href: `${SITE_URL}/sitemap.xml`,
      },
    },
    {
      tagName: 'meta',
      attributes: {
        name: 'theme-color',
        content: '#fffaf1',
      },
    },
    {
      tagName: 'meta',
      attributes: {
        name: 'robots',
        content:
          'index, follow, max-snippet:-1, max-image-preview:large, max-video-preview:-1',
      },
    },
    {
      tagName: 'script',
      attributes: {
        type: 'application/ld+json',
      },
      innerHTML: JSON.stringify(baseStructuredData).replace(/</g, '\\u003c'),
    },
  ],

  presets: [
    [
      'classic',
      {
        docs: {
          routeBasePath: '/',
          sidebarPath: './sidebars.ts',
          editUrl: `${REPO_URL}/edit/main/doc/`,
          showLastUpdateTime: false,
        },
        blog: false,
        theme: {
          customCss: './src/css/custom.css',
        },
        sitemap: {
          lastmod: 'date',
          changefreq: 'weekly',
          priority: 0.7,
          ignorePatterns: ['/search/**'],
          filename: 'sitemap.xml',
        },
      } satisfies Preset.Options,
    ],
  ],

  themes: [
    [
      '@easyops-cn/docusaurus-search-local',
      {
        hashed: true,
        language: ['en', 'zh'],
        docsRouteBasePath: '/',
        indexBlog: false,
        highlightSearchTermsOnTargetPage: true,
      },
    ],
  ],

  plugins: [
    [
      '@writechoice/docusaurus-plugin-llms-txt',
      {
        generateLlmsTxt: true,
        generateLlmsFullTxt: true,
        generateMarkdownFiles: true,
        description: `Official documentation for HawDB v${meta.version}, an Apache-2.0 single-process embedded Rust database unifying property graph (Cypher), PostgreSQL-dialect SQL, vector & BM25 search, synchronous materialized views, and durable copy-on-write agent branches.`,
      },
    ],
  ],

  themeConfig: {
    image: 'img/social-card.png',
    metadata: [
      {property: 'og:site_name', content: 'HawDB Documentation'},
      {property: 'og:locale', content: 'en_US'},
      {property: 'og:image', content: SOCIAL_IMAGE},
      {property: 'og:image:type', content: 'image/png'},
      {property: 'og:image:width', content: '1200'},
      {property: 'og:image:height', content: '630'},
      {property: 'og:image:alt', content: SOCIAL_IMAGE_ALT},
      {name: 'twitter:card', content: 'summary_large_image'},
      {name: 'twitter:image', content: SOCIAL_IMAGE},
      {name: 'twitter:image:alt', content: SOCIAL_IMAGE_ALT},
      {
        name: 'keywords',
        content:
          'HawDB, embedded database, Rust database, graph database, Cypher, PostgreSQL SQL, vector search, DiskANN, RaBitQ, BM25 full-text search, synchronous materialized views, AI agent memory, copy-on-write branches',
      },
    ],
    colorMode: {
      defaultMode: 'light',
      disableSwitch: true,
      respectPrefersColorScheme: false,
    },
    docs: {
      sidebar: {
        hideable: true,
        autoCollapseCategories: false,
      },
    },
    navbar: {
      title: 'HawDB',
      logo: {
        alt: 'HawDB mark',
        src: 'img/hawdb-mark.svg',
      },
      items: [
        {
          type: 'doc',
          docId: 'overview/index',
          position: 'left',
          label: 'Overview',
        },
        {
          type: 'doc',
          docId: 'get-started/index',
          position: 'left',
          label: 'Get Started',
        },
        {
          type: 'doc',
          docId: 'develop/index',
          position: 'left',
          label: 'Develop',
        },
        {
          type: 'doc',
          docId: 'operations/storage-and-durability',
          position: 'left',
          label: 'Operations',
        },
        {
          type: 'doc',
          docId: 'reference/configuration',
          position: 'left',
          label: 'Reference',
        },
        {
          type: 'localeDropdown',
          position: 'right',
        },
        {
          href: `${MAIN_SITE_URL}/playground/`,
          label: 'Playground',
          position: 'right',
        },
        {
          href: `${MAIN_SITE_URL}/`,
          label: 'hawdb.ai',
          position: 'right',
        },
        {
          href: REPO_URL,
          label: 'GitHub',
          position: 'right',
        },
      ],
    },
    footer: {
      style: 'light',
      links: [
        {
          title: 'Documentation',
          items: [
            {label: 'What is HawDB', to: '/overview/'},
            {label: 'Quick Start', to: '/get-started/'},
            {label: 'Configuration Reference', to: '/reference/configuration/'},
            {label: 'FAQ', to: '/faq/'},
          ],
        },
        {
          title: 'Resources',
          items: [
            {label: 'hawdb.ai', href: `${MAIN_SITE_URL}/`},
            {label: 'Browser Playground', href: `${MAIN_SITE_URL}/playground/`},
            {label: 'Rust API (docs.rs)', href: 'https://docs.rs/hawdb'},
            {label: 'llms.txt', href: `${SITE_URL}/llms.txt`},
          ],
        },
        {
          title: 'Community',
          items: [
            {label: 'GitHub', href: REPO_URL},
            {label: 'Issues', href: `${REPO_URL}/issues`},
            {label: 'Releases', href: `${REPO_URL}/releases`},
            {label: 'Apache-2.0 License', href: `${REPO_URL}/blob/main/LICENSE`},
          ],
        },
      ],
      copyright: `Copyright © ${new Date().getFullYear()} Nowledge. HawDB v${meta.version} is licensed under Apache-2.0.`,
    },
    prism: {
      theme: prismThemes.dracula,
      additionalLanguages: [
        'rust',
        'python',
        'sql',
        'cypher',
        'bash',
        'toml',
        'json',
        'go',
        'swift',
        'c',
      ],
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
