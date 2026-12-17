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
import Head from '@docusaurus/Head';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {useDoc} from '@docusaurus/plugin-content-docs/client';
import Metadata from '@theme-original/DocItem/Metadata';
import type MetadataType from '@theme/DocItem/Metadata';
import type {WrapperProps} from '@docusaurus/types';
import faqs from '@site/src/data/faqs.json';

type Props = WrapperProps<typeof MetadataType>;

export default function MetadataWrapper(props: Props): React.ReactElement {
  const {siteConfig} = useDocusaurusContext();
  const {metadata} = useDoc();
  const siteUrl = siteConfig.url.replace(/\/+$/, '');
  const canonicalUrl = `${siteUrl}${metadata.permalink}`;
  const mainSiteUrl = String(
    siteConfig.customFields?.mainSiteUrl ?? 'https://hawdb.ai',
  );
  const version = String(siteConfig.customFields?.hawdbVersion ?? '');

  const graph: Record<string, unknown>[] = [
    {
      '@type': 'TechArticle',
      '@id': `${canonicalUrl}#article`,
      url: canonicalUrl,
      headline: metadata.title,
      name: metadata.title,
      description: metadata.description || siteConfig.tagline,
      inLanguage: 'en',
      version,
      isPartOf: {'@id': `${siteUrl}/#website`},
      about: {'@id': `${mainSiteUrl}/#software`},
      author: {'@id': `${mainSiteUrl}/#organization`},
      publisher: {'@id': `${mainSiteUrl}/#organization`},
      mainEntityOfPage: canonicalUrl,
    },
  ];

  if (metadata.id === 'faq') {
    graph.push({
      '@type': 'FAQPage',
      '@id': `${canonicalUrl}#faq`,
      url: canonicalUrl,
      mainEntity: faqs.map((item) => ({
        '@type': 'Question',
        name: item.question,
        acceptedAnswer: {
          '@type': 'Answer',
          text: item.answer,
        },
      })),
    });
  }

  const jsonLd = JSON.stringify({
    '@context': 'https://schema.org',
    '@graph': graph,
  }).replace(/</g, '\\u003c');

  return (
    <>
      <Metadata {...props} />
      <Head>
        <meta property="og:type" content="article" />
        <script type="application/ld+json">{jsonLd}</script>
      </Head>
    </>
  );
}
