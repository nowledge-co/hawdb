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

import React, {useId} from 'react';

export default function MemphisGraph(): React.ReactElement {
  const uid = useId().replace(/:/g, '');
  const titleId = `context-graph-title-${uid}`;
  const descId = `context-graph-desc-${uid}`;
  const dotsId = `context-graph-dots-${uid}`;

  return (
    <figure style={{margin: '0 auto', width: '100%', maxWidth: '480px'}}>
      <svg
        xmlns="http://www.w3.org/2000/svg"
        width="520"
        height="500"
        viewBox="0 0 520 500"
        style={{display: 'block', width: '100%', height: 'auto'}}
        role="img"
        aria-labelledby={`${titleId} ${descId}`}
      >
        <title id={titleId}>Five workloads. One engine.</title>
        <desc id={descId}>
          Graph, SQL, full-text search, vector search, and synchronous
          materialized views connect to one embedded HawDB engine.
        </desc>
        <defs>
          <pattern
            id={dotsId}
            width="14"
            height="14"
            patternUnits="userSpaceOnUse"
          >
            <circle cx="3" cy="3" r="1.5" fill="#29243d" />
          </pattern>
        </defs>

        <circle
          cx="260"
          cy="234"
          r="168"
          fill="none"
          stroke="#ded0ff"
          strokeWidth="2"
          strokeDasharray="6 8"
        />
        <path
          d="M158 144L214 192M358 148L306 192M152 276L200 256M364 278L320 256M260 300V382"
          fill="none"
          stroke="#29243d"
          strokeWidth="3"
        />

        <path
          d="M24 202Q33 184 42 202T60 202T78 202"
          fill="none"
          stroke="#343bd6"
          strokeWidth="4"
          strokeLinecap="round"
        />
        <path
          d="M260 20V42M249 31H271M466 194V216M455 205H477"
          stroke="#29243d"
          strokeWidth="3"
        />
        <rect
          x="38"
          y="388"
          width="68"
          height="52"
          fill={`url(#${dotsId})`}
          transform="rotate(-10 72 414)"
        />
        <path
          d="M442 400L464 422L432 428Z"
          fill="#ffd548"
          stroke="#29243d"
          strokeWidth="2"
        />

        {/* 1. GRAPH */}
        <circle cx="122" cy="114" r="60" fill="#29243d" />
        <circle
          cx="116"
          cy="108"
          r="60"
          fill="#ffd548"
          stroke="#29243d"
          strokeWidth="3"
        />
        <path
          d="M97 88L131 77L128 109L97 88"
          fill="none"
          stroke="#29243d"
          strokeWidth="2.5"
        />
        <g fill="#fffaf1" stroke="#29243d" strokeWidth="2.5">
          <circle cx="97" cy="88" r="6.5" />
          <circle cx="131" cy="77" r="6.5" />
          <circle cx="128" cy="109" r="6.5" />
        </g>
        <text
          x="116"
          y="142"
          textAnchor="middle"
          fontFamily="var(--ifm-font-family-monospace)"
          fontWeight="700"
          fontSize="14"
          fill="#29243d"
        >
          GRAPH
        </text>

        {/* 2. SQL */}
        <g transform="rotate(7 402 108)">
          <rect x="344" y="63" width="128" height="102" rx="9" fill="#29243d" />
          <rect
            x="338"
            y="57"
            width="128"
            height="102"
            rx="9"
            fill="#ded0ff"
            stroke="#29243d"
            strokeWidth="3"
          />
          <rect
            x="366"
            y="75"
            width="72"
            height="42"
            rx="3"
            fill="#fffaf1"
            stroke="#29243d"
            strokeWidth="2"
          />
          <path
            d="M366 89H438M366 103H438M389 75V117M414 75V117"
            stroke="#29243d"
            strokeWidth="2"
          />
          <text
            x="402"
            y="143"
            textAnchor="middle"
            fontFamily="var(--ifm-font-family-monospace)"
            fontWeight="700"
            fontSize="14"
            fill="#29243d"
          >
            SQL
          </text>
        </g>

        {/* Center hub: HawDB */}
        <circle cx="266" cy="240" r="66" fill="#ff9c90" />
        <circle
          cx="260"
          cy="234"
          r="66"
          fill="#29243d"
          stroke="#29243d"
          strokeWidth="3"
        />
        <svg
          x="227"
          y="171"
          width="66"
          height="67"
          viewBox="149.69 150.32 711.89 720.37"
          fill="#ffd548"
          aria-hidden="true"
        >
          <g transform="translate(1011.27 0) scale(-1 1)">
            <path d="m398.5 505.9c-5.12 17.79-21.25 31.62-40.83 31.62-21.12 0-38.66-15.87-39.68-35.33-85.89 11.01-152.3 85.25-152.3 177.4 0 94.46 71.17 166.3 150.4 175.1-4.992-7.04-12.93-16.13-12.93-22.4 0-8.192 19.33-7.296 29.82-2.432 1.792-12.16 9.344-23.17 16.38-23.17 6.912 0 14.59 11.01 16.77 23.17 11.14-5.76 30.08-4.864 30.08 2.432 0 6.272-8.704 15.36-13.82 22.4 75.9-8.832 149.6-80.64 149.6-175.1 0-85.38-59.65-155.5-133.5-173.7z" />
            <path d="m710.5 486.4c-2.176 0-4.352 0.128-6.144 0.128 0.64 25.09-18.18 43.39-40.58 43.39-16.9 0-31.36-10.88-36.22-25.09-45.06 22.14-76.93 69.89-76.93 124.7 0 77.57 60.03 134 119.2 140.2-4.096-6.016-9.728-12.42-9.728-16.9 0-7.04 15.62-6.656 24.7-2.304 1.92-10.5 7.808-17.54 12.67-17.54 4.992 0 10.62 7.04 12.93 17.54 9.728-5.12 25.09-3.968 25.09 2.304 0 4.48-7.168 11.26-11.01 16.51 63.74-8.192 121.1-67.07 121.1-142 0-78.46-62.34-140.9-135-140.9z" />
            <path d="m544.6 260.4c-0.384-25.86 0.384-60.42 0.384-72.32 0-12.42-10.11-21.76-22.27-21.76h-18.05c-12.42 0-21.89 9.344-21.89 21.76 0 14.34 0.512 51.58 0.384 74.5-1.408 46.98-29.95 92.67-68.99 130.6-31.74 30.72-70.02 61.57-76.93 101.5-2.176 13.18 6.784 22.53 19.58 23.55 9.984 1.024 20.35-4.992 24.19-14.72 9.344-22.91 33.92-44.03 55.94-63.87 31.49-28.29 60.67-61.44 76.03-97.15 15.1 34.43 41.6 65.15 70.27 90.24 22.78 19.71 46.85 40.45 58.88 64.13 5.376 9.6 15.87 14.85 25.09 13.7 14.59-1.664 22.27-14.46 19.33-26.62-6.272-25.73-38.66-52.48-62.59-75.65-43.9-41.98-76.42-93.31-79.36-147.8z" />
          </g>
        </svg>
        <text
          x="260"
          y="266"
          textAnchor="middle"
          fontFamily="var(--ifm-heading-font-family)"
          fontWeight="700"
          fontSize="22"
          fill="#fffaf1"
        >
          HawDB
        </text>

        {/* 3. TEXT / BM25 */}
        <g transform="rotate(-5 92 294)">
          <rect x="31" y="253" width="134" height="94" rx="9" fill="#29243d" />
          <rect
            x="25"
            y="247"
            width="134"
            height="94"
            rx="9"
            fill="#c8eddd"
            stroke="#29243d"
            strokeWidth="3"
          />
          <path
            d="M48 269H126M48 281H138M48 293H112"
            stroke="#29243d"
            strokeWidth="3"
            strokeLinecap="round"
          />
          <text
            x="92"
            y="325"
            textAnchor="middle"
            fontFamily="var(--ifm-font-family-monospace)"
            fontWeight="700"
            fontSize="14"
            fill="#29243d"
          >
            TEXT
          </text>
        </g>

        {/* 4. VECTOR */}
        <path d="M434 230L504 300L434 370L364 300Z" fill="#29243d" />
        <path
          d="M428 224L498 294L428 364L358 294Z"
          fill="#ff9c90"
          stroke="#29243d"
          strokeWidth="3"
        />
        <path
          d="M402 297L419 272L447 287L433 305"
          fill="none"
          stroke="#29243d"
          strokeWidth="2"
          strokeDasharray="4 4"
        />
        <g fill="#fffaf1" stroke="#29243d" strokeWidth="2">
          <circle cx="402" cy="297" r="4.5" />
          <circle cx="419" cy="272" r="4.5" />
          <circle cx="447" cy="287" r="4.5" />
          <circle cx="433" cy="305" r="4.5" />
        </g>
        <text
          x="428"
          y="330"
          textAnchor="middle"
          fontFamily="var(--ifm-font-family-monospace)"
          fontWeight="700"
          fontSize="13"
          fill="#29243d"
        >
          VECTOR
        </text>

        {/* 5. MATERIALIZED VIEWS */}
        <g>
          <rect
            x="162"
            y="388"
            width="208"
            height="92"
            rx="10"
            fill="#29243d"
          />
          <rect
            x="156"
            y="382"
            width="208"
            height="92"
            rx="10"
            fill="#d4eaff"
            stroke="#29243d"
            strokeWidth="3"
          />
          <rect
            x="190"
            y="399"
            width="46"
            height="32"
            rx="3"
            fill="#fffaf1"
            stroke="#29243d"
            strokeWidth="2"
          />
          <path
            d="M190 410H236M190 421H236M213 399V431"
            stroke="#29243d"
            strokeWidth="1.8"
          />
          <path
            d="M245 415H275M268 408L275 415L268 422"
            fill="none"
            stroke="#343bd6"
            strokeWidth="2.5"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
          <rect
            x="284"
            y="399"
            width="46"
            height="32"
            rx="3"
            fill="#ffd548"
            stroke="#29243d"
            strokeWidth="2"
          />
          <path
            d="M294 422V413M307 422V406M320 422V410"
            stroke="#29243d"
            strokeWidth="3"
            strokeLinecap="round"
          />
          <text
            x="260"
            y="458"
            textAnchor="middle"
            fontFamily="var(--ifm-font-family-monospace)"
            fontWeight="700"
            fontSize="13"
            fill="#29243d"
          >
            MATERIALIZED VIEWS
          </text>
        </g>
      </svg>
      <figcaption
        style={{
          marginTop: '0.5rem',
          textAlign: 'center',
          fontFamily: 'var(--ifm-font-family-monospace)',
          fontSize: '0.75rem',
          color: 'var(--haw-ink-muted)',
        }}
      >
        Graph, SQL, search, and materialized views — one canonical snapshot.
      </figcaption>
    </figure>
  );
}
