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

import React, {useEffect, useRef, useState} from 'react';

interface CopyMarkdownButtonProps {
  markdownPath: string;
}

let lastAnnouncement = '';

function normalizeMarkdownUrl(pathname: string): string {
  const trimmed = pathname.replace(/\/+$/, '');
  if (!trimmed || trimmed === '') {
    return '/llms.txt';
  }
  return trimmed.endsWith('.md') ? trimmed : `${trimmed}.md`;
}

export default function CopyMarkdownButton({
  markdownPath,
}: CopyMarkdownButtonProps): React.ReactElement {
  const [status, setStatus] = useState<'idle' | 'copied' | 'failed'>('idle');
  const [announcement, setAnnouncement] = useState('');
  const timerRef = useRef<number | null>(null);
  const mdUrl = normalizeMarkdownUrl(markdownPath);

  useEffect(() => {
    return () => {
      if (timerRef.current !== null) {
        window.clearTimeout(timerRef.current);
      }
    };
  }, []);

  const report = (ok: boolean) => {
    if (timerRef.current !== null) {
      window.clearTimeout(timerRef.current);
    }
    let message = ok ? 'Copied' : 'Copy failed';
    if (message === lastAnnouncement) {
      message += '\u00A0';
    }
    lastAnnouncement = message;
    setStatus(ok ? 'copied' : 'failed');
    setAnnouncement(message);
    timerRef.current = window.setTimeout(() => {
      setStatus('idle');
      setAnnouncement('');
      timerRef.current = null;
    }, 2000);
  };

  const handleCopy = async () => {
    try {
      let text = '';
      const response = await fetch(mdUrl, {
        headers: {Accept: 'text/markdown, text/plain'},
      });
      if (response.ok) {
        const contentType = response.headers.get('content-type') ?? '';
        if (!contentType.includes('text/html')) {
          text = await response.text();
        }
      }
      if (!text.trim()) {
        const article = document.querySelector('article');
        text = article ? article.innerText.trim() : '';
      }
      if (!text.trim()) {
        report(false);
        return;
      }
      await navigator.clipboard.writeText(text);
      report(true);
    } catch {
      report(false);
    }
  };

  return (
    <div className="haw-doc-actions">
      <a className="haw-copy-link" href={mdUrl}>
        View .md
      </a>
      <span className="haw-copy-wrap">
        <button
          type="button"
          className="haw-copy-button"
          onClick={handleCopy}
          data-copied={status === 'copied' ? '' : undefined}
          data-failed={status === 'failed' ? '' : undefined}
        >
          <span aria-hidden="true">{status === 'copied' ? '✓' : '⧉'}</span>
          Copy Markdown
        </button>
        <span className="haw-copy-status" role="status">
          {announcement}
        </span>
      </span>
    </div>
  );
}
