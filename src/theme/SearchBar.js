import React, { useEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { useHistory } from '@docusaurus/router';
import Link from '@docusaurus/Link';
import index from '../generated/search.json';
export default function SearchBar() {
  const popup = useRef(null),
    field = useRef(null);
  const [query, setQuery] = useState(''),
    [active, setActive] = useState(0),
    [ready, setReady] = useState(false);
  const history = useHistory();
  const terms = query.toLowerCase().trim().split(/\s+/);
  const hits = index
    .map((page) => {
      const title = page.title.toLowerCase(),
        body = (
          page.note +
          ' ' +
          page.keywords +
          ' ' +
          page.group
        ).toLowerCase();
      const scores = terms.map((term) =>
        title.includes(term) ? 4 : body.includes(term) ? 1 : 0,
      );
      return {
        page,
        score: scores.includes(0) ? 0 : scores.reduce((a, b) => a + b, 0),
      };
    })
    .filter((x) => x.score)
    .sort((a, b) => b.score - a.score)
    .slice(0, 12);
  function open() {
    setQuery('');
    setActive(0);
    popup.current.showModal();
    field.current.focus();
  }
  useEffect(() => {
    setReady(true);
    const key = (e) => {
      if (
        (e.metaKey || e.ctrlKey) &&
        e.key.toLowerCase() === 'k' &&
        !document.querySelector('dialog[open]')
      ) {
        e.preventDefault();
        open();
      }
    };
    window.addEventListener('keydown', key);
    return () => window.removeEventListener('keydown', key);
  }, []);
  function navigate(e) {
    if (!hits.length) return;
    if (e.key === 'Enter') {
      e.preventDefault();
      popup.current.close();
      history.push(hits[active].page.href);
    }
    if (['ArrowDown', 'ArrowUp'].includes(e.key)) {
      e.preventDefault();
      const next =
        (active + (e.key === 'ArrowDown' ? 1 : -1) + hits.length) % hits.length;
      setActive(next);
      document
        .getElementById('hit-' + next)
        ?.scrollIntoView({ block: 'nearest' });
    }
  }
  return (
    <>
      <button
        className="search-trigger"
        aria-label="Search documentation"
        onClick={open}
      >
        <svg
          viewBox="0 0 24 24"
          width="19"
          fill="none"
          stroke="currentColor"
          strokeWidth="2"
          aria-hidden="true"
        >
          <circle cx="10" cy="10" r="7" />
          <path d="M15 15l6 6" />
        </svg>
        <span>Search docs</span>
        <kbd>⌘ K</kbd>
      </button>
      {ready &&
        createPortal(
          <dialog
            aria-label="Search documentation"
            ref={popup}
            className="doc-search"
            onClick={(e) => {
              if (e.target === popup.current) popup.current.close();
            }}
          >
            <div>
              <div className="search-field">
                <input
                  ref={field}
                  type="search"
                  aria-label="Search guides and API operations"
                  role="combobox"
                  aria-expanded="true"
                  aria-controls="hits"
                  aria-activedescendant={
                    hits.length ? 'hit-' + active : undefined
                  }
                  placeholder="Search guides and API operations…"
                  value={query}
                  onKeyDown={navigate}
                  onChange={(e) => {
                    setQuery(e.target.value);
                    setActive(0);
                  }}
                />
                <button onClick={() => popup.current.close()}>Close</button>
              </div>
              <div id="hits" role="listbox" aria-label="Results">
                {hits.map(({ page }, i) => (
                  <Link
                    key={page.href}
                    to={page.href}
                    role="option"
                    aria-selected={active === i}
                    id={'hit-' + i}
                    onClick={() => popup.current.close()}
                  >
                    <small>{page.group}</small>
                    <b>{page.title}</b>
                    <span>{page.note}</span>
                  </Link>
                ))}
              </div>
              {!hits.length && (
                <p role="status">No results. Try “policy”, “model” or “SQL”.</p>
              )}
            </div>
          </dialog>,
          document.body,
        )}
    </>
  );
}
