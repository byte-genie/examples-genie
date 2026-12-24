import React, { useState } from 'react';
import Layout from '@theme/Layout';
import Link from '@docusaurus/Link';

const guides = [
  [
    'Policy reasoning',
    'Turn a policy into rules, check them and explain a decision.',
    'policies',
    'M6 3h9l4 4v14H5V3h1 M14 3v5h5 M8 12h8 M8 16h5',
  ],
  [
    'Business ontology',
    'Connect tables and define what business metrics mean.',
    'ontology',
    'M9 2h6v6H9z M3 16h6v6H3z M15 16h6v6h-6z M12 8v4 M6 16v-4h12v4',
  ],
  [
    'Business intelligence',
    'Ask questions in plain language and generate SQL for your data.',
    'analytics',
    'M3 21h18 M5 17v-5h3v5z M11 17V4h3v13z M17 17V8h3v9z',
  ],
];
function Preview() {
  const [tier, setTier] = useState('Gold'),
    [amount, setAmount] = useState('150');
  const factor = tier === 'Gold' ? 2 : 1;
  const valid =
    amount !== '' &&
    Number.isInteger(Number(amount)) &&
    amount >= 0 &&
    amount <= 999999;
  return (
    <section className="preview" aria-label="Local loyalty policy example">
      <div className="preview-header">
        <b>Loyalty policy</b>
        <span>Local example</span>
      </div>
      <p>Earn 2 points per dollar. Gold members earn double.</p>
      <div className="controls">
        <label>
          Purchase (USD)
          <input
            type="number"
            min="0"
            max="999999"
            step="1"
            value={amount}
            onChange={(e) => setAmount(e.target.value)}
          />
        </label>
        <div>
          Membership
          <div className="switch">
            {['Standard', 'Gold'].map((t) => (
              <button
                key={t}
                aria-pressed={tier === t}
                onClick={() => setTier(t)}
              >
                {t}
              </button>
            ))}
          </div>
        </div>
      </div>
      <div className="answer" aria-live="polite">
        {valid ? (
          <>
            <code>
              {Number(amount)} × 2 × {factor}
            </code>
            <b>
              {(Number(amount) * 2 * factor).toLocaleString('en-US')} points
            </b>
          </>
        ) : (
          <span>Enter a whole dollar amount from 0 to 999,999.</span>
        )}
      </div>
    </section>
  );
}
export default function Home() {
  return (
    <Layout
      title="Developer documentation"
      description="Use ByteGenie to reason over policy documents, build a business ontology and ask questions about your data. Explore API guides and runnable examples."
    >
      <main className="home">
        <div className="hero-bg">
          <div className="frame hero-inner">
            <div>
              <div className="kicker">Developer documentation</div>
              <h1>
                Build with <span>ByteGenie</span>
              </h1>
              <p>
                Turn business policies into rules you can inspect. Connect those
                rules to your data and get answers you can explain.
              </p>
              <div className="ctas">
                <Link to="/quickstart/">
                  Quickstart <span aria-hidden="true">→</span>
                </Link>
                <Link to="/reference/">API reference</Link>
              </div>
            </div>
            <Preview />
          </div>
        </div>
        <div className="frame guide-list">
          <h2>Explore the guides</h2>
          <div className="guide-grid">
            {guides.map(([label, summary, href, path]) => (
              <Link to={'/' + href + '/'} key={href}>
                <div className="icon-row">
                  <svg
                    width="26"
                    height="26"
                    viewBox="0 0 24 24"
                    fill="none"
                    stroke="currentColor"
                    strokeWidth="1.7"
                    strokeLinejoin="round"
                    strokeLinecap="round"
                    aria-hidden="true"
                  >
                    <path d={path} />
                  </svg>
                  <span aria-hidden="true">↗</span>
                </div>
                <h3>{label}</h3>
                <p>{summary}</p>
              </Link>
            ))}
          </div>
          <div className="further">
            {[
              ['Authentication', 'authentication'],
              ['Tasks and polling', 'tasks'],
              ['Troubleshooting', 'errors'],
              ['Runnable examples', 'examples'],
            ].map(([title, slug]) => (
              <Link key={slug} to={'/' + slug + '/'}>
                {title} <span aria-hidden="true">→</span>
              </Link>
            ))}
          </div>
        </div>
      </main>
    </Layout>
  );
}
