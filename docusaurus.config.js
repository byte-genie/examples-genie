const { themes } = require('prism-react-renderer');
module.exports = {
  title: 'ByteGenie Docs',
  tagline: 'Developer guides and API reference for ByteGenie',
  url: 'https://docs.byte-genie.com',
  baseUrl: '/',
  trailingSlash: true,
  favicon: 'brand/genie.png',
  onBrokenLinks: 'throw',
  onBrokenAnchors: 'throw',
  markdown: {
    hooks: { onBrokenMarkdownLinks: 'throw' },
  },
  presets: [
    [
      'classic',
      {
        blog: false,
        docs: {
          routeBasePath: '/',
          sidebarPath: require.resolve('./sidebars.js'),
          showLastUpdateTime: false,
        },
        theme: { customCss: require.resolve('./src/style.css') },
        sitemap: { changefreq: 'weekly' },
      },
    ],
  ],
  themeConfig: {
    colorMode: { respectPrefersColorScheme: true },
    navbar: {
      title: 'ByteGenie',
      logo: { src: 'brand/genie.png', alt: '' },
      items: [
        {
          to: '/quickstart/',
          label: 'Guides',
          position: 'left',
          activeBaseRegex:
            '^/(quickstart|authentication|tasks|errors|policies|ontology|analytics|changelog)/',
        },
        { to: '/reference/', label: 'API reference', position: 'left' },
        { to: '/examples/', label: 'Examples', position: 'left' },
        { type: 'search', position: 'right' },
        {
          href: 'https://github.com/byte-genie/examples-genie',
          label: 'GitHub',
          position: 'right',
        },
        {
          href: 'https://www.byte-genie.com/contact/?request=api-key#contact-form',
          label: 'Get an API key',
          position: 'right',
          className: 'key-link',
        },
      ],
    },
    prism: {
      theme: themes.github,
      darkTheme: themes.vsDark,
      additionalLanguages: ['bash', 'python', 'json', 'sql'],
    },
    footer: {
      links: [
        { label: 'ByteGenie', href: 'https://www.byte-genie.com/' },
        {
          label: 'GitHub',
          href: 'https://github.com/byte-genie/examples-genie',
        },
        {
          label: 'Privacy',
          href: 'https://www.byte-genie.com/privacy-policy/',
        },
        { label: 'Contact', href: 'https://www.byte-genie.com/contact/' },
      ],
    },
  },
};
