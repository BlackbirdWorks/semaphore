import { execSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { withMermaid } from 'vitepress-plugin-mermaid';

function resolveVersion(): string {
  const envVersion = process.env.SEMAPHORE_VERSION?.trim();
  if (envVersion) {
    return envVersion;
  }
  try {
    const tag = execSync("git describe --tags --abbrev=0 --match 'v[0-9]*'", {
      stdio: ['ignore', 'pipe', 'ignore'],
    })
      .toString()
      .trim();
    if (tag) {
      return tag;
    }
  } catch {
    // No release tag present in repo yet
  }
  return 'dev';
}

function rewriteHtmlMdLinks(content: string): string {
  return content.replace(/href="([^"#]+)\.md(#[^"]*)?"/g, (match, base: string, anchor = '') => {
    if (base.startsWith('http://') || base.startsWith('https://')) {
      return match;
    }
    if (base === 'README' || base.endsWith('/README')) {
      const cleanBase = base.slice(0, -'README'.length) || './';
      return `href="${cleanBase}${anchor}"`;
    }
    return `href="${base}${anchor}"`;
  });
}

const version = resolveVersion();
const rawBase = process.env.DOCS_BASE?.trim() || '/';
const base = rawBase.endsWith('/') ? rawBase : `${rawBase}/`;

const blackbirdLogoSvg =
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">' +
  '<defs>' +
  '<linearGradient id="bb-nav-bg" x1="0" y1="0" x2="1" y2="1">' +
  '<stop offset="0%" stop-color="#0f172a"/>' +
  '<stop offset="100%" stop-color="#1e1b4b"/>' +
  '</linearGradient>' +
  '<linearGradient id="bb-nav-sr71" x1="0" y1="0" x2="0.4" y2="1">' +
  '<stop offset="0%" stop-color="#f8fafc"/>' +
  '<stop offset="55%" stop-color="#a5b4fc"/>' +
  '<stop offset="100%" stop-color="#22d3ee"/>' +
  '</linearGradient>' +
  '</defs>' +
  '<rect width="64" height="64" rx="14" fill="url(#bb-nav-bg)"/>' +
  '<g transform="translate(16.4 4.7) scale(0.13)">' +
  '<path fill="url(#bb-nav-sr71)" d="M 119 22 L 119 9 L 121 9 L 121 22 C 129 36 139 64 143.5 113 L 143.5 210 L 161 241 L 167 232 L 170.5 207 L 173 228 L 182 244 C 190 258 192.5 266 192.5 306 L 221 361 C 223 366 222 372 218 375 L 189 384 L 184 378 L 179 378 L 178 382 L 170 378 L 169 382 L 162 377 L 156 389 L 136 396 L 123.5 399 L 120 410 L 116.5 399 L 104 396 L 84 389 L 78 377 L 71 382 L 70 378 L 62 382 L 61 378 L 56 378 L 51 384 L 22 375 C 18 372 17 366 19 361 L 47.5 306 C 47.5 266 50 258 58 244 L 67 228 L 69.5 207 L 73 232 L 79 241 L 96.5 210 L 96.5 113 C 101 64 111 36 119 22 Z"/>' +
  '</g></svg>';

export default withMermaid({
  base,
  title: 'Semaphore',
  description: 'Self-hosted feature flag relay proxy and Go engine with OpenFeature OFREP support',
  appearance: 'dark',
  cleanUrls: true,
  lastUpdated: true,
  srcDir: 'userguide',
  srcExclude: ['**/node_modules/**'],
  ignoreDeadLinks: [/^https?:\/\/localhost/],

  // Old site addresses with a new home: redirects.json maps old path to new path.
  // One small meta-refresh page per entry (the site is static, so no server redirects).
  buildEnd(siteConfig) {
    const redirects: Record<string, string> = JSON.parse(
      readFileSync(path.join(__dirname, 'redirects.json'), 'utf8'),
    );
    for (const [from, to] of Object.entries(redirects)) {
      const dir = path.join(siteConfig.outDir, from);
      mkdirSync(dir, { recursive: true });
      const target = `${base}${to}`;
      writeFileSync(
        path.join(dir, 'index.html'),
        '<!doctype html><meta charset="utf-8"><title>Moved</title>' +
          `<link rel="canonical" href="${target}">` +
          `<meta http-equiv="refresh" content="0; url=${target}">` +
          `<a href="${target}">Moved here</a>\n`,
      );
    }
  },

  rewrites: {
    ':dir(.*)/README.md': ':dir/index.md',
  },

  markdown: {
    theme: 'github-dark',
    config(md) {
      const defaultCodeInline = md.renderer.rules.code_inline;
      md.renderer.rules.code_inline = (tokens, idx, options, env, self) => {
        const token = tokens[idx];
        if (token.content.includes('{{') || token.content.includes('}}')) {
          token.attrSet('v-pre', '');
        }
        return defaultCodeInline
          ? defaultCodeInline(tokens, idx, options, env, self)
          : self.renderToken(tokens, idx, options);
      };

      for (const ruleName of ['html_block', 'html_inline'] as const) {
        const defaultHtmlRule = md.renderer.rules[ruleName];
        md.renderer.rules[ruleName] = (tokens, idx, options, env, self) => {
          tokens[idx].content = rewriteHtmlMdLinks(tokens[idx].content);
          return defaultHtmlRule
            ? defaultHtmlRule(tokens, idx, options, env, self)
            : tokens[idx].content;
        };
      }

      const defaultLinkOpen = md.renderer.rules.link_open;
      md.renderer.rules.link_open = (tokens, idx, options, env, self) => {
        const token = tokens[idx];
        const hrefIndex = token.attrIndex('href');
        if (hrefIndex >= 0 && env?.relativePath) {
          const href = token.attrs![hrefIndex][1];
          if (href && !href.startsWith('http://') && !href.startsWith('https://') && !href.startsWith('#') && !href.startsWith('/')) {
            const [rawPath, hash] = href.split('#');
            const dir = path.posix.dirname(env.relativePath);
            const resolved = path.posix.normalize(path.posix.join(dir === '.' ? '' : dir, rawPath));
            if (resolved.startsWith('../')) {
              const repoRel = resolved.replace(/^(\.\.\/)+/, '');
              const anchor = hash ? `#${hash}` : '';
              token.attrSet('href', `https://github.com/BlackbirdWorks/semaphore/blob/main/${repoRel}${anchor}`);
              token.attrSet('target', '_blank');
              token.attrSet('rel', 'noreferrer');
            }
          }
        }
        const rendered = defaultLinkOpen
          ? defaultLinkOpen(tokens, idx, options, env, self)
          : self.renderToken(tokens, idx, options);

        // VitePress resolves relative README.md links against the source filename, emitting
        // .../README instead of .../ (from our README.md -> index.md rewrite). Normalize the
        // emitted relative href so every in-site README link hits the published directory index.
        return rendered.replace(
          /href="((?!https?:\/\/)[^"#]*\/)?README(?:\.md)?(#[^"]*)?"/g,
          (_m, prefix = '', anchor = '') => `href="${prefix || './'}${anchor}"`,
        );
      };
    },
  },

  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: `${base}favicon.svg?v=4` }],
    ['link', { rel: 'preconnect', href: 'https://fonts.googleapis.com' }],
    ['link', { rel: 'preconnect', href: 'https://fonts.gstatic.com', crossorigin: '' }],
    [
      'link',
      {
        rel: 'stylesheet',
        href: 'https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600;700&display=swap',
      },
    ],
    [
      'script',
      {},
      `try{const m=localStorage.getItem('semaphore_motion_pref');if(m==='paused'||m==='active'){document.documentElement.dataset.motion=m}}catch{}`,
    ],
  ],

  themeConfig: {
    logo: '/logo.svg?v=4',

    search: {
      provider: 'local',
    },

    outline: {
      level: [2, 3],
      label: 'On this page',
    },

    docFooter: {
      prev: 'Previous',
      next: 'Next',
    },

    nav: [
      { text: 'Guide', link: '/overview', activeMatch: '^/(overview|relay-proxy|configure-flags)' },
      { text: 'Integrations', link: '/integrations/retrievers/', activeMatch: '^/integrations/' },
      { text: 'SDKs & OFREP', link: '/openfeature/ofrep', activeMatch: '^/(openfeature|tracking)/' },
      { text: 'Go module', link: '/go-module/getting-started', activeMatch: '^/go-module/' },
      { text: 'Tooling', link: '/tooling/cli', activeMatch: '^/tooling/' },
      {
        text: version,
        items: [
          { text: 'Guide overview', link: '/overview' },
          { text: 'GitHub Releases', link: 'https://github.com/BlackbirdWorks/semaphore/releases' },
          { text: 'BlackbirdWorks', link: 'https://blackbirdworks.dev' },
        ],
      },
    ],

    sidebar: [
      {
        text: 'Getting started',
        collapsed: false,
        items: [
          { text: 'Overview', link: '/overview' },
          { text: 'Quick start', link: '/relay-proxy/getting-started' },
          { text: 'Quick start with S3', link: '/relay-proxy/getting-started-s3' },
          { text: 'S3 flags, Valkey audiences', link: '/relay-proxy/s3-and-valkey' },
          { text: 'Full example', link: '/relay-proxy/full-example' },
          { text: 'Install', link: '/relay-proxy/install' },
        ],
      },
      {
        text: 'Relay proxy',
        collapsed: false,
        items: [
          { text: 'Bootstrap file', link: '/relay-proxy/bootstrap-config' },
          { text: 'Endpoints', link: '/relay-proxy/endpoints' },
          { text: 'Probes and metrics', link: '/relay-proxy/probes-and-metrics' },
          { text: 'Tracing', link: '/relay-proxy/tracing' },
          { text: 'Security', link: '/relay-proxy/security' },
          { text: 'Run, reload and stop', link: '/relay-proxy/run-reload-stop' },
          { text: 'Deploy on Kubernetes', link: '/relay-proxy/deployment' },
          { text: 'Public flag sets', link: '/relay-proxy/public-flag-sets' },
          { text: 'Troubleshooting', link: '/relay-proxy/troubleshooting' },
        ],
      },
      {
        text: 'Configure flags',
        collapsed: false,
        items: [
          { text: 'Flag format', link: '/configure-flags/create-flags' },
          { text: 'Targeting rules', link: '/configure-flags/target-with-flags' },
          { text: 'Rollouts', link: '/configure-flags/rollouts' },
          { text: 'Segments', link: '/configure-flags/segments' },
          { text: 'Static segments', link: '/configure-flags/segments-static' },
          { text: 'Dynamic segments', link: '/configure-flags/segments-dynamic' },
          { text: 'Write segments from Go', link: '/configure-flags/segments-sdk' },
          { text: 'Custom bucketing', link: '/configure-flags/custom-bucketing' },
        ],
      },
      {
        text: 'Flag sources',
        collapsed: true,
        items: [
          { text: 'Choosing a flag source', link: '/relay-proxy/flag-sources' },
          { text: 'All flag sources', link: '/integrations/retrievers/' },
          { text: 'AWS S3', link: '/integrations/retrievers/aws-s3' },
          { text: 'Azure Blob Storage', link: '/integrations/retrievers/azure-blob-storage' },
          { text: 'Bitbucket', link: '/integrations/retrievers/bitbucket' },
          { text: 'DynamoDB', link: '/integrations/retrievers/dynamodb' },
          { text: 'File system', link: '/integrations/retrievers/file' },
          { text: 'GitHub', link: '/integrations/retrievers/github' },
          { text: 'GitLab', link: '/integrations/retrievers/gitlab' },
          { text: 'Google Cloud Storage', link: '/integrations/retrievers/google-cloud-storage' },
          { text: 'HTTP(S)', link: '/integrations/retrievers/http' },
          { text: 'Kubernetes ConfigMap', link: '/integrations/retrievers/kubernetes-configmap' },
          { text: 'MongoDB', link: '/integrations/retrievers/mongodb' },
          { text: 'PostgreSQL', link: '/integrations/retrievers/postgresql' },
          { text: 'Redis', link: '/integrations/retrievers/redis' },
          { text: 'Valkey', link: '/integrations/retrievers/valkey' },
        ],
      },
      {
        text: 'Exporters',
        collapsed: true,
        items: [
          { text: 'All exporters', link: '/integrations/exporters/' },
          { text: 'AWS Kinesis', link: '/integrations/exporters/aws-kinesis' },
          { text: 'AWS Redshift', link: '/integrations/exporters/aws-redshift' },
          { text: 'AWS S3', link: '/integrations/exporters/aws-s3' },
          { text: 'AWS SQS', link: '/integrations/exporters/aws-sqs' },
          { text: 'Azure Blob Storage', link: '/integrations/exporters/azure-blob-storage' },
          { text: 'DynamoDB', link: '/integrations/exporters/dynamodb' },
          { text: 'File', link: '/integrations/exporters/file' },
          { text: 'Google Cloud BigQuery', link: '/integrations/exporters/google-cloud-bigquery' },
          { text: 'Google Cloud Pub/Sub', link: '/integrations/exporters/google-cloud-pubsub' },
          { text: 'Google Cloud Storage', link: '/integrations/exporters/google-cloud-storage' },
          { text: 'Kafka', link: '/integrations/exporters/kafka' },
          { text: 'Log', link: '/integrations/exporters/log' },
          { text: 'MongoDB', link: '/integrations/exporters/mongodb' },
          { text: 'OpenTelemetry', link: '/integrations/exporters/opentelemetry' },
          { text: 'PostgreSQL', link: '/integrations/exporters/postgresql' },
          { text: 'Redis', link: '/integrations/exporters/redis' },
          { text: 'Valkey', link: '/integrations/exporters/valkey' },
          { text: 'Webhook', link: '/integrations/exporters/webhook' },
        ],
      },
      {
        text: 'Notifiers',
        collapsed: true,
        items: [
          { text: 'All notifiers', link: '/integrations/notifiers/' },
          { text: 'Discord', link: '/integrations/notifiers/discord' },
          { text: 'Microsoft Teams', link: '/integrations/notifiers/microsoft-teams' },
          { text: 'Slack', link: '/integrations/notifiers/slack' },
          { text: 'Webhook', link: '/integrations/notifiers/webhook' },
        ],
      },
      {
        text: 'OpenFeature and clients',
        collapsed: false,
        items: [
          { text: 'OFREP', link: '/openfeature/ofrep' },
          { text: 'Go', link: '/openfeature/sdk-go' },
          { text: 'Java', link: '/openfeature/sdk-java' },
          { text: '.NET', link: '/openfeature/sdk-dotnet' },
          { text: 'JavaScript (server)', link: '/openfeature/sdk-javascript' },
          { text: 'JavaScript (web)', link: '/openfeature/sdk-javascript-web' },
          { text: 'Python', link: '/openfeature/sdk-python' },
          { text: 'Caching in an SDK', link: '/openfeature/client-caching' },
        ],
      },
      {
        text: 'Tracking and usage',
        collapsed: false,
        items: [
          { text: 'Flag usage tracking', link: '/tracking/flag-usage-tracking' },
          { text: 'Tracking API', link: '/tracking/tracking-api' },
          { text: 'Reading usage', link: '/tracking/reading-usage' },
        ],
      },
      {
        text: 'Go module',
        collapsed: false,
        items: [
          { text: 'Getting started', link: '/go-module/getting-started' },
          { text: 'Configuration', link: '/go-module/configuration' },
          { text: 'Targeting', link: '/go-module/targeting' },
          { text: 'Flag files in Go', link: '/go-module/flagspec' },
          { text: 'Segment stores', link: '/go-module/segment-stores' },
        ],
      },
      {
        text: 'Tooling',
        collapsed: false,
        items: [
          { text: 'CLI overview', link: '/tooling/cli' },
          { text: 'Evaluate flags', link: '/tooling/evaluate' },
          { text: 'Lint flags', link: '/tooling/lint' },
          { text: 'Config', link: '/tooling/config' },
          { text: 'Segment', link: '/tooling/segment' },
          { text: 'Generate a manifest', link: '/tooling/generate' },
        ],
      },
      {
        text: 'Reference',
        collapsed: false,
        items: [
          { text: 'Schema reference', link: '/reference/schema' },
          { text: 'Runbook', link: '/reference/runbook' },
          { text: 'Probes', link: '/reference/probes' },
          { text: 'Observability', link: '/reference/observability' },
          { text: 'Stream limits', link: '/reference/stream-limits' },
          { text: 'Event accelerator', link: '/reference/event-accelerator' },
          { text: 'Connection client settings', link: '/reference/connection-client-settings' },
          { text: 'Live reload', link: '/reference/live-reload' },
          { text: 'Picking up changes', link: '/reference/picking-up-changes' },
          { text: 'Directory as flag source', link: '/reference/directory-flag-source' },
          { text: 'MinIO as a flag source', link: '/reference/minio-retriever' },
          { text: 'MinIO as an export target', link: '/reference/minio-exporter' },
          { text: 'Client compatibility', link: '/reference/client-compatibility' },
          { text: 'Performance', link: '/reference/performance' },
          { text: 'Choosing a segment store', link: '/reference/segments-choosing' },
          { text: 'Segment store setup and outages', link: '/reference/segments-store-setup' },
          { text: 'Segments in Redis', link: '/reference/segments-redis' },
          { text: 'Segments in Valkey', link: '/reference/segments-valkey' },
          { text: 'Segments in MongoDB', link: '/reference/segments-mongodb' },
          { text: 'Static segments: formats', link: '/reference/segments-static-formats' },
          { text: 'Bootstrap file keys and reload', link: '/reference/bootstrap-keys' },
          { text: 'Client caching in detail', link: '/reference/client-caching-details' },
          { text: 'Custom flag source ports', link: '/reference/custom-retriever-ports' },
          { text: 'Custom exporter ports', link: '/reference/custom-exporter-ports' },
          { text: 'Metric renames', link: '/reference/metric-renames' },
          { text: 'Names kept from GO Feature Flag', link: '/reference/rename-to-semaphore' },
        ],
      },
      {
        text: 'Migration',
        collapsed: false,
        items: [
          { text: 'Migrate from GO Feature Flag', link: '/migration/from-go-feature-flag' },
        ],
      },
    ],

    socialLinks: [
      { icon: { svg: blackbirdLogoSvg }, link: 'https://blackbirdworks.dev', ariaLabel: 'BlackbirdWorks' },
      { icon: 'github', link: 'https://github.com/BlackbirdWorks/semaphore' },
    ],

    editLink: {
      pattern: ({ filePath }) => {
        const repoPath = filePath.endsWith('/index.md')
          ? `${filePath.slice(0, -'/index.md'.length)}/README.md`
          : filePath;
        return `https://github.com/BlackbirdWorks/semaphore/edit/main/docs/userguide/${repoPath}`;
      },
      text: 'Edit this page on GitHub',
    },

    footer: {
      message: 'Released under the MIT License.',
      copyright: 'Copyright © 2026 BlackbirdWorks',
    },
  },
});
