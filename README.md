# Rag Of All Trades

[![Image artifact](https://github.com/WikiTeq/rag-of-all-trades/actions/workflows/docker-image.yml/badge.svg)](https://github.com/WikiTeq/rag-of-all-trades/actions/workflows/docker-image.yml)

This project is a complete **RAG (Retrieval-Augmented Generation)** microservice. The service is based on
FastAPI, PGVector, Redis, Celery, and LlamaIndex.

The service is built with extensibility in mind and provides a flexible configuration that allows you to
easily connect to an arbitrary number of data sources with pre-defined ingestion schedules.

## ✨ Features

* Ingestion from S3 buckets with Everything-to-Markdown conversion via [MarkItDown](https://github.com/microsoft/markitdown)
* Ingestion from local directories via [LlamaIndex SimpleDirectoryReader](https://developers.llamaindex.ai/python/framework/module_guides/loading/simpledirectoryreader/)
* Ingestion from MediaWiki with Wiki-to-Markdown conversion via [html2text](https://github.com/Alir3z4/html2text)
* SerpAPI ingestion from Google Search results with customizable queries
* Jira ingestion from Cloud and on-premise instances via JQL queries, with optional comment loading
* Slack ingestion from channels by ID or name/regex pattern, with thread reply support
* GitHub ingestion from repository files and issues via Personal Access Token or GitHub App
* Notion ingestion from pages and databases via a Notion integration token
* Dropbox ingestion — files and folders from Dropbox using the official Dropbox SDK with flexible path and extension filters
* Confluence ingestion from Cloud and Server/Data Center instances via LlamaIndex reader
* BookStack ingestion of shelves, books, chapters, and pages via the REST API
* GitLab ingestion — repository files and issues from self-hosted or cloud GitLab
* Database ingestion from MySQL and PostgreSQL via arbitrary SQL SELECT queries
* Slab knowledge-base ingestion via the Slab GraphQL API, with topic filtering and hierarchy metadata
* Flexible configuration supporting an arbitrary number of connectors
* Built with extensibility in mind, allowing for custom connectors with ease

## 🌐 Connectors included

* S3
* Directory
* MediaWiki
* SerpAPI
* Jira
* Confluence
* Wiki.js
* Web
* Pipedrive
* Box
* Slack
* GitHub
* IMAP
* OneDrive (OneDrive for Business — App authentication)
* Notion
* Dropbox
* BookStack
* Outlook (Microsoft 365 / Entra ID mailboxes via Microsoft Graph)
* GitLab
* Trello
* GitBook
* Database (MySQL + PostgreSQL)
* Fireflies
* ClickUp
* Slab
* Asana

## Embeddings support

* `Local` (running arbitrary embedding models from HuggingFace)
* `OpenRouter`
* `OpenAI`

## Inference support

* `OpenRouter`
* `OpenAI`

## Tech Stack

* FastAPI
* Vector search with `pgvector`
* Celery-based ingestion pipeline
* OpenAI/OpenRouter support for inference and embeddings
* Local LLM support for inference and embeddings
* LlamaIndex-powered RAG Query Engine
* Docker Compose for deployment

## ⚡️Quick Start

* Create a `.env` file based on the `.env.example` file.
  * The defaults are good enough, you just need to put your OpenRouter key into `OPENROUTER_API_KEY`
* If you use OpenAI or a different OpenAI-compatible endpoint, also update the `OPENROUTER_API_BASE` variable
* By default, a single S3 connector is configured; specify your S3 bucket credentials in the `S3_ACCOUNT1_` variables (one bucket per connector instance)
* Create a `config.yaml` file based on the `config.yaml.example` file
  * The defaults are good enough with `openai/gpt-oss-120b:free` used for inference and `sentence-transformers/all-mpnet-base-v2` for embeddings.
  * If you would like to use different models, update the `embedding` and `inference` sections accordingly.
* Run `docker compose up -d --build` to start the service
* Access the API at `:8000`
* Access the API docs at `:8000/docs`

## API Authentication

By default, the API endpoints require no authentication.

To enable Bearer token authorization, set `API_KEY` in your `.env` file:

```dotenv
API_KEY=your-strong-api-key
```

When set, all requests to the API must include the key as a Bearer token:

```http
Authorization: Bearer <API_KEY>
```

Requests without the header or with a wrong token will receive a `401 Unauthorized` response.

## MCP endpoint

The service includes an optional MCP (Model Context Protocol) server at `/mcp/` (trailing slash required).
It is disabled by default and can be enabled via environment variables.

### Enabling MCP

Set the following in your `.env` file:

```dotenv
MCP_ENABLE=1
MCP_API_KEY=your-strong-api-key
```

### Authentication

All MCP requests require a Bearer token in the `Authorization` header:

```http
Authorization: Bearer <MCP_API_KEY>
```

### Transport

The MCP server uses stateless HTTP mode (Streamable HTTP transport), so no
`mcp-session-id` header is required. The endpoint accepts JSON-RPC requests.

### Available tools

* `retrieve_chunks` - top-k retrieval from vector store with optional metadata filters
* `rephrase_chunks` - LLM-based answer generation over top-k retrieved chunks (requires `inference` to be configured)

### Testing with MCP Inspector

You can use the [MCP Inspector](https://github.com/modelcontextprotocol/inspector) to test the MCP endpoint:

```bash
./mcp_inspector.sh
```

This starts the inspector in Docker and prints a URL with pre-filled connection settings.

## Connectors

The service supports multiple data sources, including multiple data sources of the same type, each with its own
ingestion schedule. The connectors to enable are defined via `config.yaml`, and their secrets are defined
in the `.env` file.

### S3 Connector

The S3 connector ingests documents from an S3 bucket and converts them to Markdown format.
Each connector instance targets a single bucket. To ingest multiple buckets, define multiple
connector instances.

```yaml
# config.yaml

sources:
  - type: "s3" # must be s3
    name: "account1" # arbitrary name for the connector, will be stored in metadata
    config:
      endpoint: "${S3_ACCOUNT1_ENDPOINT}" # s3 endpoint
      access_key: "${S3_ACCOUNT1_ACCESS_KEY}" # s3 access key
      secret_key: "${S3_ACCOUNT1_SECRET_KEY}" # s3 secret key
      region: "${S3_ACCOUNT1_REGION}" # s3 region
      use_ssl: "${S3_ACCOUNT1_USE_SSL}" # use ssl for s3 connection, can be True or False
      bucket: "${S3_ACCOUNT1_BUCKET}" # bucket name
      schedules: "${S3_ACCOUNT1_SCHEDULES}" # ingestion interval in seconds i.e. 3600

  - type: "s3"
    name: "account2"
    config:
      ...

  - type: "s3"
    name: "account3"
    config:
      ...
```

```dotenv
# .env

S3_ACCOUNT1_ENDPOINT=https://s3.amazonaws.com
S3_ACCOUNT1_ACCESS_KEY=xxx
S3_ACCOUNT1_SECRET_KEY=xxx
S3_ACCOUNT1_REGION=us-east-1
S3_ACCOUNT1_USE_SSL=True
S3_ACCOUNT1_BUCKET=my-bucket
S3_ACCOUNT1_SCHEDULES=3600
```

### Directory Connector

The directory connector ingests files from a local filesystem directory using LlamaIndex `SimpleDirectoryReader`.
The connector has the following configuration options:

```yaml
# config.yaml

sources:
  - type: "directory"
    name: "local_docs"
    config:
      path: "/data/docs" # required path to directory
      recursive: true # optional, default true
      required_exts: "txt,md,pdf,mp4" # optional, comma-separated extensions; omit to read every supported file
      exclude_hidden: true # optional, default true
      exclude_empty: false # optional, default false
      num_files_limit: 1000 # optional, positive integer
      video_asr_model: "WHISPER_TINY" # optional, Docling Whisper model for video files, default WHISPER_TINY (see Video transcription)
      schedules: "3600"
```

`required_exts` is matched by LlamaIndex `SimpleDirectoryReader`, and the match is case-sensitive:
`.mp4` does not find `talk.MP4`. When `required_exts` is omitted, the connector reads every file in the
directory, including video files (see [Video transcription](#video-transcription)).

### MediaWiki Connector

The MediaWiki connector ingests documents from MediaWiki sites and converts them to Markdown format.
The connector has the following configuration options:

Set `load_semantics: true` on a wiki that has [Semantic MediaWiki](https://www.semantic-mediawiki.org/)
installed to attach each page's semantic properties as document metadata, each under a `smw_`-prefixed
key. The property name is lowercased and spaces are replaced with underscores (e.g. `Assigned editor`
becomes `smw_assigned_editor`) to avoid colliding with the connector's own metadata fields and to give
metadata filters a predictable name to construct. System properties (`_ASK`, `_INST`, `_SKEY`, etc.) and
subobjects are excluded; a single-valued property is stored as a plain value, and a multi-valued
property is stored as a list, filterable via the `/api/v1/query` metadata filter API's `CONTAINS`,
`IN`, and `NIN` operators.

```yaml
# config.yaml

sources:
  - type: "mediawiki"
    name: "wiki1"
    config:
      # Either api_url OR host (+ optional path/scheme)
      # host: "${MEDIAWIKI1_HOST}"
      # path: "/w/"
      # scheme: "https"
      api_url: "${MEDIAWIKI1_API_URL}"
      page_limit: 500
      namespaces: "0"
      filter_redirects: true
      username: "${MEDIAWIKI1_USERNAME}"  # optional, private wikis
      password: "${MEDIAWIKI1_PASSWORD}"
      # Network overrides (optional) — reverse-proxy bypass / custom TLS
      # verify_ssl: true              # set false to skip TLS cert verification
      # resolve_to_ip: "10.0.0.1"     # connect to this IP, keep Host/SNI as hostname
      # user_agent: "MyBot/1.0"       # override HTTP User-Agent
      # custom_headers:               # extra headers on every API request
      #   Authorization: "Bearer token"
      request_delay: 0.1
      load_semantics: false # optional, query Semantic MediaWiki properties per page (default: false)
      schedules: "${MEDIAWIKI1_SCHEDULES}"
```

```dotenv
# .env

MEDIAWIKI1_API_URL=https://en.wikipedia.org/w/api.php
MEDIAWIKI1_SCHEDULES=3600
```

Optional network settings:

| Key | Default | Purpose |
| --- | --- | --- |
| `verify_ssl` | `true` | TLS certificate verification |
| `resolve_to_ip` | unset | Connect to this IP while keeping hostname for Host/SNI (like `curl --resolve`) |
| `user_agent` | mwclient default | Override HTTP `User-Agent` (wins over `custom_headers`) |
| `custom_headers` | unset | Extra HTTP headers on all MediaWiki API requests |


### SerpAPI Connector

The SerpAPI connector ingests documents from Google Search results and converts them to Markdown format.
The connector has the following configuration options:

```yaml
# config.yaml

sources:
  - type: "serpapi"
    name: "serp_ingestion1"
    config:
      api_key: "${SERPAPI1_KEY}"
      queries: "${SERPAPI1_QUERIES}"
      schedules: "${SERPAPI1_SCHEDULES}"

  - type: "serpapi"
    name: "serp_ingestion2"
    config:

  - type: "serpapi"
    name: "serp_ingestion3"
    config:
```

```dotenv
# .env

SERPAPI1_KEY=xxxx
SERPAPI1_QUERIES=aaa
SERPAPI1_SCHEDULES=3600
```

### Web Connector

The Web connector ingests content from web pages using the LlamaIndex `BeautifulSoupWebReader` (URLs mode) or `SitemapReader` (sitemap mode). The two modes are mutually exclusive.

**URLs mode** — scrape a fixed list of pages:

```yaml
- type: web
  name: web1
  config:
    urls:
      - https://example.com/page1
      - https://example.com/page2
    html_to_text: true        # optional, default true
    depth: 0                  # optional, BFS levels to follow from seed URLs (default 0)
    same_domain_only: true    # optional, restrict crawl to seed hosts (default true)
    max_pages: 100            # optional, hard cap on total pages crawled
    schedules: "${WEB1_SCHEDULES}"
```

**Sitemap mode** — discover and scrape URLs from a sitemap.xml:

```yaml
- type: web
  name: web2
  config:
    sitemap_url: https://example.com/sitemap.xml
    include_prefix: "/wiki/"   # optional: only ingest URLs containing this string
    html_to_text: true         # optional, default true
    schedules: "${WEB2_SCHEDULES}"
```

> **Note:** `exclude_prefix` and sitemap index (`<sitemapindex>`) are not supported in this iteration — the underlying `SitemapReader` only supports include-style filtering and flat sitemaps.

**.env variables:**

```dotenv
WEB1_SCHEDULES=60
WEB2_SCHEDULES=60
```

No other credentials are required for public web pages.

### Slab Connector

The Slab connector ingests posts from a [Slab](https://slab.com/) knowledge base via the Slab GraphQL API.
Metadata collected per post includes: `url`, `title`, `topic_id`, `topic_name`, `topic_parent_id`, `topic_parent_name`, `topic_ancestors`.

When `topic_ids` is configured, only posts belonging to those topics are ingested.
When omitted, all organisation posts are fetched using cursor-based pagination.

Post content is stored by Slab as Quill Delta JSON. The connector renders it to HTML with [quill-delta](https://pypi.org/project/quill-delta/) and converts that to Markdown with MarkItDown, so headings, emphasis, links and lists are kept. Code blocks and embeds such as dividers are not preserved.

> **Plan requirement:** Slab's API and webhooks are only available on the Business or Enterprise plan
> ([Slab developer tools docs](https://help.slab.com/en/articles/6545629-developer-tools-api-webhooks)).
> On the Free plan, this connector cannot be used. Instead, use Slab's
> [full export](https://help.slab.com/en/articles/2271952-export-or-download-your-content) feature to
> download all pages as Markdown, then ingest the exported files with the [Directory Connector](#directory-connector).

```yaml
# config.yaml

sources:
  - type: "slab"
    name: "slab1"
    config:
      api_token: "${SLAB1_API_TOKEN}"
      # topic_ids: "topic_abc123,topic_def456"  # optional
      max_retries: 3      # optional, default 3
      retry_delay: 2      # optional, seconds between retries (default 2)
      search_batch_size: 100  # optional, posts per search page (default 100)
      schedules: "${SLAB1_SCHEDULES}"
```

```dotenv
# .env

SLAB1_API_TOKEN=your-slab-api-token
SLAB1_SCHEDULES=3600
```

### Jira Connector

The Jira connector ingests issues from Jira Cloud or on-premise (Server/Data Center) instances using a
JQL query. Issue content (summary + description) is converted to Markdown. Metadata collected per issue
includes: id, title, url, status, assignee, reporter, labels, project, priority, issue type

Supports two authentication modes:
- **Basic auth** (`auth_type: basic`) — email + API token, for Jira Cloud
- **Personal Access Token** (`auth_type: token`) — PAT as Bearer header, for Jira Server / Data Center

Descriptions and comments are read through the Jira REST API v3, which returns Atlassian Document Format
(ADF). ADF is converted to Markdown with [pyadf](https://pypi.org/project/pyadf/): headings, lists, tables,
links and code blocks keep their structure. If pyadf rejects a document (for example one with a
`decisionList` node), the connector logs a warning and indexes its plain text instead. Jira Server / Data
Center has no v3 API: set `rest_api_version: "2"` for those instances.

**Getting an API token (Jira Cloud):** log in as the account the connector should run as,
open https://id.atlassian.com/manage-profile/security/api-tokens and select **Create API
token** (without scopes). Give it a descriptive name, choose an expiration date (at most
one year) and copy the token. Use it as `api_token`, with that account's email as `email`
for `auth_type: basic`.

```yaml
# config.yaml

sources:
  - type: "jira"
    name: "jira1"
    config:
      server_url: "${JIRA1_SERVER_URL}"
      auth_type: "basic"              # "basic" or "token"
      email: "${JIRA1_EMAIL}"         # required for auth_type=basic
      api_token: "${JIRA1_API_TOKEN}"
      jql: "${JIRA1_JQL}"
      max_results: 50                 # optional, default 50
      schedules: "${JIRA1_SCHEDULES}"
      # Optional: load top N comments per issue
      load_comments: false            # optional, default false
      max_comments: 10                # optional, default 10
      rest_api_version: "3"           # optional, "3" (default, Jira Cloud) or "2" (Server / Data Center)
```

```dotenv
# .env

# Jira Cloud (basic auth)
JIRA1_SERVER_URL=https://your-org.atlassian.net
JIRA1_EMAIL=your-email@example.com
JIRA1_API_TOKEN=your-api-token
JIRA1_JQL=project = MYPROJECT ORDER BY updated DESC
JIRA1_SCHEDULES=3600

# Jira Server / Data Center (Personal Access Token)
# JIRA1_SERVER_URL=https://jira.your-company.com
# JIRA1_API_TOKEN=your-personal-access-token
# (set auth_type: "token" in config.yaml; email is not needed)
```

### Pipedrive Connector

The Pipedrive connector ingests CRM records from Pipedrive using the REST API v1. Supports activities,
deals, notes, organizations, persons, products, projects, leads, tasks, and mails. Metadata collected
per record includes type-specific fields such as linked entities, pipeline/stage names, assignees,
authors, and timestamps.

```yaml
# config.yaml

sources:
  - type: "pipedrive"
    name: "pipedrive1"
    config:
      api_token: "${PIPEDRIVE1_API_TOKEN}"
      schedules: "${PIPEDRIVE1_SCHEDULES}"
      # load_types:           # optional: which entity types to load (default: all)
      #   - activities
      #   - deals
      #   - notes
      #   - organizations
      #   - persons
      #   - products
      #   - projects
      #   - leads
      #   - tasks
      #   - mails
      # max_items: 500        # optional, global per-entity limit (default: unlimited)
      # request_delay: 1      # optional, seconds between API requests (default: 0)
      # max_retries: 3        # optional, retries on failure (default: 1)
```

```dotenv
# .env

PIPEDRIVE1_API_TOKEN=your-pipedrive-api-token
PIPEDRIVE1_SCHEDULES=3600
```

### SharePoint Connector

The SharePoint connector ingests files from SharePoint document libraries or site pages using the
LlamaIndex SharePoint reader. Authentication is via Microsoft Entra ID (client credentials).
File content is stored as the plain text the reader extracts (metadata `format: text`); it is not converted to Markdown.
Page content is converted from the page HTML to Markdown (metadata `format: markdown`). The reader's own page text
contains raw web-part JSON, so the connector fetches the HTML of each page (one extra Graph request per page).
Content that exists only in web-part attributes, such as a link or title of a web part without visible text, is not
extracted. If the HTML cannot be fetched or converted, the connector skips the page and keeps its previous embeddings.

Supports two modes:
- **File mode** (`sharepoint_type: file`, default): load files from a drive/folder
- **Page mode** (`sharepoint_type: page`): load SharePoint site pages

```yaml
# config.yaml

sources:
  # Loading files from a SharePoint drive
  - type: "sharepoint"
    name: "sharepoint1"
    config:
      client_id: "${SHAREPOINT1_CLIENT_ID}"
      client_secret: "${SHAREPOINT1_CLIENT_SECRET}"
      tenant_id: "${SHAREPOINT1_TENANT_ID}"
      # sharepoint_site_id can be provided instead of sharepoint_site_name
      sharepoint_site_name: "MySite"
      # sharepoint_host_name and sharepoint_relative_url are passed through to
      # the reader but do NOT replace sharepoint_site_name / sharepoint_site_id
      # for site lookup. At least one of site_name or site_id is required.
      # sharepoint_host_name: "contoso.sharepoint.com"
      # sharepoint_relative_url: "sites/YourSiteName"
      # sharepoint_folder_id can be provided instead of sharepoint_folder_path
      sharepoint_folder_path: "Documents/Reports"
      sharepoint_type: "file"                   # "file" (default) or "page"
      recursive: true                           # see "Known limitation" below
      transcribe_videos: false                  # optional, default false, see "Video transcription" below
      max_video_mb: 500                         # optional, default 500, largest video in MiB
      schedules: "${SHAREPOINT1_SCHEDULES}"

  # Loading SharePoint site pages
  - type: "sharepoint"
    name: "sharepoint2"
    config:
      client_id: "${SHAREPOINT2_CLIENT_ID}"
      client_secret: "${SHAREPOINT2_CLIENT_SECRET}"
      tenant_id: "${SHAREPOINT2_TENANT_ID}"
      sharepoint_site_name: "TeamSite"
      sharepoint_type: "page"
      schedules: "${SHAREPOINT2_SCHEDULES}"
```

```dotenv
# .env

SHAREPOINT1_CLIENT_ID=your-azure-app-client-id
SHAREPOINT1_CLIENT_SECRET=your-azure-app-client-secret
SHAREPOINT1_TENANT_ID=your-azure-tenant-id
SHAREPOINT1_SCHEDULES=3600

SHAREPOINT2_CLIENT_ID=your-azure-app-client-id
SHAREPOINT2_CLIENT_SECRET=your-azure-app-client-secret
SHAREPOINT2_TENANT_ID=your-azure-tenant-id
SHAREPOINT2_SCHEDULES=3600
```

> **Known limitation:** `recursive: false` only takes effect when `sharepoint_folder_path` is also set.
> Without it (listing from the drive root), the upstream `llama-index-readers-microsoft-sharepoint`
> reader always traverses subfolders, whatever the `recursive` value. This is an upstream bug
> ([run-llama/llama_index#22320](https://github.com/run-llama/llama_index/issues/22320)).

### Box Connector

The Box connector ingests files from Box cloud storage using the [LlamaIndex Box reader](https://llamahub.ai/l/readers/llama-index-readers-box).
It supports CCG and JWT authentication, folder-based ingestion, file-ID-based ingestion, full-text content search, and metadata-based search.
One or more ingestion modes can be combined in a single source.

**Ingestion modes** (at least one required):

| Mode | Config keys |
|---|---|
| Folder | `folder_id`, `is_recursive` |
| File IDs | `file_ids` |
| Content search | `search_query`, `search_file_extensions`, `search_ancestor_folder_ids` |
| Metadata search | `metadata_template`, `metadata_ancestor_folder_id`, `metadata_query`, `metadata_query_params` |

**CCG auth (default)** — Client Credentials Grant, enterprise or user-level:

```yaml
# config.yaml

sources:
  - type: "box"
    name: "box1"
    config:
      box_client_id: "${BOX1_CLIENT_ID}"
      box_client_secret: "${BOX1_CLIENT_SECRET}"
      box_enterprise_id: "${BOX1_ENTERPRISE_ID}"  # required unless box_user_id is set
      # box_user_id: "${BOX1_USER_ID}"            # optional: user-level CCG access
      folder_id: "0"       # ingest root folder
      is_recursive: true   # optional, default false
      schedules: "${BOX1_SCHEDULES}"
```

```dotenv
# .env

BOX1_CLIENT_ID=your-box-app-client-id
BOX1_CLIENT_SECRET=your-box-app-client-secret
BOX1_ENTERPRISE_ID=your-box-enterprise-id
BOX1_SCHEDULES=3600
```

**JWT auth** — for server-side authentication with a private key:

```yaml
# config.yaml

sources:
  - type: "box"
    name: "box2"
    config:
      box_client_id: "${BOX2_CLIENT_ID}"
      box_client_secret: "${BOX2_CLIENT_SECRET}"
      auth_type: "jwt"
      box_jwt_key_id: "${BOX2_JWT_KEY_ID}"
      box_private_key: "${BOX2_PRIVATE_KEY}"
      box_private_key_passphrase: "${BOX2_PRIVATE_KEY_PASSPHRASE}"
      box_enterprise_id: "${BOX2_ENTERPRISE_ID}"  # optional for JWT
      file_ids: "${BOX2_FILE_IDS}"
      schedules: "${BOX2_SCHEDULES}"
```

```dotenv
# .env

BOX2_CLIENT_ID=your-box-app-client-id2
BOX2_CLIENT_SECRET=your-box-app-client-secret2
BOX2_ENTERPRISE_ID=your-box-enterprise-id2
BOX2_JWT_KEY_ID=your-jwt-public-key-id
BOX2_PRIVATE_KEY=-----BEGIN RSA PRIVATE KEY-----\n...\n-----END RSA PRIVATE KEY-----
BOX2_PRIVATE_KEY_PASSPHRASE=your-passphrase
BOX2_FILE_IDS=123,456
BOX2_SCHEDULES=3600
```

### Slack Connector

The Slack connector ingests messages from Slack channels. Each message and each thread reply is
ingested as an individual item. Channels can be specified by ID or resolved via name/regex patterns.

Create (or reuse) a Slack app in the target workspace and issue a bot token (`xoxb-...`)
for it. Authentication requires a Slack bot token with the following scopes: `channels:history`, `groups:history`, `channels:read`, `groups:read`, `users:read`. Invite the bot to each target channel (`/invite @YourBot`) — the bot can only read channels it has joined.

```yaml
# config.yaml

sources:
  - type: "slack"
    name: "slack1"
    config:
      token: "${SLACK1_TOKEN}"
      channel_ids: "${SLACK1_CHANNEL_IDS}"           # comma-separated channel IDs
      schedules: "${SLACK1_SCHEDULES}"

  # Using channel name patterns instead of IDs:
  - type: "slack"
    name: "slack2"
    config:
      token: "${SLACK2_TOKEN}"
      channel_patterns: "${SLACK2_CHANNEL_PATTERNS}" # comma-separated names or regex, e.g. "general,^dev.*"
      channel_types: "public_channel,private_channel" # optional, default public_channel,private_channel
      earliest_date: "2024-01-01"                    # optional
      latest_date: "2025-01-01"                      # optional, requires earliest_date
      schedules: "${SLACK2_SCHEDULES}"
```

```dotenv
# .env

SLACK1_TOKEN=xoxb-your-bot-token
SLACK1_CHANNEL_IDS=C0123456789,C9876543210
SLACK1_CHANNEL_PATTERNS=general,^dev.*
SLACK1_SCHEDULES=3600
SLACK2_TOKEN=xoxb-your-second-bot-token
SLACK2_CHANNEL_PATTERNS=^marketing.*,^sales.*
SLACK2_SCHEDULES=3600
```

> `channel_ids` and `channel_patterns` are mutually exclusive. `latest_date` requires `earliest_date`.

### IMAP Connector

The IMAP connector ingests emails from any IMAP-capable mail server (Gmail, Outlook, self-hosted, etc.)
via implicit TLS (IMAP4_SSL) or STARTTLS. Each email becomes a document with the subject as the title
and the parsed body as content. Metadata collected per email includes: subject, from, to, cc, bcc, date,
mailbox, message\_id.

Deduplication is based on the `Message-ID` header (cross-mailbox safe). Falls back to mailbox+UID when
`Message-ID` is absent.

Server certificates are always verified (hostname + trust chain) — self-signed certificates will be
rejected unless the server's CA is trusted by the environment running the connector.

```yaml
# config.yaml

sources:
  - type: "imap"
    name: "imap1"
    config:
      host: "${IMAP1_HOST}"
      port: 993                     # optional, default 993 (IMAPS), or 143 when use_starttls is set
      username: "${IMAP1_USERNAME}"
      password: "${IMAP1_PASSWORD}" # app-specific password for Gmail
      mailboxes: "${IMAP1_MAILBOXES}" # optional, comma-separated; remove this line (not just the env var) to ingest all mailboxes
      since: "2024-01-01"            # optional, only ingest messages on or after this date (YYYY-MM-DD)
      use_starttls: false            # optional, default false; connect plaintext then upgrade via STARTTLS instead of implicit TLS
      schedules: "${IMAP1_SCHEDULES}"
      #request_delay: 0  # optional, seconds between items; raise for rate-limited providers (e.g. Gmail)
```

```dotenv
# .env

IMAP1_HOST=imap.gmail.com
IMAP1_USERNAME=your-email@gmail.com
IMAP1_PASSWORD=your-app-specific-password
IMAP1_MAILBOXES=INBOX,Sent
IMAP1_SCHEDULES=3600
```

### OneDrive Connector

The OneDrive connector ingests files from Microsoft OneDrive for Business (Microsoft 365) using App
authentication (client credentials). Files can be selected by folder ID, folder path, file IDs, or file
paths. Recursive subfolder traversal and MIME type filtering are supported.

> **Note:** Only OneDrive for Business is supported. OneDrive Personal accounts are not supported.

The Azure app registration needs the **application** permission `Files.Read.All` with admin consent
granted. Without it, Graph API calls fail with a 403 error.

```yaml
# config.yaml

sources:
  - type: "onedrive"
    name: "onedrive1"
    config:
      client_id: "${ONEDRIVE1_CLIENT_ID}"
      client_secret: "${ONEDRIVE1_CLIENT_SECRET}"
      tenant_id: "${ONEDRIVE1_TENANT_ID}"
      userprincipalname: "${ONEDRIVE1_USER_PRINCIPAL_NAME}"
      folder_path: "Documents/Reports"  # optional: hardcode directly in config
      folder_id:                        # optional: OneDrive folder ID
      file_ids:                         # optional: comma-separated file IDs
      file_paths:                       # optional: comma-separated file paths
      mime_types:                       # optional: comma-separated MIME types to filter
      recursive: true                   # optional, default true
      max_file_size_mb: 50              # optional, default 50; files larger than this are skipped
      schedules: "${ONEDRIVE1_SCHEDULES}"
```

```dotenv
# .env

ONEDRIVE1_CLIENT_ID=your-azure-app-client-id
ONEDRIVE1_CLIENT_SECRET=your-azure-app-client-secret
ONEDRIVE1_TENANT_ID=your-azure-tenant-id
ONEDRIVE1_USER_PRINCIPAL_NAME=user@your-org.onmicrosoft.com
ONEDRIVE1_SCHEDULES=3600
```

### GitHub Connector

The GitHub connector ingests repository files and optionally issues from a GitHub repository.
Files can be filtered by extension and directory. Authentication supports a Personal Access Token
or GitHub App credentials. The `1` suffix in variable names (e.g. `GITHUB1_*`) supports multiple
GitHub connector instances.

```yaml
# config.yaml

sources:
  - type: "github"
    name: "github1"
    config:
      personal_token: "${GITHUB1_PERSONAL_TOKEN}"
      # GitHub App auth (mutually exclusive with personal_token):
      #github_app_id: "${GITHUB1_APP_ID}"
      #github_app_installation_id: "${GITHUB1_APP_INSTALLATION_ID}"
      #github_app_private_key: "${GITHUB1_APP_PRIVATE_KEY}"
      owner: "${GITHUB1_OWNER}"
      repo: "${GITHUB1_REPO}"
      branch: "main"                    # optional, default "main" (mutually exclusive with commit_sha)
      #commit_sha: ""                   # optional (mutually exclusive with branch)
      include_extensions: "md,py"       # optional, comma-separated (mutually exclusive with exclude_extensions)
      #exclude_extensions: ""           # optional (mutually exclusive with include_extensions)
      #include_directories: ""          # optional, comma-separated (mutually exclusive with exclude_directories)
      #exclude_directories: ""          # optional (mutually exclusive with include_directories)
      include_issues: false             # optional, default false
      #include_issues_labels: ""        # optional, comma-separated (mutually exclusive with exclude_issues_labels)
      #exclude_issues_labels: ""        # optional (mutually exclusive with include_issues_labels)
      concurrent_requests: 5            # optional, default 5
      schedules: "${GITHUB1_SCHEDULES}"
```

```dotenv
# .env

GITHUB1_PERSONAL_TOKEN=your-personal-access-token
# GitHub App auth (alternative to personal token):
#GITHUB1_APP_ID=
#GITHUB1_APP_INSTALLATION_ID=
#GITHUB1_APP_PRIVATE_KEY=
GITHUB1_OWNER=your-org-or-username
GITHUB1_REPO=your-repo-name
GITHUB1_SCHEDULES=3600
```

### GitLab Connector

The GitLab connector ingests repository files and optionally issues from a GitLab project.
Uses [LlamaIndex GitLab readers](https://llamahub.ai/l/readers/llama-index-readers-gitlab) for all
discovery and content fetching. Supports both GitLab.com and self-hosted instances via a Personal
Access Token with the `read_api` scope — it covers both the repository files and issues APIs that this
connector uses.

> **Known limitation:** `GitLabRepositoryReader.load_data()` re-downloads all repository file content on
> every scheduled run; ROAT's vector checksum skip does not reduce GitLab API calls for the files
> connector. This is a limitation of the underlying LlamaIndex reader, not this connector, for the
> current iteration.

```yaml
# config.yaml

sources:
  - type: "gitlab"
    name: "gitlab1"
    config:
      gitlab_url: "${GITLAB1_URL}"        # e.g. https://gitlab.com
      personal_token: "${GITLAB1_TOKEN}"
      project_id: 12345678               # integer project ID, required
      ref: "main"                        # optional, branch/tag/commit, default "main"
      #path: "docs"                      # optional, limit to sub-directory
      #file_path: "README.md"            # optional, single file only
      recursive: true                    # optional, default true
      files_iterator: true               # optional, use iterator pagination to fetch all files (default true); set to false to limit to 20 files (GitLab API default page size)
      include_issues: false              # optional, default false
      schedules: "${GITLAB1_SCHEDULES}"

  # With issue ingestion and filters:
  #- type: "gitlab"
  #  name: "gitlab2"
  #  config:
  #    gitlab_url: "${GITLAB2_URL}"
  #    personal_token: "${GITLAB2_TOKEN}"
  #    project_id: 87654321
  #    include_issues: true
  #    issues_state: "opened"            # opened/closed/all, default "opened"
  #    issues_labels: "bug,feature"      # optional, comma-separated
  #    issues_assignee: "username"       # optional
  #    issues_author: "username"         # optional
  #    issues_milestone: "v2.0"          # optional
  #    issues_search: "keyword"          # optional
  #    issues_get_all: true              # optional, fetch all pages, default true; set to false to limit to 20 issues (GitLab API default page size)
  #    issues_scope: "created_by_me"     # optional: created_by_me/assigned_to_me/all
  #    issues_type: "issue"              # optional: issue/incident/test_case/task
  #    issues_confidential: false        # optional
  #    issues_non_archived: true         # optional
  #    issues_iids: [1, 2, 3]            # optional, filter by specific issue IIDs; a YAML list or a comma-separated string ("1,2,3") both work
  #    issues_created_after: "2024-01-01T00:00:00Z"   # optional, ISO-8601
  #    issues_created_before: "2024-12-31T23:59:59Z"  # optional, ISO-8601
  #    issues_updated_after: "2024-01-01T00:00:00Z"   # optional, ISO-8601
  #    issues_updated_before: "2024-12-31T23:59:59Z"  # optional, ISO-8601
  #    schedules: "${GITLAB2_SCHEDULES}"
```

```dotenv
# .env

GITLAB1_URL=https://gitlab.com
GITLAB1_TOKEN=glpat-xxxxxxxxxxxxxxxxxxxx
GITLAB1_SCHEDULES=3600
```

### Confluence Connector

The Confluence connector ingests pages from Atlassian Confluence Cloud or Server / Data Center using the
[LlamaIndex Confluence reader](https://llamahub.ai/l/readers/llama-index-readers-confluence).
Metadata collected per page includes: page_id, title, url, space_key.

Exactly one discovery mode is required per source:
- `space_key` — all pages in a space
- `page_ids` — comma-separated list of specific page IDs
- `page_label` — all pages with a given label
- `cql` — arbitrary CQL query
- `folder_id` — all pages inside a folder

Supported auth (mutually exclusive):
- `api_token` alone — Bearer token (Server / Data Center PAT, requires `cloud: false`)
- `username` + `api_token` — basic auth (Cloud: email + API token)
- `username` + `password` — basic auth (Server / Data Center)
- `oauth2` — Atlassian OAuth 2.0 dict: `{client_id: "...", token: {access_token: "...", token_type: "..."}}`
- `cookies` — browser session cookies dict (e.g. exported via `atlassian.utils.parse_cookie_file()`)

```yaml
# config.yaml

sources:
  - type: "confluence"
    name: "confluence1"
    config:
      base_url: "${CONFLUENCE1_BASE_URL}"           # e.g. https://yoursite.atlassian.net/wiki
      # Auth: use api_token (recommended for Cloud) OR username+password (Server/Data Center)
      username: "${CONFLUENCE1_USERNAME}"           # optional
      api_token: "${CONFLUENCE1_API_TOKEN}"         # mutually exclusive with password
      # password: "${CONFLUENCE1_PASSWORD}"         # mutually exclusive with api_token
      cloud: true                                   # true for Cloud, false for Server/DC (default true)
      # Discovery mode: exactly one of the following is required
      space_key: "${CONFLUENCE1_SPACE_KEY}"         # load all pages from a space
      # page_ids: "${CONFLUENCE1_PAGE_IDS}"         # comma-separated page IDs
      # page_label: "${CONFLUENCE1_PAGE_LABEL}"     # pages with a given label
      # cql: "${CONFLUENCE1_CQL}"                   # CQL query
      # folder_id: "${CONFLUENCE1_FOLDER_ID}"       # pages inside a folder
      page_status: "current"                        # optional; filter by status (space_key mode only)
      include_children: false                       # optional; recurse into children (page_ids mode only)
      max_pages: 50                                 # optional, default 50
      schedules: "${CONFLUENCE1_SCHEDULES}"
```

```dotenv
# .env

CONFLUENCE1_BASE_URL=https://your-org.atlassian.net/wiki
CONFLUENCE1_USERNAME=your-email@example.com
CONFLUENCE1_API_TOKEN=your-api-token
CONFLUENCE1_SPACE_KEY=ENG
CONFLUENCE1_SCHEDULES=3600
```

### Notion Connector

The Notion connector ingests pages and database entries from a Notion workspace using a Notion integration token.
Pages can be selected explicitly by ID, by database, or all accessible pages are ingested when neither is specified.

```yaml
# config.yaml

sources:
  - type: "notion"
    name: "notion1"
    config:
      integration_token: "${NOTION1_INTEGRATION_TOKEN}"
      page_ids: "${NOTION1_PAGE_IDS}"          # optional: comma-separated page IDs
      database_ids: "${NOTION1_DATABASE_IDS}"  # optional: comma-separated database IDs
      request_delay: 0.3                       # optional: delay between API calls in seconds
      schedules: "${NOTION1_SCHEDULES}"
```

```dotenv
# .env

NOTION1_INTEGRATION_TOKEN=secret_your-notion-integration-token
NOTION1_PAGE_IDS=page-id-1,page-id-2
NOTION1_DATABASE_IDS=database-id-1
NOTION1_SCHEDULES=3600
```

### Dropbox Connector

The Dropbox connector ingests files from Dropbox using the [official Dropbox Python SDK](https://pypi.org/project/dropbox/).
Supports ingesting from specific paths or the entire account root, with optional extension and directory filters.
Content is extracted with [MarkItDown](https://github.com/microsoft/markitdown) and falls back to raw text.

Authentication requires a [Dropbox access token](https://www.dropbox.com/developers/apps) with `files.content.read` and `files.metadata.read` scopes.

```yaml
# config.yaml

sources:
  - type: "dropbox"
    name: "dropbox1"
    config:
      access_token: "${DROPBOX1_ACCESS_TOKEN}"
      # Paths to ingest (optional). If omitted, ingests everything from root recursively.
      paths:
        - "/Documents/Engineering"
        - "/Shared/Wiki"
      # Extension filters (mutually exclusive, optional):
      #include_extensions: "md,docx,pdf"   # only these extensions
      #exclude_extensions: "png,jpg,gif"   # all except these
      # Directory name filters (mutually exclusive, optional):
      #include_directories: "source,docs"  # only these folder names
      #exclude_directories: "archive,tmp"  # all except these folder names
      schedules: "${DROPBOX1_SCHEDULES}"
```

```dotenv
# .env

DROPBOX1_ACCESS_TOKEN=sl.xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
DROPBOX1_SCHEDULES=3600
```

### BookStack Connector

Ingests shelves, books, chapters, and pages from a [BookStack](https://www.bookstackapp.com/) instance using the BookStack REST API.

```yaml
# config.yaml

sources:
  - type: "bookstack"
    name: "bookstack1"
    config:
      base_url: "${BOOKSTACK1_BASE_URL}"
      token_id: "${BOOKSTACK1_TOKEN_ID}"
      token_secret: "${BOOKSTACK1_TOKEN_SECRET}"
      item_types:              # optional, default: pages
        - "shelves"
        - "books"
        - "chapters"
        - "pages"
      schedules: "${BOOKSTACK1_SCHEDULES}"
```

```dotenv
# .env

BOOKSTACK1_BASE_URL=https://wiki.example.com
BOOKSTACK1_TOKEN_ID=your-token-id-here
BOOKSTACK1_TOKEN_SECRET=your-token-secret-here
BOOKSTACK1_SCHEDULES=3600
```

### Outlook Connector

The Outlook connector ingests emails from a Microsoft 365 mailbox via the Microsoft Graph API.
Authenticates directly against Microsoft Entra ID using the OAuth2 client credentials flow
(app-only, non-interactive) and fetches messages via Graph.

> **Note:** Client credentials authentication (app-only flow) is only supported for
> **Microsoft 365 / Entra ID work or school accounts**. Personal Microsoft accounts are not supported.
> Requires an Azure app registration with `Mail.Read` application permission and admin consent.

```yaml
# config.yaml

sources:
  - type: "outlook"
    name: "outlook1"
    config:
      client_id: "${OUTLOOK1_CLIENT_ID}"
      client_secret: "${OUTLOOK1_CLIENT_SECRET}"
      tenant_id: "${OUTLOOK1_TENANT_ID}"
      user_email: "${OUTLOOK1_USER_EMAIL}"
      folder: "Inbox"           # optional, default Inbox; custom display names are resolved automatically
      num_mails: 100            # optional, default 10
      html_to_text: true        # optional, default true; set to false to keep raw HTML email bodies
      schedules: "${OUTLOOK1_SCHEDULES}"
```

```dotenv
# .env

OUTLOOK1_CLIENT_ID=your-azure-app-client-id
OUTLOOK1_CLIENT_SECRET=your-azure-app-client-secret
OUTLOOK1_TENANT_ID=your-azure-tenant-id
OUTLOOK1_USER_EMAIL=user@company.onmicrosoft.com
OUTLOOK1_SCHEDULES=3600
```

### Trello Connector

The Trello connector ingests cards from Trello boards using the `py-trello` SDK.
Optionally loads card comments (newest first, up to `max_comments`).

Metadata collected per card: `card_id`, `card_title`, `board_id`, `board_name`, `url`, `labels`,
`due_date`, `creation_date`, `list_id`, `list_name`.

```yaml
# config.yaml

sources:
  - type: "trello"
    name: "trello1"
    config:
      api_key: "${TRELLO1_API_KEY}"
      api_token: "${TRELLO1_API_TOKEN}"
      #board_ids: "${TRELLO1_BOARD_IDS}"  # optional, comma-separated; omit to ingest all boards
      load_comments: false                # optional, default false
      max_comments: 10                    # optional, default 10
      schedules: "${TRELLO1_SCHEDULES}"
```

```dotenv
# .env

TRELLO1_API_KEY=your-trello-api-key
TRELLO1_API_TOKEN=your-trello-api-token
#TRELLO1_BOARD_IDS=boardid1,boardid2
TRELLO1_SCHEDULES=3600
```

### GitBook Connector

Ingests pages from [GitBook](https://www.gitbook.com/) spaces via the GitBook REST API.

```yaml
# config.yaml

sources:
  - type: "gitbook"
    name: "gitbook1"
    config:
      api_token: "${GITBOOK1_API_TOKEN}"
      schedules: "${GITBOOK1_SCHEDULES}"
      # space_ids:                   # optional; if omitted, all accessible spaces are ingested
      #   - "space_abc123"
```

```dotenv
# .env

GITBOOK1_API_TOKEN=your-gitbook-api-token
GITBOOK1_SCHEDULES=3600
```

### Database Connector

The Database connector ingests rows from MySQL or PostgreSQL databases by executing a pre-configured SQL
SELECT query. Each row becomes a document in the vector store.

**Required columns** — the query **must** return these four columns:

| Column | Description |
|---|---|
| `id` | Unique row identifier (used as document ID) |
| `title` | Human-readable name of the item |
| `updated_at` | Last modification timestamp (ISO-8601 string or datetime) |
| `content` | Main text body to embed |

Additional columns can be stored in document metadata via `metadata_columns`.

Supports both **PostgreSQL** (via `psycopg` / `psycopg2`) and **MySQL** (via `pymysql`) using standard
SQLAlchemy connection strings.

```yaml
# config.yaml

sources:
  - type: "database"
    name: "postgres1"
    config:
      type: "postgres"                              # "postgres" or "mysql"
      connection_string: "${DB_POSTGRES1_CONNECTION_STRING}"
      # Required columns: id, title, updated_at, content
      query: "SELECT id, title, updated_at, content, author, year FROM books LIMIT 100"
      metadata_columns: "author,year"               # optional: extra columns in metadata
      schedules: "${DB_POSTGRES1_SCHEDULES}"

  - type: "database"
    name: "mysql1"
    config:
      type: "mysql"
      connection_string: "${DB_MYSQL1_CONNECTION_STRING}"
      query: "SELECT id, title, updated_at, content FROM articles"
      schedules: "${DB_MYSQL1_SCHEDULES}"
```

```dotenv
# .env

# PostgreSQL
DB_POSTGRES1_CONNECTION_STRING=postgresql+psycopg2://user:pass@localhost/mydb
DB_POSTGRES1_SCHEDULES=3600

# MySQL
DB_MYSQL1_CONNECTION_STRING=mysql+pymysql://user:pass@localhost/mydb
DB_MYSQL1_SCHEDULES=3600
```

### Fireflies Connector

The Fireflies connector ingests meeting transcripts from [Fireflies.ai](https://fireflies.ai) via its
GraphQL API. Document content is composed from the transcript summary (overview, outline/sentences, notes).
Metadata collected per transcript includes: title, host_email, organizer_email, participants, date,
transcript_url, duration, meeting_link, speakers, keywords, gist, action_items.

```yaml
# config.yaml

sources:
  - type: "fireflies"
    name: "fireflies1"
    config:
      api_key: "${FIREFLIES_API_KEY}"
      schedules: "${FIREFLIES_SCHEDULES}"
      filter_keyword: ""            # optional, filter by title keyword
      filter_fromDate: ""           # optional, ISO 8601 e.g. 2024-01-01T00:00:00.000Z
      filter_toDate: ""             # optional, ISO 8601
      filter_hostEmail: ""          # optional, filter by host email
      filter_organizers: ""         # optional, filter by organizer email(s), comma-separated
      filter_channel_id: ""         # optional, filter by channel ID
      max_items: 100                # optional, default 100
```

```dotenv
# .env

FIREFLIES_API_KEY=your-fireflies-api-key
FIREFLIES_SCHEDULES=3600
```

### Wiki.js Connector

The Wiki.js connector ingests pages from a self-hosted [Wiki.js](https://js.wiki/) instance via the
GraphQL API. The `markdown`, `html` and `asciidoc` content types are handled; HTML and the rendered HTML of
asciidoc pages are automatically converted to Markdown. Metadata collected per page includes: page_id, path,
locale, title, url, created_at, updated_at, tags, is_published.

> **Only Wiki.js v2 is supported.** Wiki.js v3 replaces the GraphQL API with a REST API, so this connector
> does not work with v3.

The API token requires three permission scopes:

- `read:pages` — required for `pages.list` (page discovery and metadata)
- `manage:pages` (or `delete:pages`) — required by the Wiki.js `pages.single` resolver, see [requarks/wiki#8065](https://github.com/requarks/wiki/discussions/8065)
- `read:source` — required for `Page.content` (page body)

The group of the API key also needs a page rule that grants `read:pages` and `manage:pages` (or `delete:pages`) on the pages to ingest. To ingest all pages, use the match type **Path Starts With** with an empty path. Without a matching rule, Wiki.js lists no pages or rejects every page fetch.

```yaml
# config.yaml

sources:
  - type: "wikijs"
    name: "wikijs1"
    config:
      base_url: "${WIKIJS1_BASE_URL}"
      api_token: "${WIKIJS1_API_TOKEN}"   # needs read:pages, read:source and manage:pages (or delete:pages) scopes
      schedules: "${WIKIJS1_SCHEDULES}"
      # Optional filters:
      # paths:                            # ingest only pages under these path prefixes
      #   - "/engineering"
      #   - "/product"
      # tags: "public"                    # server-side tag filter (comma-separated)
      # locale: "en"                      # server-side locale filter
      # include_unpublished: false        # default false
```

```dotenv
# .env

WIKIJS1_BASE_URL=https://wiki.example.com
WIKIJS1_API_TOKEN=your-wikijs-api-token
WIKIJS1_SCHEDULES=3600
```

### ClickUp Connector

The ClickUp connector ingests tasks from a ClickUp Workspace using the ClickUp API v2 directly.
It ingests the whole Workspace by default. Set `connector_type` and `connector_ids` to limit it to
specific spaces, folders or lists. Closed tasks are included. Subtasks are not requested, so
only tasks that the API returns by default are ingested.

Task descriptions are fetched as Markdown. When `retrieve_task_comments` is enabled (default), all
top-level task comments are added to the document. Adding a comment re-ingests the task, because ClickUp
updates the task's update time. Edits and deletions of existing comments are picked up when the task
changes for another reason. Threaded replies are not ingested.

The connector keeps requests under `max_requests_per_minute` (default 100, the limit of the Free,
Unlimited and Business plans) and retries failed or rate-limited requests up to `max_retries` times.
The limit applies to one source in one ingestion run. Sources or workers that use the same token
have separate budgets.

Metadata collected per task: `title` (the task name, shown as the source name), `task_id`, `url`, `status`, `list`, `project`, `folder`,
`space_id`, `tags`, `priority`, `creator`, `assignees`, `date_created`, `date_updated`, `date_closed`,
`date_done`, `due_date`, `start_date`.

```yaml
# config.yaml

sources:
  - type: "clickup"
    name: "clickup1"
    config:
      api_token: "${CLICKUP1_API_TOKEN}"
      team_id: "${CLICKUP1_TEAM_ID}"
      #connector_type: "space"                      # optional: workspace (default), space, folder or list
      #connector_ids: "${CLICKUP1_CONNECTOR_IDS}"   # comma-separated; required unless connector_type is workspace
      retrieve_task_comments: true                  # optional, default true
      #max_retries: 3                               # optional, default 3
      #max_requests_per_minute: 100                 # optional, default 100
      schedules: "${CLICKUP1_SCHEDULES}"
```

```dotenv
# .env

CLICKUP1_API_TOKEN=your-clickup-api-token
CLICKUP1_TEAM_ID=your-workspace-id
#CLICKUP1_CONNECTOR_IDS=spaceid1,spaceid2
CLICKUP1_SCHEDULES=3600
```

### Asana Connector

The Asana connector ingests tasks from an Asana workspace or from a single project. Each task becomes one document
with the title, notes and comments.

- **Workspace mode** (`project_id` omitted): tasks of all non-archived projects the token can access. A task in several
  projects is ingested once. Tasks that belong to no project are skipped.
- **Project mode** (`project_id` set): tasks of that project only. The project must belong to `workspace_id`.
- Comments are loaded newest first, up to `max_comments` per task. Set `load_comments: false` to skip them.
- Every run lists all tasks and loads the comments of each task, so an edited comment is found. This makes one
  extra API request for each task, unless `load_comments` is `false`. A task is re-ingested when its `modified_at`,
  its metadata or its comment text changes, or when `load_comments` or `max_comments` changes.

Metadata per task (empty values are omitted): `task_id`, `title`, `url`, `completed`, `created_at`, `due_on`,
`tags`, `workspace_id`, `assignee`, `followers`, `projects`, `custom_fields`. `custom_fields` stays in the stored
metadata, but the splitter and the embedder ignore it, so many or long fields do not use the chunk size budget.

```yaml
# config.yaml

sources:
  - type: "asana"
    name: "asana-workspace-1"
    config:
      asana_token: "${ASANA1_TOKEN}"
      workspace_id: "${ASANA1_WORKSPACE_ID}"
      #project_id: "${ASANA1_PROJECT_ID}"  # optional; omit to ingest the whole workspace
      #load_comments: true                  # optional, default true
      #max_comments: 10                     # optional, default 10; newest comments first
      schedules: "${ASANA1_SCHEDULES}"
```

```dotenv
# .env

ASANA1_TOKEN=your-asana-personal-access-token
ASANA1_WORKSPACE_ID=1234567890
#ASANA1_PROJECT_ID=9876543210
ASANA1_SCHEDULES=3600
```

## Video transcription

Connectors that read video files (`.mp4`, `.avi`, `.mov`, `.mkv`, `.webm`) transcribe the audio track with
Docling and ingest the transcript as Markdown, with a `[mm:ss-mm:ss]` time prefix on each segment (`[h:mm:ss-h:mm:ss]`
after one hour). Frames and speakers are not analyzed. Transcription runs on the CPU, so it is slow for long
videos. `video_asr_model` applies to the Directory and SharePoint connectors. `transcribe_videos` and `max_video_mb` are SharePoint connector settings.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `video_asr_model` | string | `WHISPER_TINY` | Name of a Docling Whisper model for the native `openai-whisper` runtime, for example `WHISPER_TINY`, `WHISPER_BASE`, `WHISPER_SMALL`, `WHISPER_MEDIUM`, `WHISPER_LARGE` or `WHISPER_TURBO`. The name is not case-sensitive. An unknown name stops the connector at start with an error that lists the valid names. |
| `transcribe_videos` | boolean | `false` | Transcribe videos. File mode transcribes `.mp4`, `.avi`, `.mov`, `.mkv` and `.webm` files. Page mode appends the transcript of each SharePoint-hosted video on a page to the page text. |
| `max_video_mb` | number | `500` | Largest video in MiB (1 MiB = 1,048,576 bytes). A larger video is skipped. The value must be a positive number. The connector checks it only when `transcribe_videos` is `true`. |

- The Docker image contains the weights of `WHISPER_TINY`. Any other model downloads on first use and is larger and
  slower on the CPU.
- Unchanged video files are skipped by the checksum of the file. Docling or Whisper changes do not trigger a new
  transcription of a video that did not change.
- A video without speech is a successful result. It is recorded once with zero chunks and is not transcribed again.
- A video that fails to convert is logged with the Docling errors and tried again on the next run. A video that
  was ingested before keeps its previous version.

SharePoint connector:

- File mode: the transcript is the content of the file. The etag of the file is the checksum, so an unchanged video
  is not downloaded or transcribed again. The SharePoint reader keeps the whole file in memory while it downloads and
  sets no timeout or size limit, so the connector checks the declared size first and the downloaded size second. A
  video that fails to download or convert, or that is larger than `max_video_mb`, is logged and tried again on the
  next run.
- Page mode: the transcripts follow the page text, each under a `## Video transcript: <file name>` heading with the
  SharePoint link of the video. Only videos on the tenant's own SharePoint and OneDrive hosts are downloaded. YouTube,
  Vimeo and other external embeds are skipped.
- The checksum of a page is the checksum of the page text and the `transcribe_videos` setting, so an unchanged page
  does no video work. A new or replaced video that does not change the page text does not refresh the page. A video
  that fails to download or convert is logged and skipped, and the page text and the other videos are still ingested.
  A failed video is tried again only after the page text changes. The exception is a page that has no text and whose
  videos all fail: the page has no content, so it is tried again on the next run.
- A video without speech adds no section to a page. In file mode it is recorded once with zero chunks.
- Turning `transcribe_videos` on or off changes the checksum of every page, so the next run ingests each page once
  more. After you turn it on, the pages get their video transcripts. After you turn it off, the pages lose them.
- Page mode needs read access (`Sites.Read.All` or `Files.Read.All`) to the files that pages reference. A video in a
  library the app cannot read is skipped.
- The page video detection is provisional. It reads the web part data of the page and is not yet confirmed against
  File viewer and Stream web part samples from a live tenant.

## OpenAPI spec

The `openapi.yaml` at the repo root is generated from the FastAPI app. **Do not edit it manually.**

To regenerate after schema changes, run from the repo root:

```bash
python generate_openapi.py
```

The pre-commit hook runs this automatically whenever Python files are modified. It calls `python` from `PATH`, so the active environment (e.g. an activated `.venv`) must have the project's dependencies installed.

In CI, two jobs verify the spec on every push and pull request:

- **validate** — checks that `openapi.yaml` is a valid OpenAPI 3.1.0 document
- **drift-check** — fails if the committed spec does not match what the script generates

## Reference of the `config.yaml`

The `config.yaml` file contains the main configuration of the service.

### Common connector parameters

The following parameters are supported by all connector types:

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enabled` | bool | `true` | Set to `false` to skip this connector entirely — no Celery task or Beat schedule is registered. |
| `schedules` | int or numeric string | `3600` | Interval in seconds between connector runs. |
| `request_delay` | float | `0` | Delay in seconds between processing each item. Useful for rate-limiting requests to external APIs. |

> Environment variables (`${...}`) in the config file are evaluated at runtime.

Each source is registered as a Celery task named `{type}_ingest_{name}` (for example,
`jira_ingest_jira1` for a source with `type: "jira"` and `name: "jira1"`). Tasks and Beat
schedules are registered when the Celery worker and Beat processes start, from the sources
defined in the config file at that time; sources with `enabled: false` are skipped. After
adding, removing, or changing a source, restart the Celery worker and Beat processes so the
change takes effect — updating the config file alone does not register or unregister tasks
in already-running processes. If connector variables in `.env` changed, recreate the
containers instead: `docker compose up -d --force-recreate celery_worker celery_beat`.
A plain `docker compose restart` keeps the container's old environment.

```yaml
sources: # holds the list of sources to ingest from (Connectors)

  - type: # type of the connector (s3, directory, mediawiki, serpapi, jira, etc.)
    name: # arbitrary name for the connector, will be stored in metadata
    enabled: true  # optional; set to false to skip this connector entirely
    config:
      # connector specific configuration
      schedules: "${S3_ACCOUNT1_SCHEDULES}"
      request_delay: 0  # optional, delay in seconds between items (default: 0)

# configures models and dimensions for embeddings
embedding:
  provider: openrouter # `openrouter`/`openai` or `local` for local HuggingFace embeddings
  model_config: text-embedding-3-small # model to use
  embedding_dim: 1536 # dimensions (check with the model docs)

# configures the LLM provider and model
inference:
  provider: openrouter # `openrouter`/`openai`
  model_config: gpt-4o # model to use

# vector store configuration
vector_store:
  table_name: embeddings
  hybrid_search: true # whether to combine dense vector similarity with sparse full-text search (pgvector text_search_tsv) at query time, or use dense-only
  chunk_size: 512 # chunk size for vector indexing
  chunk_overlap: 50 # overlap between chunks
  similarity_cutoff: 0.1 # default minimum score (0.0-1.0) for retrieved chunks, 0.1 if omitted
  # hnsw indexes settings
  hnsw:
    hnsw_m: 16 # number of neighbors
    hnsw_ef_construction: 64 # ef construction parameter for HNSW
    hnsw_ef_search: 40 # ef search parameter for HNSW
    hnsw_dist_method: vector_cosine_ops # distance metric for HNSW
```

## Embeddings and Inference configuration examples

### Embeddings-only HuggingFace local model

You can configure the service to use **local embeddings** only, in this mode
you can use any embedding model supported by HuggingFace. Inference is disabled in
this mode, so you won't be able to use the **rephrase** endpoint.

```yaml
# config.yaml

embedding:
  provider: local
  # you can use any embedding model supported by HuggingFace
  model_config: sentence-transformers/all-MiniLM-L6-v2
  embedding_dim: 384

inference:
  provider: None
  model_config: None
```

### Embeddings-only OpenRouter/OpenAI model

You can configure the service to use **remote embeddings**, in this mode
you can use any embedding model supported by OpenRouter/OpenAI. Inference is disabled in
this mode, so you won't be able to use the **rephrase** endpoint.

```yaml
# config.yaml

embedding:
  provider: openrouter
  model_config: text-embedding-3-small
  embedding_dim: 1536

inference:
  provider: None
  model_config: None
```

You must set `OPENROUTER_API_KEY` and `OPENROUTER_API_BASE` in the `.env` file.

### Embeddings and inference OpenRouter/OpenAI model

You can configure the service to use **remote embeddings** and **remote inference**, in this mode
you can use any embedding and inference models supported by OpenRouter/OpenAI.

```yaml
# config.yaml

embedding:
  provider: openrouter
  model_config: text-embedding-3-small
  embedding_dim: 1536

inference:
  provider: openrouter
  model_config: gpt-4o
```

You must set `OPENROUTER_API_KEY` and `OPENROUTER_API_BASE` in the `.env` file.

## API

The following API endpoints are available:

### /api/v1/query

This endpoint is used to perform a query against the vector store:

```bash
curl -X 'POST' \
  'http://localhost:8000/api/v1/query' \
  -H 'accept: application/json' \
  -H 'Content-Type: application/json' \
  -d '{
  "query": "AWS Services",
  "top_k": 5
}'
```

If `API_KEY` is configured, include the `Authorization` header:

```bash
curl -X 'POST' \
  'http://localhost:8000/api/v1/query' \
  -H 'accept: application/json' \
  -H 'Authorization: Bearer your-api-key' \
  -H 'Content-Type: application/json' \
  -d '{
  "query": "AWS Services",
  "top_k": 5
}'
```

Chunks with a score below the similarity cutoff (cosine similarity, `0.0` to `1.0`) are removed from the results.
The default is `vector_store.similarity_cutoff` in `config.yaml` (`0.1` if not set). To override it for one request, add
`similarity_cutoff` to the request body. This also applies to `/api/v1/rephrase` and the MCP tools.

With `hybrid_search` on, the cutoff filters the vector (cosine) results before they are fused with the full-text
results. Full-text matches are not filtered by it.

**Response example**:

```json
{
  "references": [
    {
      "source_name": null,
      "source_type": null,
      "url": null,
      "score": 0.6172290216224814,
      "title": null,
      "text": "You can also\n\nrequire WAF Captcha challenges for suspicious...",
      "extras": {
        "source": "s3",
        "key": "aws-overview.pdf",
        "checksum": "5b4da9267b0b861792d1163fcc9f0550",
        "version": 1,
        "format": "markdown"
      }
    },
    {...},
    {...}
  ],
  "raw": [
    "Score: 0.6172 | Text: You can also\n\nrequire WAF Captcha challenges for suspicious...",
    "Score: 0.5172 | Text: You can also\n\nrequire WAF Captcha challenges for suspicious...",
    "Score: 0.3172 | Text: You can also\n\nrequire WAF Captcha challenges for suspicious..."
  ]
}
```

### /api/v1/rephrase

This endpoint rephrases the query and provides the best answer.

> This endpoint requires `inference` to be configured in the `config.yaml`.

```bash
curl -X 'POST' \
  'http://localhost:8000/api/v1/rephrase' \
  -H 'accept: application/json' \
  -H 'Content-Type: application/json' \
  -d '{
  "query": "WAF Captcha challenges for suspicious requests"
}'
```

If `API_KEY` is configured, include the `Authorization` header:

```bash
curl -X 'POST' \
  'http://localhost:8000/api/v1/rephrase' \
  -H 'accept: application/json' \
  -H 'Authorization: Bearer your-api-key' \
  -H 'Content-Type: application/json' \
  -d '{
  "query": "WAF Captcha challenges for suspicious requests"
}'
```

**Response format**:

```json
{
  "answer": "You can configure AWS WAF to require Captcha challenges for suspicious requests based on:\n- Request rate and attributes",
  "references": [
    {
      "source_name": null,
      "source_type": null,
      "url": null,
      "score": 0.5415070280718167,
      "title": null,
      "extras": {
        "source": "s3",
        "key": "aws-overview.pdf",
        "checksum": "5b4da9267b0b861792d1163fcc9f0550",
        "version": 1,
        "format": "markdown"
      }
    }
  ]
}
```

### /health

This endpoint checks the health of the service.

```bash
curl -X 'GET' \
  'http://localhost:8000/health' \
  -H 'accept: application/json'
```

**Response example**:

```json
{
  "status": "ok",
  "vector_store_loaded": true,
  "celery_healthy": true
}
```

## Integration examples

### OpenWebUI

TODO


### LibreChat

TODO

### LobeHub

TODO

### Anything-LLM

TODO

## 🔧 Development

### Pre-commit hooks

This project uses [prek](https://github.com/j178/prek) (a fast, drop-in alternative to `pre-commit`) to enforce
formatting and linting on every commit.

**Install prek** (once, globally):

```bash
# Using pip
pip install prek

# Or using the standalone installer (Linux/macOS)
curl --proto '=https' --tlsv1.2 -LsSf https://github.com/j178/prek/releases/latest/download/prek-installer.sh | sh
```

**Install the hooks** (once, per clone):

```bash
prek install
```

From that point on, every `git commit` will automatically run:

| Hook | What it does |
|---|---|
| `trailing-whitespace` | Removes trailing whitespace |
| `end-of-file-fixer` | Ensures files end with a newline |
| `check-yaml` | Validates YAML syntax |
| `check-merge-conflict` | Detects unresolved merge conflict markers |
| `ruff` (lint) | Lints Python with auto-fix (pycodestyle, pyflakes, isort, pyupgrade) |
| `ruff-format` | Formats Python code (replaces black) |

**Run hooks manually** (without committing):

```bash
prek run --all-files
```

Ruff configuration is in [pyproject.toml](pyproject.toml) under `[tool.ruff]`.

## 🔩 Maintenance

### Wipe ingested records

Use `scripts/wipe_ingested.py` to selectively delete ingested records from the database.

Run it inside the running `api` container:

```bash
docker compose exec api python scripts/wipe_ingested.py --all                                        # full wipe
docker compose exec api python scripts/wipe_ingested.py --source pipedrive1                           # by source_name
docker compose exec api python scripts/wipe_ingested.py --source pipedrive1 --filter entity_type=note
```

`--filter` accepts a single `key=value` pair matched against the connector metadata.
Requires `--source`.

## ✨ Contributions

Contributions, suggestions, bug reports, and fixes are welcome!

## Star History

<a href="https://www.star-history.com/?repos=wikiteq%2Frag-of-all-trades&type=date&legend=top-left">
 <picture>
   <source media="(prefers-color-scheme: dark)" srcset="https://api.star-history.com/chart?repos=wikiteq/rag-of-all-trades&type=date&theme=dark&legend=top-left" />
   <source media="(prefers-color-scheme: light)" srcset="https://api.star-history.com/chart?repos=wikiteq/rag-of-all-trades&type=date&legend=top-left" />
   <img alt="Star History Chart" src="https://api.star-history.com/chart?repos=wikiteq/rag-of-all-trades&type=date&legend=top-left" />
 </picture>
</a>

