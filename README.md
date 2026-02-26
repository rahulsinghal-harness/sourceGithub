# sourceGithub - Enhanced GitHub Airbyte Connector

This is a custom version of the `airbyte/source-github` connector, maintained by Harness.

## What's Different

This connector extends the official Airbyte GitHub connector (`airbyte/source-github:1.8.40`) with additional streams not available in the base connector. All 35+ base streams are preserved.

### Custom Streams

| Stream | Sync Mode | Description |
|---|---|---|
| **languages** | Full Refresh | Programming languages and byte counts per repository |
| **contributors** | Full Refresh | Repository contributors with commit counts (includes anonymous) |
| **repo_teams** | Full Refresh | Teams with access to the repository and their permission levels |
| **releases_latest** | Full Refresh | Most recent X releases per repository (newest first) |

### Stream Details

#### languages

Fetches the language breakdown for each repository.

- **Endpoint**: `GET /repos/{owner}/{repo}/languages`
- **Response**: One record per repository containing a map of language names to bytes of code
- **Primary key**: `repository`
- **Example record**: `{"repository": "org/repo", "languages": {"Python": 52400, "Go": 31200}}`

#### contributors

Fetches all contributors (including anonymous) with their commit counts.

- **Endpoint**: `GET /repos/{owner}/{repo}/contributors?anon=1`
- **Response**: Array of contributor objects
- **Primary key**: `[repository, id]`
- **Pagination**: Standard GitHub page-based pagination

#### repo_teams

Fetches teams that have access to the repository and their permission levels.

- **Endpoint**: `GET /repos/{owner}/{repo}/teams`
- **Response**: Array of team objects with permission info
- **Primary key**: `[repository, id]`
- **Note**: Named `repo_teams` to avoid collision with the base connector's `teams` stream (which is org-level)

#### releases_latest

Fetches the most recent releases for each repository, ordered newest-first.

- **Endpoint**: `GET /repos/{owner}/{repo}/releases?per_page=X`
- **Response**: Array of release objects (limited to first page)
- **Primary key**: `id`
- **Configurable**: Set `releases_per_repo` in the config to control how many releases to fetch (default: 5)

## Configuration

Uses the same config format as the base `source-github` connector, with one optional addition.

### Required

- **credentials** (required): GitHub authentication (OAuth or Personal Access Token)
- **repositories** (required): List of repositories in `owner/repo` format (supports `org/*` wildcards)

### Optional

- **start_date**: Start date for incremental streams (ISO 8601)
- **api_url**: Custom GitHub API URL for GitHub Enterprise
- **branches**: List of branches to pull commits for
- **releases_per_repo**: Number of latest releases to fetch per repository (default: `5`)
- **max_waiting_time**: Max wait time in minutes for rate limits (default: `10`)

### Example Config

```json
{
  "credentials": {
    "option_title": "PAT Credentials",
    "personal_access_token": "ghp_YOUR_TOKEN_HERE"
  },
  "repositories": [
    "airbytehq/airbyte",
    "harness/*"
  ],
  "releases_per_repo": 10
}
```

## Building and Running

### Build the Docker image

```bash
docker build -t rahulsinghal-harness/sourcegithub:0.1.0 .
```

### Push to Docker Hub

```bash
docker push rahulsinghal-harness/sourcegithub:0.1.0
```

### Run locally

```bash
# Print connector spec
docker run --rm rahulsinghal-harness/sourcegithub:0.1.0 spec

# Check connection
docker run --rm -v $(pwd)/secrets:/secrets rahulsinghal-harness/sourcegithub:0.1.0 \
  check --config /secrets/config.json

# Discover all streams (base + custom)
docker run --rm -v $(pwd)/secrets:/secrets rahulsinghal-harness/sourcegithub:0.1.0 \
  discover --config /secrets/config.json

# Read data
docker run --rm -v $(pwd)/secrets:/secrets rahulsinghal-harness/sourcegithub:0.1.0 \
  read --config /secrets/config.json --catalog /secrets/configured_catalog.json
```

### Use in Airbyte

Register the custom image in your Airbyte instance:

1. Go to **Settings > Sources > + New Connector**
2. Docker image: `rahulsinghal-harness/sourcegithub`
3. Docker tag: `0.1.0`

## Adding New Streams

Edit `manifest.yaml` to add more streams. Each entry maps to a GitHub REST API endpoint:

```yaml
streams:
  - name: "my_new_stream"
    path: "/repos/{repository}/some/endpoint"
    primary_key: "id"
    schema:
      properties:
        id:
          type: integer
        name:
          type: string
```

Rebuild the Docker image after changes.

## Project Structure

```
sourceGithub/
  Dockerfile                     # Layers on airbyte/source-github:1.8.40
  manifest.yaml                  # Custom stream definitions
  metadata.yaml                  # Connector metadata
  acceptance-test-config.yml     # Acceptance test config
  README.md
  source_custom_github/
    __init__.py
    run.py                       # Entrypoint with config migrations
    source.py                    # CustomSourceGithub extends SourceGithub
    stream_factory.py            # Reads manifest.yaml, creates stream classes
    constants.py
  test/
    config_sample.json           # Sample config (copy to secrets/)
    secrets/                     # Git-ignored, put your config.json here
```

## Original Connector

Based on: [airbyte/source-github:1.8.40](https://hub.docker.com/r/airbyte/source-github)

- [GitHub REST API Reference](https://docs.github.com/en/rest)
- [GitHub Authentication](https://docs.github.com/en/rest/overview/authenticating-to-the-rest-api)
- [GitHub Rate Limits](https://docs.github.com/en/rest/overview/rate-limits-for-the-rest-api)
