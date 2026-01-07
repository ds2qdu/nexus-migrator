# nexus-migrator
A high-performance Docker image migration tool written in Go. Supports migration between Sonatype Nexus repositories and standard Docker registries.

## Features
- Migrate images from Nexus to Docker Registry (or vice versa)
- Concurrent migration with configurable worker count
- Automatic retry with exponential backoff
- Dry-run mode for testing
- Supports both individual image lists and bulk migration

## Prerequisites
- Go 1.19 or higher
- Access to source and destination registries

## Installation

```bash
go mod init nexus-image-migrator
go mod tidy
go build -o nexus-migrator main.go
```

## Configuration

### Important: Nexus Docker Registry URL

**Sonatype Nexus requires a dedicated port or subdomain for each Docker repository.**

Find your Nexus Docker Registry endpoint.
**Do NOT use:** `https://nexus.example.com` (this will fail)

### Configuration File (.env)

Copy `.env.example` to `.env` and configure:

```yaml
source:
  type: "nexus"  # or "registry" for standard Docker registry
  url: "https://nexus-repo.example.com"  
  username: "your-username"
  password: "your-password"
  repository: "docker-hosted"  
  insecure: false

destination:
  type: "registry"
  url: "http://localhost:30000"
  username: ""
  password: ""
  insecure: true

images:
  - name: "myapp/backend"
    tags:
      - "v1.0.0"
      - "latest"

migrateAll: false  # Set to true to migrate all images from source
concurrency: 5

retry:
  attempts: 3
  delay: 5s
```

## Usage

### Execute
```bash
./nexus-migrator -config .env
```

### Dry run (test without actual migration)
```bash
./nexus-migrator -config .env -dry-run
```

### Verbose logging
```bash
./nexus-migrator -config .env -verbose
```

## Troubleshooting

### Error: "404 Not Found" when accessing Nexus
- **Cause**: Incorrect Nexus URL - missing dedicated Docker registry port/subdomain
- **Solution**: Check Nexus repository settings for the HTTP/HTTPS connector port or subdomain

### Error: "MANIFEST_UNKNOWN"
- **Cause**: Image does not exist or incorrect image name/tag
- **Solution**: Verify image exists in source registry using `docker pull`

### Error: "unauthorized"
- **Cause**: Invalid credentials
- **Solution**: Check username/password in configuration

