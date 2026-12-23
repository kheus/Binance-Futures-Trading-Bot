```powershell
# Ensure PostgreSQL client is installed and accessible
$psql = "psql"
if (-Not (Get-Command $psql -ErrorAction SilentlyContinue)) {
    Write-Error "psql not found. Please install PostgreSQL from https://www.postgresql.org/download/windows/ and add it to PATH."
    exit 1
}

# Database settings: the password goes in .env (DB_PASSWORD), which git ignores
if (-Not (Test-Path config/db_config.yaml)) { Copy-Item config/db_config.yaml.template config/db_config.yaml }
if (-Not (Test-Path .env)) { Copy-Item .env.template .env; Write-Host "Set DB_PASSWORD in .env" }

# Create database if it doesn't exist
try {
    & $psql -U postgres -c "CREATE DATABASE trading_bot;" 2>$null
    Write-Host "Database 'trading_bot' created or already exists"
} catch {
    Write-Error "Failed to create database: $_"
    exit 1
}

# Apply schema
try {
    & $psql -h localhost -U postgres -d trading_bot -f src/database/schema.sql
    Write-Host "Database schema applied successfully"
} catch {
    Write-Error "Failed to apply schema: $_"
    exit 1
}
```
