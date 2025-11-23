#!/bin/bash
###############################################################################
# MongoDB and Redis Restore Script
# Production-ready restore automation for Realtime Stream Processor
###############################################################################

set -euo pipefail

# Configuration
BACKUP_DIR="${BACKUP_DIR:-/var/backups/stream-processor}"
S3_BUCKET="${S3_BUCKET:-}"
MONGODB_URI="${MONGODB_URI:-mongodb://localhost:27017}"
MONGODB_DATABASE="${MONGODB_DATABASE:-streamprocessor}"
REDIS_HOST="${REDIS_HOST:-localhost}"
REDIS_PORT="${REDIS_PORT:-6379}"
REDIS_PASSWORD="${REDIS_PASSWORD:-}"
ENCRYPTION_KEY="${ENCRYPTION_KEY:-}"

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

# Logging
log_info() { echo -e "${GREEN}[INFO]${NC} $(date '+%Y-%m-%d %H:%M:%S') - $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $(date '+%Y-%m-%d %H:%M:%S') - $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $(date '+%Y-%m-%d %H:%M:%S') - $1"; }
error_exit() { log_error "$1"; exit 1; }

# List available backups
list_backups() {
    log_info "Available backups in $BACKUP_DIR:"
    echo ""

    if [ -n "$S3_BUCKET" ]; then
        log_info "S3 Backups:"
        aws s3 ls "s3://$S3_BUCKET/backups/" || log_warn "Failed to list S3 backups"
        echo ""
    fi

    log_info "Local Backups:"
    ls -lh "$BACKUP_DIR"/manifest-*.json 2>/dev/null | awk '{print $9}' | while read -r manifest; do
        if [ -f "$manifest" ]; then
            local timestamp=$(basename "$manifest" .json | sed 's/manifest-//')
            local date=$(jq -r '.date' "$manifest" 2>/dev/null || echo "N/A")
            echo "  - $timestamp ($date)"
            jq -r '.backups | to_entries[] | "    \(.key): \(.value.file) (\(.value.size) bytes)"' "$manifest" 2>/dev/null || true
        fi
    done
}

# Download from S3
download_from_s3() {
    local timestamp=$1

    [ -z "$S3_BUCKET" ] && error_exit "S3_BUCKET not configured"

    log_info "Downloading backups from S3 for timestamp: $timestamp"

    aws s3 cp "s3://$S3_BUCKET/backups/mongodb-$timestamp.tar.gz.enc" "$BACKUP_DIR/" || \
    aws s3 cp "s3://$S3_BUCKET/backups/mongodb-$timestamp.tar.gz" "$BACKUP_DIR/"

    aws s3 cp "s3://$S3_BUCKET/backups/redis-$timestamp.rdb.gz.enc" "$BACKUP_DIR/" || \
    aws s3 cp "s3://$S3_BUCKET/backups/redis-$timestamp.rdb.gz" "$BACKUP_DIR/"

    aws s3 cp "s3://$S3_BUCKET/backups/manifest-$timestamp.json" "$BACKUP_DIR/" || log_warn "Manifest not found"
}

# Decrypt backup
decrypt_file() {
    local file_path=$1

    if [[ "$file_path" == *.enc ]]; then
        log_info "Decrypting: $(basename $file_path)"
        [ -z "$ENCRYPTION_KEY" ] && error_exit "Encryption key not set"

        local decrypted_path="${file_path%.enc}"
        openssl enc -aes-256-cbc -d -pbkdf2 \
            -in "$file_path" \
            -out "$decrypted_path" \
            -pass pass:"$ENCRYPTION_KEY" || error_exit "Decryption failed"

        echo "$decrypted_path"
    else
        echo "$file_path"
    fi
}

# Restore MongoDB
restore_mongodb() {
    local backup_file=$1

    log_info "Restoring MongoDB from: $(basename $backup_file)"

    # Decrypt if needed
    backup_file=$(decrypt_file "$backup_file")

    # Extract
    local extract_dir="${backup_file%.tar.gz}"
    mkdir -p "$extract_dir"
    tar -xzf "$backup_file" -C "$BACKUP_DIR"

    # Restore
    mongorestore \
        --uri="$MONGODB_URI" \
        --db="$MONGODB_DATABASE" \
        --gzip \
        --drop \
        "$extract_dir/$MONGODB_DATABASE" || error_exit "MongoDB restore failed"

    rm -rf "$extract_dir"
    log_info "MongoDB restore completed"
}

# Restore Redis
restore_redis() {
    local backup_file=$1

    log_info "Restoring Redis from: $(basename $backup_file)"

    # Decrypt if needed
    backup_file=$(decrypt_file "$backup_file")

    # Decompress
    local rdb_file="${backup_file%.gz}"
    gunzip -c "$backup_file" > "$rdb_file"

    # Stop Redis (if using systemd)
    if systemctl is-active --quiet redis; then
        log_info "Stopping Redis..."
        sudo systemctl stop redis
    fi

    # Replace dump.rdb
    sudo cp "$rdb_file" /var/lib/redis/dump.rdb
    sudo chown redis:redis /var/lib/redis/dump.rdb

    # Start Redis
    if ! systemctl is-active --quiet redis; then
        log_info "Starting Redis..."
        sudo systemctl start redis
    fi

    rm "$rdb_file"
    log_info "Redis restore completed"
}

# Verify restore
verify_restore() {
    log_info "Verifying restore..."

    # Check MongoDB
    local mongo_count=$(mongo "$MONGODB_URI/$MONGODB_DATABASE" --quiet --eval "db.articles.count()")
    log_info "MongoDB articles count: $mongo_count"

    # Check Redis
    local redis_keys=$(redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ${REDIS_PASSWORD:+-a $REDIS_PASSWORD} DBSIZE | grep -oE '[0-9]+')
    log_info "Redis keys count: $redis_keys"
}

# Main restore function
main() {
    local timestamp=$1

    if [ -z "$timestamp" ]; then
        list_backups
        echo ""
        echo "Usage: $0 <timestamp>"
        echo "Example: $0 20240101-120000"
        exit 0
    fi

    log_info "========================================="
    log_info "Starting restore process for: $timestamp"
    log_info "========================================="

    # Download from S3 if needed
    if [ -n "$S3_BUCKET" ]; then
        download_from_s3 "$timestamp"
    fi

    # Find backup files
    local mongodb_backup=$(ls "$BACKUP_DIR"/mongodb-$timestamp.tar.gz* 2>/dev/null | head -1)
    local redis_backup=$(ls "$BACKUP_DIR"/redis-$timestamp.rdb.gz* 2>/dev/null | head -1)

    [ -z "$mongodb_backup" ] && error_exit "MongoDB backup not found for timestamp: $timestamp"
    [ -z "$redis_backup" ] && error_exit "Redis backup not found for timestamp: $timestamp"

    # Confirm restore
    echo ""
    log_warn "This will OVERWRITE the current database!"
    read -p "Are you sure you want to continue? (yes/no): " confirm

    if [ "$confirm" != "yes" ]; then
        log_info "Restore cancelled"
        exit 0
    fi

    # Perform restore
    restore_mongodb "$mongodb_backup"
    restore_redis "$redis_backup"

    # Verify
    verify_restore

    log_info "========================================="
    log_info "Restore completed successfully"
    log_info "========================================="
}

main "$@"
