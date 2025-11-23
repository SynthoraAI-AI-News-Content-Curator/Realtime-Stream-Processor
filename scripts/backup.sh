#!/bin/bash
###############################################################################
# MongoDB and Redis Backup Script
# Production-ready backup automation for Realtime Stream Processor
###############################################################################

set -euo pipefail

# Configuration
BACKUP_DIR="${BACKUP_DIR:-/var/backups/stream-processor}"
RETENTION_DAYS="${RETENTION_DAYS:-7}"
S3_BUCKET="${S3_BUCKET:-}"
MONGODB_URI="${MONGODB_URI:-mongodb://localhost:27017}"
MONGODB_DATABASE="${MONGODB_DATABASE:-streamprocessor}"
REDIS_HOST="${REDIS_HOST:-localhost}"
REDIS_PORT="${REDIS_PORT:-6379}"
REDIS_PASSWORD="${REDIS_PASSWORD:-}"
NOTIFICATION_WEBHOOK="${NOTIFICATION_WEBHOOK:-}"
BACKUP_ENCRYPTION="${BACKUP_ENCRYPTION:-true}"
ENCRYPTION_KEY="${ENCRYPTION_KEY:-}"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Logging functions
log_info() {
    echo -e "${GREEN}[INFO]${NC} $(date '+%Y-%m-%d %H:%M:%S') - $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $(date '+%Y-%m-%d %H:%M:%S') - $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $(date '+%Y-%m-%d %H:%M:%S') - $1"
}

# Error handling
error_exit() {
    log_error "$1"
    send_notification "FAILED" "$1"
    exit 1
}

# Send notification
send_notification() {
    local status=$1
    local message=$2

    if [ -n "$NOTIFICATION_WEBHOOK" ]; then
        curl -X POST "$NOTIFICATION_WEBHOOK" \
            -H "Content-Type: application/json" \
            -d "{\"status\":\"$status\",\"message\":\"$message\",\"timestamp\":\"$(date -Iseconds)\"}" \
            --max-time 10 --silent || log_warn "Failed to send notification"
    fi
}

# Check prerequisites
check_prerequisites() {
    log_info "Checking prerequisites..."

    command -v mongodump >/dev/null 2>&1 || error_exit "mongodump is not installed"
    command -v redis-cli >/dev/null 2>&1 || error_exit "redis-cli is not installed"

    if [ "$BACKUP_ENCRYPTION" = "true" ]; then
        command -v openssl >/dev/null 2>&1 || error_exit "openssl is not installed"
        [ -z "$ENCRYPTION_KEY" ] && error_exit "Encryption key is not set"
    fi

    if [ -n "$S3_BUCKET" ]; then
        command -v aws >/dev/null 2>&1 || error_exit "aws CLI is not installed"
    fi

    mkdir -p "$BACKUP_DIR"
    log_info "Prerequisites check passed"
}

# Backup MongoDB
backup_mongodb() {
    local timestamp=$1
    local backup_path="$BACKUP_DIR/mongodb-$timestamp"

    log_info "Starting MongoDB backup..."

    mongodump \
        --uri="$MONGODB_URI" \
        --db="$MONGODB_DATABASE" \
        --out="$backup_path" \
        --gzip \
        || error_exit "MongoDB backup failed"

    local archive_path="$BACKUP_DIR/mongodb-$timestamp.tar.gz"
    tar -czf "$archive_path" -C "$BACKUP_DIR" "mongodb-$timestamp"
    rm -rf "$backup_path"

    # Encrypt if enabled
    if [ "$BACKUP_ENCRYPTION" = "true" ]; then
        log_info "Encrypting MongoDB backup..."
        openssl enc -aes-256-cbc -salt -pbkdf2 \
            -in "$archive_path" \
            -out "${archive_path}.enc" \
            -pass pass:"$ENCRYPTION_KEY"
        rm "$archive_path"
        archive_path="${archive_path}.enc"
    fi

    local size=$(du -h "$archive_path" | cut -f1)
    log_info "MongoDB backup completed: $archive_path ($size)"

    echo "$archive_path"
}

# Backup Redis
backup_redis() {
    local timestamp=$1
    local backup_path="$BACKUP_DIR/redis-$timestamp.rdb"

    log_info "Starting Redis backup..."

    # Trigger Redis BGSAVE
    if [ -n "$REDIS_PASSWORD" ]; then
        redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" -a "$REDIS_PASSWORD" BGSAVE || error_exit "Redis BGSAVE failed"
    else
        redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" BGSAVE || error_exit "Redis BGSAVE failed"
    fi

    # Wait for BGSAVE to complete
    while true; do
        local status=$(redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ${REDIS_PASSWORD:+-a $REDIS_PASSWORD} LASTSAVE)
        sleep 1
        local new_status=$(redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ${REDIS_PASSWORD:+-a $REDIS_PASSWORD} LASTSAVE)
        if [ "$status" != "$new_status" ]; then
            break
        fi
    done

    # Copy dump.rdb to backup location
    cp /var/lib/redis/dump.rdb "$backup_path" || error_exit "Failed to copy Redis dump"

    # Compress
    gzip "$backup_path"
    backup_path="${backup_path}.gz"

    # Encrypt if enabled
    if [ "$BACKUP_ENCRYPTION" = "true" ]; then
        log_info "Encrypting Redis backup..."
        openssl enc -aes-256-cbc -salt -pbkdf2 \
            -in "$backup_path" \
            -out "${backup_path}.enc" \
            -pass pass:"$ENCRYPTION_KEY"
        rm "$backup_path"
        backup_path="${backup_path}.enc"
    fi

    local size=$(du -h "$backup_path" | cut -f1)
    log_info "Redis backup completed: $backup_path ($size)"

    echo "$backup_path"
}

# Upload to S3
upload_to_s3() {
    local file_path=$1

    if [ -z "$S3_BUCKET" ]; then
        return 0
    fi

    log_info "Uploading to S3: $S3_BUCKET"

    local file_name=$(basename "$file_path")
    aws s3 cp "$file_path" "s3://$S3_BUCKET/backups/$file_name" \
        --storage-class STANDARD_IA \
        || error_exit "S3 upload failed"

    log_info "Upload to S3 completed"
}

# Cleanup old backups
cleanup_old_backups() {
    log_info "Cleaning up backups older than $RETENTION_DAYS days..."

    find "$BACKUP_DIR" -name "mongodb-*.tar.gz*" -mtime +$RETENTION_DAYS -delete
    find "$BACKUP_DIR" -name "redis-*.rdb*" -mtime +$RETENTION_DAYS -delete

    if [ -n "$S3_BUCKET" ]; then
        local cutoff_date=$(date -d "$RETENTION_DAYS days ago" +%Y-%m-%d)
        aws s3 ls "s3://$S3_BUCKET/backups/" | while read -r line; do
            local file_date=$(echo "$line" | awk '{print $1}')
            local file_name=$(echo "$line" | awk '{print $4}')

            if [[ "$file_date" < "$cutoff_date" ]]; then
                aws s3 rm "s3://$S3_BUCKET/backups/$file_name"
                log_info "Deleted old S3 backup: $file_name"
            fi
        done
    fi

    log_info "Cleanup completed"
}

# Verify backup
verify_backup() {
    local file_path=$1

    log_info "Verifying backup: $file_path"

    if [ ! -f "$file_path" ]; then
        error_exit "Backup file not found: $file_path"
    fi

    local file_size=$(stat -f%z "$file_path" 2>/dev/null || stat -c%s "$file_path" 2>/dev/null)
    if [ "$file_size" -eq 0 ]; then
        error_exit "Backup file is empty: $file_path"
    fi

    log_info "Backup verification passed ($file_size bytes)"
}

# Create backup manifest
create_manifest() {
    local timestamp=$1
    local mongodb_backup=$2
    local redis_backup=$3

    local manifest_file="$BACKUP_DIR/manifest-$timestamp.json"

    cat > "$manifest_file" << EOF
{
  "timestamp": "$timestamp",
  "date": "$(date -Iseconds)",
  "backups": {
    "mongodb": {
      "file": "$(basename $mongodb_backup)",
      "size": $(stat -f%z "$mongodb_backup" 2>/dev/null || stat -c%s "$mongodb_backup" 2>/dev/null),
      "checksum": "$(sha256sum $mongodb_backup | awk '{print $1}')"
    },
    "redis": {
      "file": "$(basename $redis_backup)",
      "size": $(stat -f%z "$redis_backup" 2>/dev/null || stat -c%s "$redis_backup" 2>/dev/null),
      "checksum": "$(sha256sum $redis_backup | awk '{print $1}')"
    }
  },
  "metadata": {
    "hostname": "$(hostname)",
    "mongodb_version": "$(mongod --version | head -n1)",
    "redis_version": "$(redis-cli --version)",
    "encrypted": $BACKUP_ENCRYPTION
  }
}
EOF

    log_info "Manifest created: $manifest_file"
    echo "$manifest_file"
}

# Main backup function
main() {
    log_info "========================================="
    log_info "Starting backup process..."
    log_info "========================================="

    local start_time=$(date +%s)
    local timestamp=$(date +%Y%m%d-%H%M%S)

    # Check prerequisites
    check_prerequisites

    # Perform backups
    local mongodb_backup=$(backup_mongodb "$timestamp")
    verify_backup "$mongodb_backup"

    local redis_backup=$(backup_redis "$timestamp")
    verify_backup "$redis_backup"

    # Create manifest
    local manifest=$(create_manifest "$timestamp" "$mongodb_backup" "$redis_backup")

    # Upload to S3
    upload_to_s3 "$mongodb_backup"
    upload_to_s3 "$redis_backup"
    upload_to_s3 "$manifest"

    # Cleanup old backups
    cleanup_old_backups

    local end_time=$(date +%s)
    local duration=$((end_time - start_time))

    log_info "========================================="
    log_info "Backup completed successfully in ${duration}s"
    log_info "========================================="

    send_notification "SUCCESS" "Backup completed successfully in ${duration}s"
}

# Run main function
main "$@"
