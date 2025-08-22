#!/bin/bash

# Optimized Elasticsearch to Data Lake Pipeline
# Performance improvements and error handling

set -euo pipefail  # Exit on error, undefined vars, pipe failures

# Configuration
DATE=$(date +'%Y%m%d')
TIMESTAMP=$(date +'%Y%m%d_%H%M%S')
LOG_FILE="/var/log/elasticsearch_pipeline_${TIMESTAMP}.log"
S3_BUCKET="datalake-internal-ruparupa"
S3_BASE="s3://${S3_BUCKET}/structured/elasticsearch"
BACKUP_PATH="${S3_BASE}/backup/${DATE}"
CURATED_PATH="${S3_BASE}/curated"
TEMP_PATH="${S3_BASE}/temp_folder"
PYTHON_SCRIPT="/var/ruparupa/elasticsearch_batchmysql/optimized_elasticsearch_pipeline.py"
ICEBERG_SCRIPT="/var/ruparupa/elasticsearch_batchmysql/iceberg_table_manager.py"

# Performance settings
MAX_PARALLEL_JOBS=8
AWS_CLI_MAX_BANDWIDTH="1GB/s"
AWS_CLI_MAX_CONCURRENT_REQUESTS=20

# Email settings
EMAIL_SCRIPT="/var/ruparupa/elasticsearch_batchmysql/email/send_email.py"

# Logging function
log() {
    local level=$1
    shift
    local message="$*"
    local timestamp=$(date '+%Y-%m-%d %H:%M:%S')
    echo "[$timestamp] [$level] $message" | tee -a "$LOG_FILE"
}

# Error handler
error_handler() {
    local line_number=$1
    local error_code=$2
    log "ERROR" "Script failed at line $line_number with exit code $error_code"
    
    # Send error notification
    if [[ -f "$EMAIL_SCRIPT" ]]; then
        python3 "$EMAIL_SCRIPT" \
            --subject "🚨 Optimized Elasticsearch Pipeline Failed" \
            --body "Pipeline failed at line $line_number with exit code $error_code. Check logs: $LOG_FILE" \
            --level "error"
    fi
    
    exit $error_code
}

# Set error trap
trap 'error_handler ${LINENO} $?' ERR

# Success handler
success_handler() {
    local duration=$1
    log "INFO" "Pipeline completed successfully in $duration seconds"
    
    # Send success notification
    if [[ -f "$EMAIL_SCRIPT" ]]; then
        python3 "$EMAIL_SCRIPT" \
            --subject "✅ Optimized Elasticsearch Pipeline Completed" \
            --body "Pipeline completed successfully in $duration seconds. Processed data available in $CURATED_PATH" \
            --level "info"
    fi
}

# Check prerequisites
check_prerequisites() {
    log "INFO" "Checking prerequisites..."
    
    # Check AWS CLI
    if ! command -v aws &> /dev/null; then
        log "ERROR" "AWS CLI not found"
        exit 1
    fi
    
    # Check Python
    if ! command -v python3 &> /dev/null; then
        log "ERROR" "Python3 not found"
        exit 1
    fi
    
    # Check pipeline script
    if [[ ! -f "$PYTHON_SCRIPT" ]]; then
        log "ERROR" "Pipeline script not found: $PYTHON_SCRIPT"
        exit 1
    fi
    
    # Configure AWS CLI for performance
    aws configure set max_bandwidth "$AWS_CLI_MAX_BANDWIDTH"
    aws configure set max_concurrent_requests "$AWS_CLI_MAX_CONCURRENT_REQUESTS"
    aws configure set max_queue_size 10000
    aws configure set multipart_threshold 64MB
    aws configure set multipart_chunksize 16MB
    
    log "INFO" "Prerequisites check completed"
}

# Optimized backup function with parallel operations
backup_existing_data() {
    log "INFO" "Starting optimized backup to $BACKUP_PATH"
    
    # Check if curated data exists
    if ! aws s3 ls "$CURATED_PATH/" &> /dev/null; then
        log "WARN" "No existing curated data found, skipping backup"
        return 0
    fi
    
    # Use parallel copy with progress monitoring
    local start_time=$(date +%s)
    
    aws s3 cp "$CURATED_PATH/" "$BACKUP_PATH/" \
        --recursive \
        --storage-class STANDARD_IA \
        --cli-write-timeout 0 \
        --cli-read-timeout 0 \
        --quiet &
    
    local backup_pid=$!
    
    # Monitor backup progress
    while kill -0 $backup_pid 2>/dev/null; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        log "INFO" "Backup in progress... (${elapsed}s elapsed)"
        sleep 30
    done
    
    wait $backup_pid
    local backup_exit_code=$?
    
    if [[ $backup_exit_code -eq 0 ]]; then
        local end_time=$(date +%s)
        local duration=$((end_time - start_time))
        log "INFO" "Backup completed successfully in ${duration}s"
    else
        log "ERROR" "Backup failed with exit code $backup_exit_code"
        return $backup_exit_code
    fi
}

# Optimized cleanup function
cleanup_curated_data() {
    log "INFO" "Cleaning up curated data with parallel operations"
    
    # List of tables to clean
    local tables=(
        "lock_express_courier"
        "can_gosend"
        "express_courier"
        "delivery_method"
        "product_flat"
        "product_flat_2_attribute_variant"
        "product_flat_2_attribute"
        "product_flat_2_category_ahi"
        "product_flat_2_gtins_variant"
        "product_flat_video"
        "product_flat_all"
        "product_flat_image"
        "product_flat_2_category_hci"
        "product_flat_2_category"
        "product_flat_2_category_tgi"
        "product_flat_extra_info"
    )
    
    # Function to delete a single table
    delete_table() {
        local table=$1
        local table_path="${CURATED_PATH}/${table}/"
        
        if aws s3 ls "$table_path" &> /dev/null; then
            log "INFO" "Deleting table: $table"
            aws s3 rm "$table_path" --recursive --quiet
            log "INFO" "Deleted table: $table"
        else
            log "WARN" "Table not found: $table"
        fi
    }
    
    # Export function for parallel execution
    export -f delete_table
    export -f log
    export CURATED_PATH
    export LOG_FILE
    
    # Delete tables in parallel
    printf '%s\n' "${tables[@]}" | xargs -n 1 -P "$MAX_PARALLEL_JOBS" -I {} bash -c 'delete_table "$@"' _ {}
    
    log "INFO" "Curated data cleanup completed"
}

# Run the optimized Python pipeline
run_optimized_pipeline() {
    log "INFO" "Starting optimized Python pipeline"
    
    local start_time=$(date +%s)
    
    # Set environment variables for optimal performance
    export PYTHONUNBUFFERED=1
    export OMP_NUM_THREADS=$MAX_PARALLEL_JOBS
    export OPENBLAS_NUM_THREADS=$MAX_PARALLEL_JOBS
    
    # Run the pipeline with monitoring
    if python3 "$PYTHON_SCRIPT" 2>&1 | tee -a "$LOG_FILE"; then
        local end_time=$(date +%s)
        local duration=$((end_time - start_time))
        log "INFO" "Python pipeline completed successfully in ${duration}s"
        return 0
    else
        local exit_code=$?
        log "ERROR" "Python pipeline failed with exit code $exit_code"
        return $exit_code
    fi
}

# Create Iceberg tables for Athena
setup_iceberg_tables() {
    log "INFO" "Setting up Iceberg tables for Athena CRUD operations"
    
    if [[ -f "$ICEBERG_SCRIPT" ]]; then
        if python3 "$ICEBERG_SCRIPT" 2>&1 | tee -a "$LOG_FILE"; then
            log "INFO" "Iceberg tables setup completed successfully"
        else
            log "WARN" "Iceberg tables setup failed, but continuing pipeline"
        fi
    else
        log "WARN" "Iceberg script not found: $ICEBERG_SCRIPT"
    fi
}

# Monitor system resources
monitor_resources() {
    while true; do
        local cpu_usage=$(top -bn1 | grep "Cpu(s)" | awk '{print $2}' | cut -d'%' -f1)
        local memory_usage=$(free | grep Mem | awk '{printf("%.1f", $3/$2 * 100)}')
        local disk_usage=$(df -h /var | awk 'NR==2 {print $5}' | cut -d'%' -f1)
        
        log "INFO" "System Resources - CPU: ${cpu_usage}%, Memory: ${memory_usage}%, Disk: ${disk_usage}%"
        
        # Alert if resources are high
        if (( $(echo "$cpu_usage > 90" | bc -l) )); then
            log "WARN" "High CPU usage detected: ${cpu_usage}%"
        fi
        
        if (( $(echo "$memory_usage > 85" | bc -l) )); then
            log "WARN" "High memory usage detected: ${memory_usage}%"
        fi
        
        sleep 60
    done
}

# Validate pipeline results
validate_results() {
    log "INFO" "Validating pipeline results"
    
    # Check if curated data exists
    if ! aws s3 ls "$CURATED_PATH/" &> /dev/null; then
        log "ERROR" "No curated data found after pipeline execution"
        return 1
    fi
    
    # Count objects in curated path
    local object_count=$(aws s3 ls "$CURATED_PATH/" --recursive | wc -l)
    log "INFO" "Found $object_count objects in curated data"
    
    if [[ $object_count -lt 100 ]]; then
        log "WARN" "Low object count in curated data: $object_count"
    fi
    
    # Check for key tables
    local key_tables=("product_flat_all" "product_flat" "product_flat_2_category")
    for table in "${key_tables[@]}"; do
        if aws s3 ls "${CURATED_PATH}/${table}/" &> /dev/null; then
            local table_objects=$(aws s3 ls "${CURATED_PATH}/${table}/" --recursive | wc -l)
            log "INFO" "Table $table has $table_objects objects"
        else
            log "ERROR" "Key table missing: $table"
            return 1
        fi
    done
    
    log "INFO" "Pipeline results validation completed"
}

# Main execution function
main() {
    local script_start_time=$(date +%s)
    
    log "INFO" "=== Starting Optimized Elasticsearch to Data Lake Pipeline ==="
    log "INFO" "Timestamp: $(date)"
    log "INFO" "Log file: $LOG_FILE"
    log "INFO" "Configuration: MAX_PARALLEL_JOBS=$MAX_PARALLEL_JOBS, AWS_CLI_MAX_BANDWIDTH=$AWS_CLI_MAX_BANDWIDTH"
    
    # Start resource monitoring in background
    monitor_resources &
    local monitor_pid=$!
    
    # Trap to cleanup background processes
    trap "kill $monitor_pid 2>/dev/null || true" EXIT
    
    # Execute pipeline steps
    check_prerequisites
    backup_existing_data
    cleanup_curated_data
    run_optimized_pipeline
    setup_iceberg_tables
    validate_results
    
    # Stop EC2 Elasticsearch instance (if needed)
    log "INFO" "Stopping EC2 Elasticsearch instance"
    if aws lambda invoke \
        --function-name elasticsearchSnapshotTrigger \
        --payload '{"actionInstance": false}' \
        --region ap-southeast-1 \
        /tmp/lambda_response.json &> /dev/null; then
        log "INFO" "EC2 Elasticsearch instance stop triggered"
    else
        log "WARN" "Failed to trigger EC2 Elasticsearch instance stop"
    fi
    
    # Calculate total execution time
    local script_end_time=$(date +%s)
    local total_duration=$((script_end_time - script_start_time))
    
    log "INFO" "=== Pipeline Completed Successfully ==="
    log "INFO" "Total execution time: ${total_duration}s ($(($total_duration / 60))m $(($total_duration % 60))s)"
    
    # Send success notification
    success_handler $total_duration
    
    # Cleanup
    kill $monitor_pid 2>/dev/null || true
}

# Handle script interruption
interrupt_handler() {
    log "WARN" "Pipeline interrupted by user"
    
    # Cleanup background processes
    jobs -p | xargs -r kill 2>/dev/null || true
    
    # Send interruption notification
    if [[ -f "$EMAIL_SCRIPT" ]]; then
        python3 "$EMAIL_SCRIPT" \
            --subject "⚠️ Elasticsearch Pipeline Interrupted" \
            --body "Pipeline was interrupted by user. Check logs: $LOG_FILE" \
            --level "warning"
    fi
    
    exit 130
}

# Set interrupt trap
trap interrupt_handler SIGINT SIGTERM

# Execute main function
main "$@"