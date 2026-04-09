
# ============================================================================
# Notebook: Create Tables from Latest Date-Partitioned CSV Files
# Description: Automatically finds the latest date folder and creates tables
#              from all CSV files, overwriting existing tables each run
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, current_timestamp
from datetime import datetime
import re
import json

# Initialize Spark session
spark = SparkSession.builder.appName("CreateTablesFromLatestDatePartition").getOrCreate()

# ============================================================================
# CONFIGURATION - Update these values for your environment
# ============================================================================

CONFIG = {
    "catalog_name": "your_catalog",           # Unity Catalog name
    "schema_name": "your_schema",             # Schema name within catalog
    "base_path": "/path/to/your/data",        # Base path containing date folders
    "date_pattern": r'(\d{12})',              # Pattern for YYYYMMDDHHMM format
}

print("="*80)
print("TABLE CREATION FROM LATEST DATE PARTITION")
print("="*80)
print(f"Catalog: {CONFIG['catalog_name']}")
print(f"Schema: {CONFIG['schema_name']}")
print(f"Base Path: {CONFIG['base_path']}")
print("="*80)

# ============================================================================
# FUNCTION: Find Latest Date Partition
# ============================================================================

def get_latest_date_partition(base_path, date_pattern):
    """
    Scans base path and returns the latest date-partitioned folder
    
    Args:
        base_path: Base directory containing date-partitioned folders
        date_pattern: Regex pattern to match date format (YYYYMMDDHHMM)
    
    Returns:
        String: Latest date partition (e.g., '202604090000') or None
    """
    try:
        # List all folders in base path
        all_folders = dbutils.fs.ls(base_path)
        date_partitions = []
        
        # Extract date partitions from folder names
        for folder in all_folders:
            if folder.isDir():
                match = re.search(date_pattern, folder.name)
                if match:
                    date_partitions.append(match.group(1))
        
        # Return latest date (sorted in descending order)
        if date_partitions:
            return sorted(date_partitions, reverse=True)[0]
        else:
            return None
            
    except Exception as e:
        print(f"✗ Error scanning for date partitions: {str(e)}")
        return None

# ============================================================================
# FUNCTION: Process CSV File to Table
# ============================================================================

def process_csv_to_table(csv_path, table_name, catalog, schema, metadata):
    """
    Reads CSV file and creates/overwrites Delta table
    
    Args:
        csv_path: Full path to CSV file
        table_name: Name for the target table
        catalog: Unity Catalog name
        schema: Schema name
        metadata: Dictionary of metadata columns to add
    
    Returns:
        Dictionary with processing status and details
    """
    try:
        # Read CSV file with header and schema inference
        df = spark.read.format("csv") \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .load(csv_path)
        
        # Add metadata columns for tracking
        for col_name, col_value in metadata.items():
            df = df.withColumn(col_name, lit(col_value))
        
        # Add load timestamp
        df = df.withColumn("load_timestamp", current_timestamp())
        
        # Get record count before writing
        record_count = df.count()
        
        # Write to Delta table (overwrite mode)
        full_table_name = f"{catalog}.{schema}.{table_name}"
        df.write.format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(full_table_name)
        
        return {
            "status": "success",
            "table": full_table_name,
            "records": record_count
        }
        
    except Exception as e:
        return {
            "status": "failed",
            "table": f"{catalog}.{schema}.{table_name}",
            "error": str(e)
        }

# ============================================================================
# MAIN EXECUTION
# ============================================================================

print("
[STEP 1] Finding latest date partition...")

# Find the latest date-partitioned folder
latest_date = get_latest_date_partition(CONFIG["base_path"], CONFIG["date_pattern"])

if not latest_date:
    error_msg = "ERROR: No date-partitioned folders found in base path"
    print(f"✗ {error_msg}")
    dbutils.notebook.exit(error_msg)

latest_path = f"{CONFIG['base_path']}/{latest_date}"
print(f"✓ Latest date partition: {latest_date}")
print(f"✓ Processing path: {latest_path}")

# ============================================================================
# Get list of CSV files from latest date partition
# ============================================================================

print("
[STEP 2] Scanning for CSV files...")

try:
    # List all files in the latest date partition
    files = dbutils.fs.ls(latest_path)
    csv_files = [f.name for f in files if f.name.endswith('.csv')]
    
    if not csv_files:
        error_msg = f"ERROR: No CSV files found in {latest_path}"
        print(f"✗ {error_msg}")
        dbutils.notebook.exit(error_msg)
    
    print(f"✓ Found {len(csv_files)} CSV files to process")
    print(f"Files: {', '.join(csv_files)}")
    
except Exception as e:
    error_msg = f"ERROR: Cannot access path {latest_path}: {str(e)}"
    print(f"✗ {error_msg}")
    dbutils.notebook.exit(error_msg)

# ============================================================================
# Process each CSV file and create tables
# ============================================================================

print("
[STEP 3] Processing CSV files and creating tables...")
print("-" * 80)

results = []
start_time = datetime.now()

for csv_file in csv_files:
    # Extract table name from file name (remove .csv extension and convert to lowercase)
    table_name = csv_file.replace('.csv', '').lower()
    csv_path = f"{latest_path}/{csv_file}"
    
    # Metadata to add to each table
    metadata = {
        "processing_date": latest_date,
        "source_file": csv_file
    }
    
    print(f"
Processing: {csv_file}")
    print(f"  → Target table: {CONFIG['catalog_name']}.{CONFIG['schema_name']}.{table_name}")
    
    # Process the CSV file
    result = process_csv_to_table(
        csv_path,
        table_name,
        CONFIG["catalog_name"],
        CONFIG["schema_name"],
        metadata
    )
    
    results.append(result)
    
    # Print result
    if result["status"] == "success":
        print(f"  ✓ SUCCESS: Created table with {result['records']:,} records")
    else:
        print(f"  ✗ FAILED: {result['error']}")

end_time = datetime.now()
processing_duration = (end_time - start_time).total_seconds()

# ============================================================================
# Generate Summary Report
# ============================================================================

print("
" + "="*80)
print("PROCESSING SUMMARY")
print("="*80)

successful = [r for r in results if r["status"] == "success"]
failed = [r for r in results if r["status"] == "failed"]

print(f"Date Partition Processed: {latest_date}")
print(f"Total CSV Files Found: {len(csv_files)}")
print(f"Successfully Created Tables: {len(successful)}")
print(f"Failed Tables: {len(failed)}")
print(f"Processing Duration: {processing_duration:.2f} seconds")

# List successful tables
if successful:
    print(f"
✓ SUCCESSFUL TABLES ({len(successful)}):")
    total_records = 0
    for r in successful:
        print(f"  • {r['table']} - {r['records']:,} records")
        total_records += r['records']
    print(f"
  Total Records Loaded: {total_records:,}")

# List failed tables
if failed:
    print(f"
✗ FAILED TABLES ({len(failed)}):")
    for r in failed:
        print(f"  • {r['table']}")
        print(f"    Error: {r['error']}")

print("="*80)

# ============================================================================
# Exit with status
# ============================================================================

# Prepare exit message with summary
exit_summary = {
    "status": "completed_with_failures" if failed else "success",
    "date_partition": latest_date,
    "total_files": len(csv_files),
    "successful_tables": len(successful),
    "failed_tables": len(failed),
    "processing_duration_seconds": processing_duration,
    "timestamp": datetime.now().isoformat()
}

# Exit notebook with JSON summary
if failed:
    print(f"
⚠ Completed with {len(failed)} failure(s)")
    dbutils.notebook.exit(json.dumps(exit_summary))
else:
    print(f"
✓ All {len(successful)} tables created successfully!")
    dbutils.notebook.exit(json.dumps(exit_summary))

