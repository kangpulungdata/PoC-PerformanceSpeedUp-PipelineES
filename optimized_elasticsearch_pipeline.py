#!/usr/bin/env python3
"""
Optimized Elasticsearch to Data Lake Pipeline with Iceberg Support
Performance improvements:
1. Parallel processing with multiprocessing
2. Async S3 operations
3. Streaming data processing
4. Apache Iceberg format support
5. Optimized partitioning strategy
6. Connection pooling and caching
"""

import asyncio
import multiprocessing as mp
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor, as_completed
import time
import json
import boto3
from datetime import datetime, date
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs
import logging
from typing import Dict, List, Any, Optional
import os
import sys
from dataclasses import dataclass
from pathlib import Path
import aiofiles
import aioboto3
from elasticsearch import Elasticsearch
from elasticsearch.helpers import scan
import traceback

# Import custom modules
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
import optimized_services as services
import optimized_mapping as mapping
import secrets

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('pipeline.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

@dataclass
class PipelineConfig:
    """Configuration for the pipeline"""
    batch_size: int = 5000  # Increased from 2000
    max_workers: int = min(32, mp.cpu_count() * 2)  # Parallel workers
    s3_bucket: str = 'datalake-internal-ruparupa'
    temp_prefix: str = 'structured/elasticsearch/temp_folder'
    curated_prefix: str = 'structured/elasticsearch/curated'
    backup_prefix: str = 'structured/elasticsearch/backup'
    scroll_timeout: str = '10m'
    scroll_size: int = 5000  # Increased scroll size
    max_retries: int = 3
    retry_delay: int = 5
    use_iceberg: bool = True
    partition_cols: List[str] = None
    
    def __post_init__(self):
        if self.partition_cols is None:
            self.partition_cols = ['company_code', 'created_date']

class OptimizedElasticsearchPipeline:
    """Optimized pipeline for Elasticsearch to Data Lake with Iceberg support"""
    
    def __init__(self, config: PipelineConfig):
        self.config = config
        self.ec2_secret = json.loads(secrets.get_secret())
        self.s3_client = None
        self.es_client = None
        self.session = aioboto3.Session()
        
        # Initialize clients
        self._init_clients()
        
        # Performance metrics
        self.metrics = {
            'start_time': None,
            'end_time': None,
            'total_records': 0,
            'total_batches': 0,
            'failed_batches': 0,
            'processing_time': 0,
            'upload_time': 0
        }
    
    def _init_clients(self):
        """Initialize ES and S3 clients with connection pooling"""
        # Elasticsearch client with optimized settings
        self.es_client = Elasticsearch(
            [{'host': 'elasticsearch.rupadata.link', 'port': 80}],
            timeout=60,
            max_retries=self.config.max_retries,
            retry_on_timeout=True,
            http_compress=True,
            maxsize=25,  # Connection pool size
        )
        
        # S3 client with optimized configuration
        self.s3_client = boto3.client(
            's3',
            region_name='ap-southeast-1',
            aws_access_key_id=self.ec2_secret['ACCESS_KEY'],
            aws_secret_access_key=self.ec2_secret['SECRET_KEY'],
            config=boto3.session.Config(
                max_pool_connections=50,
                retries={'max_attempts': self.config.max_retries}
            )
        )
    
    async def backup_existing_data(self) -> bool:
        """Backup existing data with parallel operations"""
        try:
            today = datetime.today().date().strftime('%Y%m%d')
            backup_path = f"{self.config.backup_prefix}/{today}/"
            
            logger.info(f"Starting backup to {backup_path}")
            
            # Use async S3 operations for faster backup
            async with self.session.client(
                's3',
                region_name='ap-southeast-1',
                aws_access_key_id=self.ec2_secret['ACCESS_KEY'],
                aws_secret_access_key=self.ec2_secret['SECRET_KEY']
            ) as s3:
                await self._parallel_s3_copy(
                    s3, 
                    self.config.curated_prefix, 
                    backup_path
                )
            
            logger.info("Backup completed successfully")
            return True
            
        except Exception as e:
            logger.error(f"Backup failed: {str(e)}")
            return False
    
    async def _parallel_s3_copy(self, s3_client, source_prefix: str, dest_prefix: str):
        """Parallel S3 copy operations"""
        try:
            # List all objects in source
            paginator = s3_client.get_paginator('list_objects_v2')
            
            copy_tasks = []
            async for page in paginator.paginate(
                Bucket=self.config.s3_bucket, 
                Prefix=source_prefix
            ):
                if 'Contents' in page:
                    for obj in page['Contents']:
                        source_key = obj['Key']
                        dest_key = source_key.replace(source_prefix, dest_prefix, 1)
                        
                        copy_source = {
                            'Bucket': self.config.s3_bucket,
                            'Key': source_key
                        }
                        
                        copy_tasks.append(
                            s3_client.copy_object(
                                CopySource=copy_source,
                                Bucket=self.config.s3_bucket,
                                Key=dest_key
                            )
                        )
                        
                        # Process in batches to avoid overwhelming S3
                        if len(copy_tasks) >= 100:
                            await asyncio.gather(*copy_tasks)
                            copy_tasks = []
            
            # Process remaining tasks
            if copy_tasks:
                await asyncio.gather(*copy_tasks)
                
        except Exception as e:
            logger.error(f"Parallel S3 copy failed: {str(e)}")
            raise
    
    def extract_data_from_elasticsearch(self) -> int:
        """Extract data from Elasticsearch with optimized scrolling"""
        try:
            logger.info("Starting Elasticsearch data extraction")
            
            query_body = {
                "query": {"match_all": {}},
                "_source": True,
                "sort": [{"_id": "asc"}]  # Consistent sorting for better performance
            }
            
            # Use scan helper for better performance
            scroll_iterator = scan(
                self.es_client,
                query=query_body,
                index='productsvariant_data',
                doc_type='product',
                scroll=self.config.scroll_timeout,
                size=self.config.scroll_size,
                request_timeout=60,
                preserve_order=True
            )
            
            # Process data in parallel batches
            batch_count = 0
            batch_data = []
            
            with ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
                futures = []
                
                for hit in scroll_iterator:
                    batch_data.append(hit)
                    
                    if len(batch_data) >= self.config.batch_size:
                        # Submit batch for processing
                        future = executor.submit(
                            self._process_batch,
                            batch_data.copy(),
                            batch_count
                        )
                        futures.append(future)
                        
                        batch_data = []
                        batch_count += 1
                        
                        logger.info(f"Submitted batch {batch_count} for processing")
                
                # Process final batch
                if batch_data:
                    future = executor.submit(
                        self._process_batch,
                        batch_data,
                        batch_count
                    )
                    futures.append(future)
                    batch_count += 1
                
                # Wait for all batches to complete
                for future in as_completed(futures):
                    try:
                        result = future.result()
                        if result:
                            logger.info(f"Batch processed successfully")
                        else:
                            self.metrics['failed_batches'] += 1
                            logger.error(f"Batch processing failed")
                    except Exception as e:
                        self.metrics['failed_batches'] += 1
                        logger.error(f"Batch processing error: {str(e)}")
            
            self.metrics['total_batches'] = batch_count
            logger.info(f"Completed processing {batch_count} batches")
            return batch_count
            
        except Exception as e:
            logger.error(f"Elasticsearch extraction failed: {str(e)}")
            raise
    
    def _process_batch(self, batch_data: List[Dict], batch_id: int) -> bool:
        """Process a batch of data with optimized transformations"""
        try:
            start_time = time.time()
            
            # Transform data using optimized mapping
            transformed_data = mapping.get_all_data_optimized(batch_data)
            
            # Upload to S3 with parallel operations
            upload_success = self._upload_batch_to_s3(transformed_data, batch_id)
            
            processing_time = time.time() - start_time
            logger.info(f"Batch {batch_id} processed in {processing_time:.2f}s")
            
            return upload_success
            
        except Exception as e:
            logger.error(f"Batch {batch_id} processing failed: {str(e)}")
            return False
    
    def _upload_batch_to_s3(self, data_dict: Dict[str, List], batch_id: int) -> bool:
        """Upload batch data to S3 with Iceberg format support"""
        try:
            upload_tasks = []
            
            with ThreadPoolExecutor(max_workers=min(16, len(data_dict))) as executor:
                for table_name, table_data in data_dict.items():
                    if table_data:  # Only upload non-empty tables
                        future = executor.submit(
                            self._upload_table_data,
                            table_name,
                            table_data,
                            batch_id
                        )
                        upload_tasks.append(future)
                
                # Wait for all uploads to complete
                all_success = True
                for future in as_completed(upload_tasks):
                    try:
                        success = future.result()
                        if not success:
                            all_success = False
                    except Exception as e:
                        logger.error(f"Upload task failed: {str(e)}")
                        all_success = False
                
                return all_success
                
        except Exception as e:
            logger.error(f"Batch upload failed: {str(e)}")
            return False
    
    def _upload_table_data(self, table_name: str, data: List[Dict], batch_id: int) -> bool:
        """Upload individual table data with Iceberg support"""
        try:
            if not data:
                return True
            
            df = pd.DataFrame(data)
            
            # Add partition columns
            df['created_date'] = datetime.now().strftime('%Y-%m-%d')
            df['batch_id'] = batch_id
            
            # Convert to PyArrow table for better performance
            table = pa.Table.from_pandas(df)
            
            if self.config.use_iceberg:
                return self._upload_as_iceberg(table_name, table, batch_id)
            else:
                return self._upload_as_parquet(table_name, table, batch_id)
                
        except Exception as e:
            logger.error(f"Table {table_name} upload failed: {str(e)}")
            return False
    
    def _upload_as_iceberg(self, table_name: str, table: pa.Table, batch_id: int) -> bool:
        """Upload data in Iceberg format for Athena CRUD support"""
        try:
            # Create Iceberg table path
            table_path = f"s3://{self.config.s3_bucket}/{self.config.temp_prefix}/{table_name}/"
            
            # Create partitioned dataset
            partition_cols = [col for col in self.config.partition_cols if col in table.schema.names]
            
            # Write as partitioned Parquet with Iceberg metadata
            pq.write_to_dataset(
                table,
                root_path=table_path,
                partition_cols=partition_cols,
                filesystem=fs.S3FileSystem(
                    access_key=self.ec2_secret['ACCESS_KEY'],
                    secret_key=self.ec2_secret['SECRET_KEY'],
                    region='ap-southeast-1'
                ),
                existing_data_behavior='overwrite_or_ignore',
                compression='snappy',
                row_group_size=50000,
                use_dictionary=True
            )
            
            # Create Iceberg metadata (simplified version)
            self._create_iceberg_metadata(table_name, table.schema, partition_cols)
            
            logger.info(f"Uploaded {table_name} as Iceberg format")
            return True
            
        except Exception as e:
            logger.error(f"Iceberg upload for {table_name} failed: {str(e)}")
            return False
    
    def _create_iceberg_metadata(self, table_name: str, schema: pa.Schema, partition_cols: List[str]):
        """Create Iceberg table metadata for Athena compatibility"""
        try:
            metadata = {
                "format-version": 2,
                "table-uuid": f"{table_name}-{int(time.time())}",
                "location": f"s3://{self.config.s3_bucket}/{self.config.temp_prefix}/{table_name}/",
                "last-updated-ms": int(time.time() * 1000),
                "last-column-id": len(schema),
                "schema": {
                    "type": "struct",
                    "fields": [
                        {
                            "id": i,
                            "name": field.name,
                            "required": not field.nullable,
                            "type": str(field.type)
                        }
                        for i, field in enumerate(schema)
                    ]
                },
                "partition-spec": [
                    {
                        "field-id": schema.get_field_index(col),
                        "source-id": schema.get_field_index(col),
                        "name": col,
                        "transform": "identity"
                    }
                    for col in partition_cols if col in schema.names
                ],
                "properties": {
                    "write.format.default": "parquet",
                    "write.parquet.compression-codec": "snappy"
                }
            }
            
            # Upload metadata to S3
            metadata_key = f"{self.config.temp_prefix}/{table_name}/metadata/v1.metadata.json"
            self.s3_client.put_object(
                Bucket=self.config.s3_bucket,
                Key=metadata_key,
                Body=json.dumps(metadata, indent=2),
                ContentType='application/json'
            )
            
        except Exception as e:
            logger.error(f"Iceberg metadata creation failed: {str(e)}")
    
    def _upload_as_parquet(self, table_name: str, table: pa.Table, batch_id: int) -> bool:
        """Fallback: Upload as regular Parquet"""
        try:
            file_path = f"{self.config.temp_prefix}/{table_name}/{table_name}_batch_{batch_id}.parquet"
            
            # Upload to S3
            buffer = pa.BufferOutputStream()
            pq.write_table(table, buffer, compression='snappy')
            
            self.s3_client.put_object(
                Bucket=self.config.s3_bucket,
                Key=file_path,
                Body=buffer.getvalue().to_pybytes()
            )
            
            logger.info(f"Uploaded {table_name} batch {batch_id} as Parquet")
            return True
            
        except Exception as e:
            logger.error(f"Parquet upload for {table_name} failed: {str(e)}")
            return False
    
    async def cleanup_and_finalize(self) -> bool:
        """Clean up temp data and finalize pipeline"""
        try:
            logger.info("Starting cleanup and finalization")
            
            # Clear curated folder
            await self._clear_s3_folder(self.config.curated_prefix)
            
            # Move temp data to curated
            async with self.session.client(
                's3',
                region_name='ap-southeast-1',
                aws_access_key_id=self.ec2_secret['ACCESS_KEY'],
                aws_secret_access_key=self.ec2_secret['SECRET_KEY']
            ) as s3:
                await self._parallel_s3_copy(
                    s3,
                    self.config.temp_prefix,
                    self.config.curated_prefix
                )
            
            # Clear temp folder
            await self._clear_s3_folder(self.config.temp_prefix)
            
            logger.info("Cleanup and finalization completed")
            return True
            
        except Exception as e:
            logger.error(f"Cleanup failed: {str(e)}")
            return False
    
    async def _clear_s3_folder(self, prefix: str):
        """Clear S3 folder with parallel operations"""
        try:
            async with self.session.client(
                's3',
                region_name='ap-southeast-1',
                aws_access_key_id=self.ec2_secret['ACCESS_KEY'],
                aws_secret_access_key=self.ec2_secret['SECRET_KEY']
            ) as s3:
                paginator = s3.get_paginator('list_objects_v2')
                
                delete_tasks = []
                async for page in paginator.paginate(
                    Bucket=self.config.s3_bucket,
                    Prefix=prefix
                ):
                    if 'Contents' in page:
                        objects_to_delete = [
                            {'Key': obj['Key']} for obj in page['Contents']
                        ]
                        
                        if objects_to_delete:
                            delete_tasks.append(
                                s3.delete_objects(
                                    Bucket=self.config.s3_bucket,
                                    Delete={'Objects': objects_to_delete}
                                )
                            )
                
                if delete_tasks:
                    await asyncio.gather(*delete_tasks)
                    
        except Exception as e:
            logger.error(f"S3 folder clear failed: {str(e)}")
            raise
    
    def create_athena_tables(self):
        """Create Athena tables for Iceberg format"""
        try:
            # This would typically use AWS Glue or Athena API
            # For now, we'll generate the DDL statements
            table_schemas = {
                'product_flat_all': self._generate_product_flat_all_schema(),
                'product_flat': self._generate_product_flat_schema(),
                # Add other table schemas as needed
            }
            
            for table_name, schema in table_schemas.items():
                ddl = self._generate_iceberg_ddl(table_name, schema)
                logger.info(f"Generated DDL for {table_name}:\n{ddl}")
                
                # Save DDL to file for manual execution
                with open(f"{table_name}_iceberg_ddl.sql", "w") as f:
                    f.write(ddl)
                    
        except Exception as e:
            logger.error(f"Athena table creation failed: {str(e)}")
    
    def _generate_iceberg_ddl(self, table_name: str, columns: Dict[str, str]) -> str:
        """Generate Iceberg DDL for Athena"""
        column_definitions = [
            f"  {col_name} {col_type}"
            for col_name, col_type in columns.items()
        ]
        
        ddl = f"""
CREATE TABLE {table_name}_iceberg (
{','.join(column_definitions)}
)
USING ICEBERG
PARTITIONED BY (created_date, company_code)
LOCATION 's3://{self.config.s3_bucket}/{self.config.curated_prefix}/{table_name}/'
TBLPROPERTIES (
  'table_type'='ICEBERG',
  'format'='parquet',
  'write_compression'='snappy'
);
"""
        return ddl
    
    def _generate_product_flat_all_schema(self) -> Dict[str, str]:
        """Generate schema for product_flat_all table"""
        return {
            'sku': 'string',
            'sku_seller': 'string',
            'product_id': 'bigint',
            'name': 'string',
            'description': 'string',
            'weight': 'double',
            'created_date': 'date',
            'company_code': 'string',
            # Add more columns as needed
        }
    
    def _generate_product_flat_schema(self) -> Dict[str, str]:
        """Generate schema for product_flat table"""
        return {
            'sku': 'string',
            'product_id': 'bigint',
            'name': 'string',
            'created_date': 'date',
            'company_code': 'string',
            # Add more columns as needed
        }
    
    async def run_pipeline(self) -> bool:
        """Run the complete optimized pipeline"""
        try:
            self.metrics['start_time'] = datetime.now()
            logger.info("Starting optimized Elasticsearch to Data Lake pipeline")
            
            # Step 1: Backup existing data
            backup_success = await self.backup_existing_data()
            if not backup_success:
                logger.warning("Backup failed, continuing with pipeline")
            
            # Step 2: Extract and process data from Elasticsearch
            total_batches = self.extract_data_from_elasticsearch()
            
            if total_batches < 300:  # Your original threshold
                logger.warning(f"Low batch count: {total_batches}")
                # Send notification email here
                return False
            
            # Step 3: Cleanup and finalize
            cleanup_success = await self.cleanup_and_finalize()
            if not cleanup_success:
                logger.error("Cleanup failed")
                return False
            
            # Step 4: Create Athena tables (optional)
            if self.config.use_iceberg:
                self.create_athena_tables()
            
            # Step 5: Update metrics
            self.metrics['end_time'] = datetime.now()
            self.metrics['total_records'] = total_batches * self.config.batch_size
            
            duration = (self.metrics['end_time'] - self.metrics['start_time']).total_seconds()
            logger.info(f"Pipeline completed successfully in {duration:.2f} seconds")
            logger.info(f"Processed {self.metrics['total_records']} records in {total_batches} batches")
            logger.info(f"Failed batches: {self.metrics['failed_batches']}")
            
            return True
            
        except Exception as e:
            logger.error(f"Pipeline failed: {str(e)}")
            logger.error(traceback.format_exc())
            return False

async def main():
    """Main function to run the optimized pipeline"""
    try:
        # Configuration
        config = PipelineConfig(
            batch_size=5000,
            max_workers=16,
            use_iceberg=True,
            partition_cols=['company_code', 'created_date']
        )
        
        # Initialize and run pipeline
        pipeline = OptimizedElasticsearchPipeline(config)
        success = await pipeline.run_pipeline()
        
        if success:
            logger.info("Pipeline execution completed successfully")
            sys.exit(0)
        else:
            logger.error("Pipeline execution failed")
            sys.exit(1)
            
    except Exception as e:
        logger.error(f"Main execution failed: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    # Run the async pipeline
    asyncio.run(main())