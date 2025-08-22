#!/usr/bin/env python3
"""
Iceberg Table Manager for Athena
Handles creation and management of Iceberg tables for CRUD operations
"""

import boto3
import json
import time
import logging
from typing import Dict, List, Optional, Any
from datetime import datetime
import pandas as pd
from pathlib import Path

logger = logging.getLogger(__name__)

class IcebergTableManager:
    """Manages Iceberg tables in AWS Athena for CRUD operations"""
    
    def __init__(self, 
                 database_name: str = 'elasticsearch_datalake',
                 s3_bucket: str = 'datalake-internal-ruparupa',
                 s3_prefix: str = 'structured/elasticsearch/curated',
                 athena_results_bucket: str = 'datalake-internal-ruparupa',
                 athena_results_prefix: str = 'athena-results'):
        
        self.database_name = database_name
        self.s3_bucket = s3_bucket
        self.s3_prefix = s3_prefix
        self.athena_results_bucket = athena_results_bucket
        self.athena_results_prefix = athena_results_prefix
        
        # Initialize AWS clients
        self.athena_client = boto3.client('athena', region_name='ap-southeast-1')
        self.glue_client = boto3.client('glue', region_name='ap-southeast-1')
        self.s3_client = boto3.client('s3', region_name='ap-southeast-1')
        
        # Table schemas
        self.table_schemas = self._define_table_schemas()
    
    def _define_table_schemas(self) -> Dict[str, Dict[str, str]]:
        """Define schemas for all Iceberg tables"""
        return {
            'product_flat_all': {
                'sku': 'string',
                'sku_seller': 'string', 
                'product_id': 'bigint',
                'attribute_set_id': 'bigint',
                'attribute_variant_set_id': 'bigint',
                'ownfleet_template_id': 'bigint',
                'brand_id': 'bigint',
                'supplier_id': 'bigint',
                'name': 'string',
                'name_sap': 'string',
                'product_group': 'string',
                'product_group_retail': 'string',
                'department_name': 'string',
                'department_bu': 'bigint',
                'block_sisco': 'string',
                'department_sisco': 'string',
                'department_sisco_desc': 'string',
                'description': 'string',
                'package_content': 'string',
                'weight': 'double',
                'manufacture_no': 'string',
                'specification': 'string',
                'how_to_use': 'string',
                'tips_trick': 'string',
                'product_width': 'double',
                'product_height': 'double',
                'product_length': 'double',
                'packaging_uom': 'string',
                'packaging_width': 'double',
                'packaging_height': 'double',
                'packaging_length': 'double',
                'case_uom': 'string',
                'case_width': 'double',
                'case_height': 'double',
                'case_length': 'double',
                'bom_uom': 'string',
                'bom_width': 'double',
                'bom_height': 'double',
                'bom_length': 'double',
                'bom_volume': 'double',
                'is_bom': 'boolean',
                'is_stack': 'int',
                'packaging_stack_coefficient': 'double',
                'single_packaging_weight': 'double',
                'variant_is_in_stock_ahi': 'int',
                'variant_is_in_stock_odi': 'int',
                'variant_is_in_stock_hci': 'int',
                'variant_is_in_stock_tgi': 'int',
                'product_is_in_stock_ahi': 'int',
                'product_is_in_stock_odi': 'int',
                'product_is_in_stock_hci': 'int',
                'product_is_in_stock_tgi': 'int',
                'label_ahi': 'string',
                'label_odi': 'string',
                'label_hci': 'string',
                'label_tgi': 'string',
                'company_code_ahi': 'int',
                'company_code_odi': 'int',
                'company_code_hci': 'int',
                'company_code_tgi': 'int',
                'default_selling_price': 'double',
                'default_discount_percentage': 'double',
                'shared_commision': 'double',
                'warranty_services': 'string',
                'warranty_unit': 'string',
                'warranty_code': 'string',
                'warranty_part': 'string',
                'warranty_contributor': 'string',
                'tag_search': 'string',
                'meta_description': 'string',
                'meta_title': 'string',
                'meta_keyword': 'string',
                'additional_header': 'string',
                'default_sort': 'int',
                'related_product': 'string',
                'basic_data_text': 'string',
                'vendor_source_list': 'string',
                'characteristic': 'string',
                'url_key': 'string',
                'inline_script': 'string',
                'remark_buyer_bu': 'string',
                'remark_content': 'string',
                'status_content': 'string',
                'status_mp': 'string',
                'status_buyer_mp': 'string',
                'status_buyer': 'string',
                'status_image': 'string',
                'follow_default_images': 'int',
                'follow_default_videos': 'int',
                'v_created_at': 'timestamp',
                'v_updated_at': 'timestamp',
                'created_at': 'timestamp',
                'updated_at': 'timestamp',
                'publish_date': 'timestamp',
                'v_status': 'int',
                'status': 'int',
                'priority': 'int',
                'is_default': 'int',
                'is_accessories': 'int',
                'is_sparepart': 'int',
                'is_extended': 'int',
                'status_retail': 'int',
                'v_status_retail': 'int',
                'supply_source': 'string',
                'consignment_control': 'string',
                'purchasing_org': 'string',
                'ah_sisco': 'string',
                'lock_dimension': 'int',
                'buyer_remark': 'string',
                'description_mobile': 'string',
                'replacement_product': 'string',
                'extended_at': 'timestamp',
                'is_limited_stock': 'boolean',
                'limited_stock': 'int',
                'is_augmented_reality_enabled': 'boolean',
                # Partition columns
                'created_date': 'date',
                'company_code': 'string',
                'batch_id': 'int'
            },
            'product_flat': {
                'sku': 'string',
                'sku_seller': 'string',
                'product_id': 'bigint',
                'name': 'string',
                'description': 'string',
                'weight': 'double',
                'created_at': 'timestamp',
                'updated_at': 'timestamp',
                'status': 'int',
                'created_date': 'date',
                'company_code': 'string',
                'batch_id': 'int'
            },
            'product_flat_2_category': {
                'product_id': 'bigint',
                'category_id': 'bigint',
                'breadcrumb_position': 'int',
                'name': 'string',
                'priority': 'int',
                'url_key': 'string',
                'created_date': 'date',
                'company_code': 'string',
                'batch_id': 'int'
            },
            'product_flat_2_attribute': {
                'product_id': 'bigint',
                'attribute_id': 'bigint',
                'option_id': 'bigint',
                'unit_option_id': 'bigint',
                'attribute_name': 'string',
                'attribute_type': 'string',
                'attribute_label': 'string',
                'attribute_value': 'string',
                'attribute_unit_value': 'string',
                'option_value': 'string',
                'unit_option_value': 'string',
                'is_filtering': 'int',
                'is_visible_on_frontend': 'int',
                'created_date': 'date',
                'company_code': 'string',
                'batch_id': 'int'
            },
            'product_flat_image': {
                'sku': 'string',
                'image_url': 'string',
                'image_beta_url': 'string',
                'angle': 'int',
                'status': 'int',
                'created_date': 'date',
                'company_code': 'string',
                'batch_id': 'int'
            },
            'product_flat_video': {
                'sku': 'string',
                'video_url': 'string',
                'video_beta_url': 'string',
                'priority': 'int',
                'status': 'int',
                'created_date': 'date',
                'company_code': 'string',
                'batch_id': 'int'
            },
            'product_flat_extra_info': {
                'sku': 'string',
                'product_id': 'bigint',
                'is_limited_stock': 'boolean',
                'limited_stock': 'int',
                'is_augmented_reality_enabled': 'boolean',
                'is_apply_multiple': 'boolean',
                'minimum_order': 'int',
                'review_score_odi': 'double',
                'review_total_odi': 'int',
                'review_last_updated_odi': 'timestamp',
                'review_rating_odi': 'double',
                'review_rating_sum_odi': 'int',
                'created_date': 'date',
                'company_code': 'string',
                'batch_id': 'int'
            }
        }
    
    def create_database_if_not_exists(self) -> bool:
        """Create Athena database if it doesn't exist"""
        try:
            create_db_query = f"""
            CREATE DATABASE IF NOT EXISTS {self.database_name}
            COMMENT 'Elasticsearch data lake with Iceberg support'
            LOCATION 's3://{self.s3_bucket}/{self.s3_prefix}/'
            """
            
            query_id = self._execute_athena_query(create_db_query)
            if self._wait_for_query_completion(query_id):
                logger.info(f"Database {self.database_name} created successfully")
                return True
            else:
                logger.error(f"Failed to create database {self.database_name}")
                return False
                
        except Exception as e:
            logger.error(f"Error creating database: {str(e)}")
            return False
    
    def create_iceberg_table(self, table_name: str, drop_if_exists: bool = False) -> bool:
        """Create an Iceberg table in Athena"""
        try:
            if table_name not in self.table_schemas:
                logger.error(f"Schema not defined for table {table_name}")
                return False
            
            schema = self.table_schemas[table_name]
            
            # Drop table if requested
            if drop_if_exists:
                self.drop_table(table_name)
            
            # Generate DDL
            ddl = self._generate_iceberg_ddl(table_name, schema)
            
            # Execute DDL
            query_id = self._execute_athena_query(ddl)
            if self._wait_for_query_completion(query_id):
                logger.info(f"Iceberg table {table_name} created successfully")
                return True
            else:
                logger.error(f"Failed to create Iceberg table {table_name}")
                return False
                
        except Exception as e:
            logger.error(f"Error creating Iceberg table {table_name}: {str(e)}")
            return False
    
    def _generate_iceberg_ddl(self, table_name: str, schema: Dict[str, str]) -> str:
        """Generate Iceberg DDL for Athena"""
        
        # Separate partition columns
        partition_cols = ['created_date', 'company_code']
        regular_cols = {k: v for k, v in schema.items() if k not in partition_cols}
        
        # Generate column definitions
        column_definitions = [
            f"  `{col_name}` {col_type}"
            for col_name, col_type in regular_cols.items()
        ]
        
        # Add partition columns at the end
        for col in partition_cols:
            if col in schema:
                column_definitions.append(f"  `{col}` {schema[col]}")
        
        columns_str = ',\n'.join(column_definitions)
        
        ddl = f"""
CREATE TABLE {self.database_name}.{table_name} (
{columns_str}
)
USING ICEBERG
PARTITIONED BY (`created_date`, `company_code`)
LOCATION 's3://{self.s3_bucket}/{self.s3_prefix}/{table_name}/'
TBLPROPERTIES (
  'table_type'='ICEBERG',
  'format'='parquet',
  'write_compression'='snappy',
  'optimize_rewrite_delete_file_threshold'='10',
  'write.target-file-size-bytes'='134217728'
)
        """.strip()
        
        return ddl
    
    def drop_table(self, table_name: str) -> bool:
        """Drop a table if it exists"""
        try:
            drop_query = f"DROP TABLE IF EXISTS {self.database_name}.{table_name}"
            query_id = self._execute_athena_query(drop_query)
            
            if self._wait_for_query_completion(query_id):
                logger.info(f"Table {table_name} dropped successfully")
                return True
            else:
                logger.warning(f"Failed to drop table {table_name}")
                return False
                
        except Exception as e:
            logger.error(f"Error dropping table {table_name}: {str(e)}")
            return False
    
    def create_all_tables(self, drop_if_exists: bool = False) -> bool:
        """Create all Iceberg tables"""
        try:
            # Create database first
            if not self.create_database_if_not_exists():
                return False
            
            success_count = 0
            total_tables = len(self.table_schemas)
            
            for table_name in self.table_schemas.keys():
                if self.create_iceberg_table(table_name, drop_if_exists):
                    success_count += 1
                else:
                    logger.error(f"Failed to create table {table_name}")
            
            logger.info(f"Created {success_count}/{total_tables} tables successfully")
            return success_count == total_tables
            
        except Exception as e:
            logger.error(f"Error creating all tables: {str(e)}")
            return False
    
    def insert_data_to_iceberg_table(self, table_name: str, data_location: str) -> bool:
        """Insert data into Iceberg table from S3 location"""
        try:
            # Use INSERT INTO with SELECT from external table or direct S3 path
            insert_query = f"""
            INSERT INTO {self.database_name}.{table_name}
            SELECT * FROM read_parquet('s3://{self.s3_bucket}/{data_location}')
            """
            
            query_id = self._execute_athena_query(insert_query)
            if self._wait_for_query_completion(query_id):
                logger.info(f"Data inserted into {table_name} successfully")
                return True
            else:
                logger.error(f"Failed to insert data into {table_name}")
                return False
                
        except Exception as e:
            logger.error(f"Error inserting data into {table_name}: {str(e)}")
            return False
    
    def optimize_table(self, table_name: str) -> bool:
        """Optimize Iceberg table (compaction)"""
        try:
            optimize_query = f"""
            OPTIMIZE {self.database_name}.{table_name}
            REWRITE DATA USING BIN_PACK
            """
            
            query_id = self._execute_athena_query(optimize_query)
            if self._wait_for_query_completion(query_id, timeout_minutes=30):
                logger.info(f"Table {table_name} optimized successfully")
                return True
            else:
                logger.error(f"Failed to optimize table {table_name}")
                return False
                
        except Exception as e:
            logger.error(f"Error optimizing table {table_name}: {str(e)}")
            return False
    
    def vacuum_table(self, table_name: str, older_than_days: int = 7) -> bool:
        """Remove old snapshots and orphaned files"""
        try:
            vacuum_query = f"""
            VACUUM {self.database_name}.{table_name}
            RETAIN {older_than_days} DAYS
            """
            
            query_id = self._execute_athena_query(vacuum_query)
            if self._wait_for_query_completion(query_id, timeout_minutes=20):
                logger.info(f"Table {table_name} vacuumed successfully")
                return True
            else:
                logger.error(f"Failed to vacuum table {table_name}")
                return False
                
        except Exception as e:
            logger.error(f"Error vacuuming table {table_name}: {str(e)}")
            return False
    
    def get_table_statistics(self, table_name: str) -> Dict[str, Any]:
        """Get table statistics"""
        try:
            stats_query = f"""
            DESCRIBE EXTENDED {self.database_name}.{table_name}
            """
            
            query_id = self._execute_athena_query(stats_query)
            if self._wait_for_query_completion(query_id):
                results = self._get_query_results(query_id)
                return {'success': True, 'results': results}
            else:
                return {'success': False, 'error': 'Query failed'}
                
        except Exception as e:
            logger.error(f"Error getting table statistics for {table_name}: {str(e)}")
            return {'success': False, 'error': str(e)}
    
    def _execute_athena_query(self, query: str) -> str:
        """Execute Athena query and return query execution ID"""
        try:
            response = self.athena_client.start_query_execution(
                QueryString=query,
                ResultConfiguration={
                    'OutputLocation': f's3://{self.athena_results_bucket}/{self.athena_results_prefix}/'
                },
                WorkGroup='primary'
            )
            return response['QueryExecutionId']
        except Exception as e:
            logger.error(f"Error executing Athena query: {str(e)}")
            raise
    
    def _wait_for_query_completion(self, query_id: str, timeout_minutes: int = 10) -> bool:
        """Wait for Athena query to complete"""
        try:
            timeout_seconds = timeout_minutes * 60
            start_time = time.time()
            
            while time.time() - start_time < timeout_seconds:
                response = self.athena_client.get_query_execution(
                    QueryExecutionId=query_id
                )
                
                status = response['QueryExecution']['Status']['State']
                
                if status == 'SUCCEEDED':
                    return True
                elif status in ['FAILED', 'CANCELLED']:
                    error_msg = response['QueryExecution']['Status'].get('StateChangeReason', 'Unknown error')
                    logger.error(f"Query {query_id} failed: {error_msg}")
                    return False
                
                time.sleep(5)  # Wait 5 seconds before checking again
            
            logger.error(f"Query {query_id} timed out after {timeout_minutes} minutes")
            return False
            
        except Exception as e:
            logger.error(f"Error waiting for query completion: {str(e)}")
            return False
    
    def _get_query_results(self, query_id: str) -> List[Dict]:
        """Get results from completed Athena query"""
        try:
            paginator = self.athena_client.get_paginator('get_query_results')
            results = []
            
            for page in paginator.paginate(QueryExecutionId=query_id):
                for row in page['ResultSet']['Rows']:
                    row_data = [col.get('VarCharValue', '') for col in row['Data']]
                    results.append(row_data)
            
            return results
            
        except Exception as e:
            logger.error(f"Error getting query results: {str(e)}")
            return []
    
    def generate_sample_crud_queries(self, table_name: str = 'product_flat_all') -> Dict[str, str]:
        """Generate sample CRUD queries for testing"""
        return {
            'select': f"""
                SELECT sku, name, description, weight, created_date
                FROM {self.database_name}.{table_name}
                WHERE created_date >= current_date - interval '7' day
                LIMIT 10
            """,
            'insert': f"""
                INSERT INTO {self.database_name}.{table_name} 
                VALUES ('TEST-SKU-001', 'Test Product', 12345, 'Test Product Name', 
                        'Test Description', 1.5, current_timestamp, current_timestamp, 
                        1, current_date, 'AHI', 1)
            """,
            'update': f"""
                UPDATE {self.database_name}.{table_name}
                SET weight = 2.0, updated_at = current_timestamp
                WHERE sku = 'TEST-SKU-001'
            """,
            'delete': f"""
                DELETE FROM {self.database_name}.{table_name}
                WHERE sku = 'TEST-SKU-001'
            """,
            'merge': f"""
                MERGE INTO {self.database_name}.{table_name} AS target
                USING (
                    SELECT 'TEST-SKU-002' as sku, 'Updated Product' as name, 
                           'Updated Description' as description, 2.5 as weight
                ) AS source
                ON target.sku = source.sku
                WHEN MATCHED THEN
                    UPDATE SET name = source.name, description = source.description, 
                              weight = source.weight, updated_at = current_timestamp
                WHEN NOT MATCHED THEN
                    INSERT (sku, name, description, weight, created_at, updated_at, 
                           status, created_date, company_code, batch_id)
                    VALUES (source.sku, source.name, source.description, source.weight,
                           current_timestamp, current_timestamp, 1, current_date, 'AHI', 1)
            """
        }

def main():
    """Main function to create Iceberg tables"""
    try:
        # Initialize table manager
        manager = IcebergTableManager()
        
        # Create all tables
        logger.info("Creating Iceberg tables for CRUD operations...")
        success = manager.create_all_tables(drop_if_exists=True)
        
        if success:
            logger.info("All Iceberg tables created successfully!")
            
            # Generate sample queries
            sample_queries = manager.generate_sample_crud_queries()
            
            # Save sample queries to file
            with open('sample_crud_queries.sql', 'w') as f:
                for operation, query in sample_queries.items():
                    f.write(f"-- {operation.upper()} Query\n")
                    f.write(query.strip() + ";\n\n")
            
            logger.info("Sample CRUD queries saved to sample_crud_queries.sql")
            
        else:
            logger.error("Failed to create some tables")
            return 1
        
        return 0
        
    except Exception as e:
        logger.error(f"Main execution failed: {str(e)}")
        return 1

if __name__ == "__main__":
    import sys
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    sys.exit(main())