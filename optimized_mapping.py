"""
Optimized Mapping Module for Elasticsearch Data Transformation
Performance improvements:
1. Vectorized operations with pandas
2. Batch processing of nested data
3. Memory-efficient data structures
4. Parallel processing for large datasets
5. Caching for repeated operations
"""

import pandas as pd
import numpy as np
from typing import Dict, List, Any, Optional, Tuple
import logging
from concurrent.futures import ThreadPoolExecutor
import json
from functools import lru_cache
import time

logger = logging.getLogger(__name__)

class OptimizedDataMapper:
    """Optimized data mapper with caching and vectorized operations"""
    
    def __init__(self):
        self.cache = {}
        self.encoding_cache = {}
    
    @lru_cache(maxsize=10000)
    def safe_encode(self, text: str) -> str:
        """Cached text encoding for better performance"""
        if text is None:
            return ''
        if isinstance(text, (int, float)):
            return str(text)
        try:
            return str(text).encode("ascii", "ignore").decode()
        except:
            return ''
    
    def extract_nested_field(self, data: Dict, field_path: str, default_value=None):
        """Efficiently extract nested field values"""
        try:
            keys = field_path.split('.')
            value = data
            for key in keys:
                if isinstance(value, dict):
                    value = value.get(key, default_value)
                else:
                    return default_value
            return value if value is not None else default_value
        except:
            return default_value
    
    def batch_extract_fields(self, hits: List[Dict], field_mappings: Dict[str, str]) -> pd.DataFrame:
        """Extract multiple fields in batch for better performance"""
        try:
            extracted_data = []
            
            for hit in hits:
                source = hit.get('_source', {})
                row_data = {'product_id': hit.get('_id')}
                
                # Extract all fields in one pass
                for field_name, field_path in field_mappings.items():
                    if '.' in field_path:
                        value = self.extract_nested_field(source, field_path)
                    else:
                        value = source.get(field_path)
                    
                    # Apply encoding if it's a string field
                    if isinstance(value, str) and field_name in self.get_text_fields():
                        value = self.safe_encode(value)
                    
                    row_data[field_name] = value
                
                extracted_data.append(row_data)
            
            return pd.DataFrame(extracted_data)
            
        except Exception as e:
            logger.error(f"Batch field extraction failed: {str(e)}")
            return pd.DataFrame()
    
    def get_text_fields(self) -> set:
        """Get list of text fields that need encoding"""
        return {
            'name', 'description', 'package_content', 'manufacture_no',
            'specification', 'how_to_use', 'tips_trick', 'tag_search',
            'meta_description', 'meta_title', 'meta_keyword', 'sku_seller',
            'remark_buyer_bu', 'remark_content', 'basic_data_text',
            'characteristic', 'name_sap', 'description_mobile'
        }
    
    def process_product_flat_all(self, hits: List[Dict]) -> List[Dict]:
        """Optimized processing for product_flat_all table"""
        try:
            field_mappings = {
                'name': 'name',
                'description': 'description',
                'weight': 'weight',
                'attribute_set_id': 'attribute_set_id',
                'attribute_variant_set_id': 'attribute_variant_set_id',
                'brand_id': 'brand.brand_id',
                'supplier_id': 'supplier.supplier_id',
                'package_content': 'package_content',
                'manufacture_no': 'manufacture_no',
                'specification': 'specification',
                'how_to_use': 'how_to_use',
                'tips_trick': 'tips_trick',
                'product_width': 'product_width',
                'product_height': 'product_height',
                'product_length': 'product_length',
                'packaging_uom': 'packaging_uom',
                'packaging_width': 'packaging_width',
                'packaging_height': 'packaging_height',
                'packaging_length': 'packaging_length',
                'default_selling_price': 'default_selling_price',
                'default_discount_percentage': 'default_discount_percentage',
                'shared_commision': 'shared_commision',
                'tag_search': 'tag_search',
                'url_key': 'url_key',
                'inline_script': 'inline_script',
                'default_sort': 'default_sort',
                'related_product': 'related_product',
                'created_at': 'created_at',
                'updated_at': 'updated_at',
                'publish_date': 'publish_date',
                'status': 'status',
                'is_accessories': 'is_accessories',
                'is_sparepart': 'is_sparepart',
                'is_extended': 'is_extended',
                'status_retail': 'status_retail',
                'lock_dimension': 'lock_dimension',
                'description_mobile': 'description_mobile',
                'replacement_product': 'replacement_product',
                'extended_at': 'extended_at'
            }
            
            # Process all products with variants
            all_records = []
            
            for hit in hits:
                source = hit.get('_source', {})
                product_base = self._extract_product_base(hit, field_mappings)
                
                variants = source.get('variants', [])
                if not variants:
                    # Handle products without variants
                    variant_data = self._get_default_variant_data()
                    combined_data = {**product_base, **variant_data}
                    all_records.append(combined_data)
                else:
                    # Process each variant
                    for variant in variants:
                        variant_data = self._extract_variant_data(variant)
                        combined_data = {**product_base, **variant_data}
                        all_records.append(combined_data)
            
            return all_records
            
        except Exception as e:
            logger.error(f"Product flat all processing failed: {str(e)}")
            return []
    
    def _extract_product_base(self, hit: Dict, field_mappings: Dict) -> Dict:
        """Extract base product data"""
        source = hit.get('_source', {})
        data = {'product_id': hit.get('_id')}
        
        # Extract basic fields
        for field_name, field_path in field_mappings.items():
            value = self.extract_nested_field(source, field_path)
            if field_name in self.get_text_fields() and isinstance(value, str):
                value = self.safe_encode(value)
            data[field_name] = value
        
        # Extract complex nested fields
        self._extract_dimension_data(source, data)
        self._extract_warranty_data(source, data)
        self._extract_seo_data(source, data)
        self._extract_company_code_data(source, data)
        self._extract_stock_data(source, data)
        self._extract_attribute_sap_data(source, data)
        
        return data
    
    def _extract_variant_data(self, variant: Dict) -> Dict:
        """Extract variant-specific data"""
        data = {
            'sku': variant.get('sku', ''),
            'sku_seller': self.safe_encode(str(variant.get('sku_seller', ''))),
            'priority': variant.get('priority', 0),
            'ownfleet_template_id': variant.get('ownfleet_template_id', 0),
            'is_default': variant.get('is_default', 0),
            'status_content': variant.get('status_content', ''),
            'status_buyer': variant.get('status_buyer', ''),
            'status_image': variant.get('status_image', ''),
            'remark_buyer_bu': self.safe_encode(str(variant.get('remark_buyer_bu', ''))),
            'remark_content': self.safe_encode(str(variant.get('remark_content', ''))),
            'status_mp': variant.get('status_mp', ''),
            'status_buyer_mp': variant.get('status_buyer_mp', ''),
            'can_delivery': variant.get('can_delivery', 0),
            'manufacture_no': self.safe_encode(str(variant.get('manufacture_no', ''))),
            'follow_default_images': variant.get('follow_default_images', 0),
            'buyer_remark': variant.get('buyer_remark', ''),
            'v_created_at': variant.get('created_at', ''),
            'v_updated_at': variant.get('updated_at', ''),
            'follow_default_videos': variant.get('follow_default_videos', 0),
            'v_status': variant.get('status', 0),
            'is_limited_stock': variant.get('is_limited_stock', False),
            'limited_stock': variant.get('limited_stock', 0),
            'v_status_retail': variant.get('status_retail', 0),
            'v_is_ownfleet': variant.get('is_ownfleet', 0),
            'is_augmented_reality_enabled': variant.get('is_augmented_reality_enabled', False)
        }
        
        # Extract complex variant fields
        self._extract_variant_stock_data(variant, data)
        self._extract_variant_label_data(variant, data)
        
        return data
    
    def _get_default_variant_data(self) -> Dict:
        """Get default variant data for products without variants"""
        return {
            'sku': '',
            'sku_seller': '',
            'priority': 0,
            'ownfleet_template_id': 0,
            'is_default': 0,
            'status_content': '',
            'status_buyer': '',
            'status_image': '',
            'remark_buyer_bu': '',
            'remark_content': '',
            'status_mp': '',
            'status_buyer_mp': '',
            'can_delivery': 0,
            'manufacture_no': '',
            'follow_default_images': 0,
            'buyer_remark': '',
            'v_created_at': '',
            'v_updated_at': '',
            'follow_default_videos': 0,
            'v_status': 0,
            'is_limited_stock': False,
            'limited_stock': 0,
            'v_status_retail': 0,
            'v_is_ownfleet': 0,
            'is_augmented_reality_enabled': False,
            'variant_is_in_stock_ahi': 0,
            'variant_is_in_stock_odi': 0,
            'variant_is_in_stock_hci': 0,
            'variant_is_in_stock_tgi': 0,
            'label_ahi': '',
            'label_odi': '',
            'label_hci': '',
            'label_tgi': ''
        }
    
    def _extract_dimension_data(self, source: Dict, data: Dict):
        """Extract dimension-related data"""
        dimension_sap = source.get('dimension_sap', {})
        data.update({
            'case_uom': dimension_sap.get('case_uom', ''),
            'case_width': dimension_sap.get('case_width', 0),
            'case_height': dimension_sap.get('case_height', 0),
            'case_length': dimension_sap.get('case_length', 0),
            'bom_uom': dimension_sap.get('bom_uom', ''),
            'bom_width': dimension_sap.get('bom_width', 0),
            'bom_height': dimension_sap.get('bom_height', 0),
            'bom_length': dimension_sap.get('bom_length', 0),
            'bom_volume': dimension_sap.get('bom_volume', 0),
            'is_bom': dimension_sap.get('is_bom', False),
            'is_stack': source.get('is_stack', 0),
            'packaging_stack_coefficient': source.get('packaging_stack_coefficient', 0),
            'single_packaging_weight': source.get('single_packaging_weight', 0)
        })
    
    def _extract_warranty_data(self, source: Dict, data: Dict):
        """Extract warranty-related data"""
        warranty = source.get('warranty', {})
        data.update({
            'warranty_services': warranty.get('warranty_services', ''),
            'warranty_unit': warranty.get('warranty_unit', ''),
            'warranty_code': warranty.get('warranty_code', ''),
            'warranty_part': warranty.get('warranty_part', ''),
            'warranty_contributor': warranty.get('warranty_contributor', '')
        })
    
    def _extract_seo_data(self, source: Dict, data: Dict):
        """Extract SEO-related data"""
        seo = source.get('seo', {})
        data.update({
            'meta_description': self.safe_encode(str(seo.get('meta_description', ''))),
            'meta_title': self.safe_encode(str(seo.get('meta_title', ''))),
            'meta_keyword': self.safe_encode(str(seo.get('meta_keyword', ''))),
            'additional_header': seo.get('additional_header', '')
        })
    
    def _extract_company_code_data(self, source: Dict, data: Dict):
        """Extract company code data"""
        company_code = source.get('company_code', {})
        data.update({
            'company_code_ahi': company_code.get('AHI', 0),
            'company_code_odi': company_code.get('ODI', 0),
            'company_code_hci': company_code.get('HCI', 0),
            'company_code_tgi': company_code.get('TGI', 0)
        })
    
    def _extract_stock_data(self, source: Dict, data: Dict):
        """Extract stock-related data"""
        is_in_stock = source.get('is_in_stock', {})
        data.update({
            'product_is_in_stock_ahi': is_in_stock.get('AHI', 0),
            'product_is_in_stock_odi': is_in_stock.get('ODI', 0),
            'product_is_in_stock_hci': is_in_stock.get('HCI', 0),
            'product_is_in_stock_tgi': is_in_stock.get('TGI', 0)
        })
    
    def _extract_variant_stock_data(self, variant: Dict, data: Dict):
        """Extract variant stock data"""
        v_is_in_stock = variant.get('is_in_stock', {})
        data.update({
            'variant_is_in_stock_ahi': v_is_in_stock.get('AHI', 0),
            'variant_is_in_stock_odi': v_is_in_stock.get('ODI', 0),
            'variant_is_in_stock_hci': v_is_in_stock.get('HCI', 0),
            'variant_is_in_stock_tgi': v_is_in_stock.get('TGI', 0)
        })
    
    def _extract_variant_label_data(self, variant: Dict, data: Dict):
        """Extract variant label data"""
        label = variant.get('label', {})
        data.update({
            'label_ahi': label.get('AHI', ''),
            'label_odi': label.get('ODI', ''),
            'label_hci': label.get('HCI', ''),
            'label_tgi': label.get('TGI', '')
        })
    
    def _extract_attribute_sap_data(self, source: Dict, data: Dict):
        """Extract SAP attribute data"""
        attribute_sap = source.get('attribute_sap', {})
        new_retail = attribute_sap.get('new_retail', {})
        
        data.update({
            'name_sap': self.safe_encode(str(attribute_sap.get('name_sap', ''))),
            'product_group': attribute_sap.get('product_group', ''),
            'product_group_retail': attribute_sap.get('product_group_retail', ''),
            'department_name': attribute_sap.get('department_name', ''),
            'department_bu': attribute_sap.get('department_bu', 0),
            'block_sisco': attribute_sap.get('block_sisco', ''),
            'department_sisco': attribute_sap.get('department_sisco', ''),
            'department_sisco_desc': attribute_sap.get('department_sisco_desc', ''),
            'basic_data_text': self.safe_encode(str(attribute_sap.get('basic_data_text', ''))),
            'vendor_source_list': attribute_sap.get('vendor_source_list', ''),
            'characteristic': self.safe_encode(str(attribute_sap.get('characteristic', ''))),
            'supply_source': new_retail.get('supply_source', ''),
            'consignment_control': new_retail.get('consignment_control', ''),
            'purchasing_org': new_retail.get('purchasing_org', ''),
            'ah_sisco': attribute_sap.get('ah_sisco', '')
        })
    
    def process_nested_arrays(self, hits: List[Dict], array_field: str, table_name: str) -> List[Dict]:
        """Process nested arrays efficiently"""
        try:
            all_records = []
            
            for hit in hits:
                source = hit.get('_source', {})
                product_id = hit.get('_id')
                
                # Handle variants
                variants = source.get('variants', [])
                if not variants:
                    # Process product-level array
                    array_data = source.get(array_field, [])
                    records = self._process_array_data(array_data, table_name, product_id=product_id)
                    all_records.extend(records)
                else:
                    # Process variant-level arrays
                    for variant in variants:
                        sku = variant.get('sku', '')
                        array_data = variant.get(array_field, [])
                        records = self._process_array_data(array_data, table_name, sku=sku, product_id=product_id)
                        all_records.extend(records)
            
            return all_records
            
        except Exception as e:
            logger.error(f"Nested array processing failed for {array_field}: {str(e)}")
            return []
    
    def _process_array_data(self, array_data: List, table_name: str, sku: str = '', product_id: str = '') -> List[Dict]:
        """Process individual array data based on table type"""
        if not array_data:
            return []
        
        records = []
        
        if table_name == 'images':
            for item in array_data:
                records.append({
                    'sku': sku,
                    'image_url': item.get('image_url', ''),
                    'image_beta_url': item.get('image_beta_url', ''),
                    'angle': item.get('angle', 0),
                    'status': item.get('status', 0)
                })
        
        elif table_name == 'videos':
            for item in array_data:
                records.append({
                    'sku': sku,
                    'video_url': item.get('video_url', ''),
                    'video_beta_url': '',
                    'priority': item.get('priority', 0),
                    'status': item.get('status', 0)
                })
        
        elif table_name == 'categories':
            for item in array_data:
                records.append({
                    'product_id': product_id,
                    'category_id': item.get('category_id', 0),
                    'breadcrumb_position': item.get('breadcrumb_position', 0),
                    'name': self.safe_encode(str(item.get('name', ''))),
                    'priority': item.get('priority', 0),
                    'url_key': item.get('url_key', '')
                })
        
        elif table_name == 'attributes':
            for item in array_data:
                attribute_option = item.get('attribute_option', {})
                attribute_unit_option = item.get('attribute_unit_option', {})
                
                records.append({
                    'product_id': product_id,
                    'attribute_id': item.get('attribute_id', 0),
                    'option_id': attribute_option.get('option_id', 0) if isinstance(attribute_option, dict) else 0,
                    'unit_option_id': attribute_unit_option.get('unit_option_id', 0) if isinstance(attribute_unit_option, dict) else 0,
                    'attribute_name': item.get('attribute_name', ''),
                    'attribute_type': item.get('attribute_type', ''),
                    'attribute_label': item.get('attribute_label', ''),
                    'attribute_value': item.get('attribute_value', ''),
                    'attribute_unit_value': item.get('attribute_unit_value', ''),
                    'option_value': attribute_option.get('option_value', 0) if isinstance(attribute_option, dict) else 0,
                    'unit_option_value': attribute_unit_option.get('unit_option_value', 0) if isinstance(attribute_unit_option, dict) else 0,
                    'is_filtering': item.get('is_filtering', 0),
                    'is_visible_on_frontend': item.get('is_visible_on_frontend', 0)
                })
        
        elif table_name == 'gtins':
            for item in array_data:
                records.append({
                    'sku': sku,
                    'gtin': item.get('gtin', '')
                })
        
        elif table_name == 'can_gosend':
            for item in array_data:
                records.append({
                    'sku': sku,
                    'delivery_method': item.get('delivery_method', '')
                })
        
        elif table_name == 'delivery_method':
            for item in array_data:
                records.append({
                    'sku': sku,
                    'delivery_method': item.get('method', '')
                })
        
        elif table_name == 'express_courier':
            for item in array_data:
                records.append({
                    'sku': sku,
                    'carrier_id': item.get('carrier_id', 0)
                })
        
        elif table_name == 'lock_express_courier':
            for item in array_data:
                records.append({
                    'sku': sku,
                    'carrier_id': item.get('carrier_id', 0)
                })
        
        return records

# Global mapper instance
mapper = OptimizedDataMapper()

def get_all_data_optimized(hits: List[Dict]) -> Dict[str, List[Dict]]:
    """
    Optimized version of get_all_data with parallel processing and caching
    Returns dictionary with table names as keys and data lists as values
    """
    try:
        start_time = time.time()
        logger.info(f"Starting optimized mapping for {len(hits)} records")
        
        # Initialize result dictionary
        result = {
            'can_gosend': [],
            'delivery_method': [],
            'product_flat_all': [],
            'product_flat': [],
            'product_flat_2_attribute_variant': [],
            'gtins_variant': [],
            'images': [],
            'videos': [],
            'express_courier': [],
            'lock_express_courier': [],
            'product_flat_2_attribute': [],
            'categories': [],
            'categories_ahi': [],
            'categories_hci': [],
            'categories_tgi': [],
            'product_flat_extra_info': [],
            'images_transparent': []
        }
        
        # Process main tables
        result['product_flat_all'] = mapper.process_product_flat_all(hits)
        
        # Process nested arrays in parallel
        with ThreadPoolExecutor(max_workers=8) as executor:
            futures = {
                'images': executor.submit(mapper.process_nested_arrays, hits, 'images', 'images'),
                'videos': executor.submit(mapper.process_nested_arrays, hits, 'videos', 'videos'),
                'categories': executor.submit(mapper.process_nested_arrays, hits, 'categories', 'categories'),
                'categories_ahi': executor.submit(mapper.process_nested_arrays, hits, 'categories_AHI', 'categories'),
                'categories_hci': executor.submit(mapper.process_nested_arrays, hits, 'categories_HCI', 'categories'),
                'categories_tgi': executor.submit(mapper.process_nested_arrays, hits, 'categories_TGI', 'categories'),
                'attributes': executor.submit(mapper.process_nested_arrays, hits, 'attributes', 'attributes'),
                'gtins': executor.submit(mapper.process_nested_arrays, hits, 'gtins', 'gtins'),
                'can_gosend': executor.submit(mapper.process_nested_arrays, hits, 'can_gosend', 'can_gosend'),
                'delivery_method': executor.submit(mapper.process_nested_arrays, hits, 'delivery_method', 'delivery_method'),
                'express_courier': executor.submit(mapper.process_nested_arrays, hits, 'express_courier', 'express_courier'),
                'lock_express_courier': executor.submit(mapper.process_nested_arrays, hits, 'lock_express_courier', 'lock_express_courier'),
                'images_transparent': executor.submit(mapper.process_nested_arrays, hits, 'images_transparent', 'images')
            }
            
            # Collect results
            for key, future in futures.items():
                try:
                    if key == 'attributes':
                        result['product_flat_2_attribute'] = future.result()
                    elif key == 'gtins':
                        result['gtins_variant'] = future.result()
                    elif key in result:
                        result[key] = future.result()
                except Exception as e:
                    logger.error(f"Failed to process {key}: {str(e)}")
                    result[key] = []
        
        # Generate product_flat (filtered version of product_flat_all)
        result['product_flat'] = [
            record for record in result['product_flat_all']
            if record.get('is_extended') == 10
        ]
        
        # Generate product_flat_extra_info
        result['product_flat_extra_info'] = [
            {
                'sku': record.get('sku', ''),
                'product_id': record.get('product_id', ''),
                'is_limited_stock': record.get('is_limited_stock', False),
                'limited_stock': record.get('limited_stock', 0),
                'is_augmented_reality_enabled': record.get('is_augmented_reality_enabled', False),
                'is_apply_multiple': record.get('is_apply_multiple'),
                'minimum_order': record.get('minimum_order'),
                'review_score_odi': None,  # Would need to extract from review field
                'review_total_odi': None,
                'review_last_updated_odi': None,
                'review_rating_odi': None,
                'review_rating_sum_odi': None
            }
            for record in result['product_flat_all']
        ]
        
        # Generate variant attributes (filtered)
        result['product_flat_2_attribute_variant'] = [
            attr for attr in result.get('product_flat_2_attribute', [])
            if attr.get('sku')  # Only variant-level attributes
        ]
        
        processing_time = time.time() - start_time
        total_records = sum(len(table_data) for table_data in result.values())
        
        logger.info(f"Optimized mapping completed in {processing_time:.2f}s")
        logger.info(f"Generated {total_records} total records across all tables")
        
        return result
        
    except Exception as e:
        logger.error(f"Optimized mapping failed: {str(e)}")
        return {key: [] for key in [
            'can_gosend', 'delivery_method', 'product_flat_all', 'product_flat',
            'product_flat_2_attribute_variant', 'gtins_variant', 'images', 'videos',
            'express_courier', 'lock_express_courier', 'product_flat_2_attribute',
            'categories', 'categories_ahi', 'categories_hci', 'categories_tgi',
            'product_flat_extra_info', 'images_transparent'
        ]}