from typing import List

import pandas as pd

from .writer_buffer import BufferedParquetS3Writer


def _to_df(records: List[dict]) -> pd.DataFrame:
    if not records:
        return pd.DataFrame()
    return pd.DataFrame.from_records(records)


def insert_all_table(prepared_tables: List[list], writer: BufferedParquetS3Writer) -> None:
    """
    prepared_tables layout must match mapping.get_all_data output:
    [
        can_gosend,                 # 0
        delivery_method,            # 1
        product_flat_all,           # 2
        product_flat,               # 3
        product_flat_2_attribute_variant,  # 4
        gtins_variant,              # 5
        images,                     # 6
        videos,                     # 7
        express_courier,            # 8
        lock_express_courier,       # 9
        product_flat_2_attribute,   # 10
        categories,                 # 11
        categories_ahi,             # 12
        categories_hci,             # 13
        categories_tgi,             # 14
        product_flat_extra_info,    # 15
        images_transparent          # 16
    ]
    """

    tables = [
        ("can_gosend", prepared_tables[0]),
        ("delivery_method", prepared_tables[1]),
        ("product_flat_all", prepared_tables[2]),
        ("product_flat", prepared_tables[3]),
        ("product_flat_2_attribute_variant", prepared_tables[4]),
        ("product_flat_2_gtins_variant", prepared_tables[5]),
        ("product_flat_image", prepared_tables[6]),
        ("product_flat_video", prepared_tables[7]),
        ("express_courier", prepared_tables[8]),
        ("lock_express_courier", prepared_tables[9]),
        ("product_flat_2_attribute", prepared_tables[10]),
        ("product_flat_2_category", prepared_tables[11]),
        ("product_flat_2_category_ahi", prepared_tables[12]),
        ("product_flat_2_category_hci", prepared_tables[13]),
        ("product_flat_2_category_tgi", prepared_tables[14]),
        ("product_flat_extra_info", prepared_tables[15]),
        ("product_flat_image_transparent", prepared_tables[16]),
    ]

    for table_name, records in tables:
        df = _to_df(records)
        if not df.empty:
            writer.append(table_name, df)

