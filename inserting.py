import os
from typing import List

from parallel_inserting import insert_all_table_parallel


def insert_all_table(tables: List[list], status: int):
	return insert_all_table_parallel(tables, status)