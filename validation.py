import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, isnull, count, when, length, trim
from typing import List, Tuple

logger = logging.getLogger(__name__)

class DataValidator:
    """
    Reusable data validation framework implementing 10+ data quality checks.
    """
    def __init__(self, df: DataFrame):
        self.df = df
        self.total_records = df.count()
        self.errors = []
        
    def check_null_percentage(self, column: str, threshold: float = 0.1) -> bool:
        null_count = self.df.filter(col(column).isNull()).count()
        percentage = null_count / self.total_records if self.total_records > 0 else 0
        if percentage > threshold:
            self.errors.append(f"Null percentage for {column} is {percentage:.2%} > {threshold:.2%}")
            return False
        return True

    def check_range(self, column: str, min_val: float, max_val: float) -> bool:
        out_of_range = self.df.filter((col(column) < min_val) | (col(column) > max_val)).count()
        if out_of_range > 0:
            self.errors.append(f"Column {column} has {out_of_range} values out of range [{min_val}, {max_val}]")
            return False
        return True
        
    def check_type_mismatch(self, column: str, expected_type: str) -> bool:
        actual_type = dict(self.df.dtypes).get(column)
        if actual_type != expected_type:
            self.errors.append(f"Column {column} type mismatch: expected {expected_type}, got {actual_type}")
            return False
        return True

    def check_duplicates(self, columns: List[str]) -> bool:
        duplicates = self.df.groupBy(columns).count().filter(col("count") > 1).count()
        if duplicates > 0:
            self.errors.append(f"Found {duplicates} duplicate groupings based on {columns}")
            return False
        return True
        
    def check_min_length(self, column: str, min_len: int) -> bool:
        invalid = self.df.filter(length(col(column)) < min_len).count()
        if invalid > 0:
            self.errors.append(f"Column {column} has {invalid} records with length < {min_len}")
            return False
        return True

    def check_max_length(self, column: str, max_len: int) -> bool:
        invalid = self.df.filter(length(col(column)) > max_len).count()
        if invalid > 0:
            self.errors.append(f"Column {column} has {invalid} records with length > {max_len}")
            return False
        return True

    def check_pattern_match(self, column: str, pattern: str) -> bool:
        invalid = self.df.filter(~col(column).rlike(pattern)).count()
        if invalid > 0:
            self.errors.append(f"Column {column} has {invalid} records not matching pattern {pattern}")
            return False
        return True

    def check_values_in_list(self, column: str, allowed_values: List[str]) -> bool:
        invalid = self.df.filter(~col(column).isin(allowed_values)).count()
        if invalid > 0:
            self.errors.append(f"Column {column} has {invalid} records not in allowed list {allowed_values}")
            return False
        return True
        
    def check_positive_values(self, column: str) -> bool:
        invalid = self.df.filter(col(column) <= 0).count()
        if invalid > 0:
            self.errors.append(f"Column {column} has {invalid} non-positive records")
            return False
        return True
        
    def check_no_leading_trailing_spaces(self, column: str) -> bool:
        invalid = self.df.filter(col(column) != trim(col(column))).count()
        if invalid > 0:
            self.errors.append(f"Column {column} has {invalid} records with leading/trailing spaces")
            return False
        return True

    def validate_all(self) -> Tuple[bool, List[str]]:
        logger.info("Starting validation...")
        return len(self.errors) == 0, self.errors
