"""Columns and filters shared by all readers. Filters are SQL, also valid for PyIceberg."""
COLUMNS = ["id", "qty", "ratio", "amount", "title", "d", "gone", "tier", "score"]
SINGLE = ["qty", "ratio", "amount", "title", "gone", "tier", "score"]
QUERIES = {
    "default_eq": "tier = 'bronze'",
    "default_neq": "tier != 'bronze'",
    "default_is_null": "tier IS NULL",
    "default_long_eq": "score = 7",
    "default_long_gt": "score > 50",
    "promoted_int_gt": "qty > 900",
    "promoted_float_lt": "ratio < 10.0",
    "renamed_eq": "title = 'n42'",
    "readded_is_null": "gone IS NULL",
    "readded_not_null": "gone IS NOT NULL",
}
