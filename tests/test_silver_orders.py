from pyspark.sql import functions as F
from src.silver import transform_orders_silver # import the function from the silver dev repo

# -- accounting : verify no data loss during data tranformation/cleaning stage
def test_accounting_orders_dirty_data():
    # input == clean+quarantined_deduped
        clean, quarantined = transform_orders_silver
    expected_deduped = 1
    dirty_count_full =7
    assert clean.count()+quarantined.count()+expected_deduped== 7, "data have been lost during transform_orders_silver"

