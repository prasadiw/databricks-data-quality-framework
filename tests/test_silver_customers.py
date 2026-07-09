from pyspark.sql import functions as F
from src.silver import transform_customers_silver # import the function from the silver dev repo

# -- accounting : verify no data loss during data tranformation/cleaning stage
def test_accounting_customers_dirty_data():
    # input == clean+quarantined_deduped
    clean, quarantined = dirty_customers_result
    expected_deduped = 1
    dirty_count_full =7
    assert clean.count()+quarantined.count()+expected_deduped== 7, "data have been lost during transform_customers_silver"

# ---------- rule-by-rule (negative path) ----------

def test_customer_with_empty_nullable_data_lands_in_clean(dirty_customers_result):
    """Regression for the 3VL bug: NULL > date = NULL, and a NULL condition is
    excluded by filter() AND ~filter() - the row vanished from both branches.
    Guards the isNotNull() fix in quarantine_cond."""
    clean, _ = dirty_customers_result
    nullable_data = clean.filter(F.col("first_name") == "Frank").collect()
    assert len(nullable_data) == 1
    assert frank[0]["signup_date"] is None

def test_quarantine_reasons_exact(dirty_customers_result):
    _, quarantine = dirty_customers_result
    reasons = {r["customer_id"]: r["_quarantine_reason"] for r in quarantine.collect()}
    assert reasons["108"] == "unparseable signup_date"
    assert reasons["109"] == "future-dated signup_date"
    assert None in reasons                      # blank-ID row
    assert "unknown" not in reasons.values()


def test_country_whitespace_trimmed(dirty_customers_result):
    clean, _ = dirty_customers_result
    grace = clean.filter(F.col("customer_id") == 107).collect()[0]
    assert grace["country"] == "USA"


def test_dedup_keeps_single_101(dirty_customers_result):
    clean, _ = dirty_customers_result
    assert clean.filter(F.col("customer_id") == 101).count() == 1


# ---------- positive path (the direction people forget) ----------

def test_clean_data_not_over_quarantined(clean_customers_result):
    """A transform that wrongly quarantines GOOD rows passes every dirty test."""
    clean, quarantine = clean_customers_result
    assert quarantine.count() == 0
    assert clean.count() == 5