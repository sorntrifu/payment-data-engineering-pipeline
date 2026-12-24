# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Source and target schemas
BRONZE_SCHEMA = "payment_catalog.bronze"
SILVER_SCHEMA = "payment_catalog.silver"

# Load Bronze tables
customers_bronze = spark.table(f"{BRONZE_SCHEMA}.customers")
accounts_bronze = spark.table(f"{BRONZE_SCHEMA}.accounts")
cards_bronze = spark.table(f"{BRONZE_SCHEMA}.cards")
merchants_bronze = spark.table(f"{BRONZE_SCHEMA}.merchants")
authorizations_bronze = spark.table(f"{BRONZE_SCHEMA}.authorizations")
transactions_bronze = spark.table(f"{BRONZE_SCHEMA}.transactions")

print("All Bronze tables loaded successfully.")

# COMMAND ----------

display(
    customers_bronze.orderBy("customer_id")
)

# COMMAND ----------

customers_clean = customers_bronze

# 1. Standardize text fields
customers_clean = (
    customers_clean
    .withColumn("customer_id", F.trim(F.col("customer_id")))
    .withColumn("email", F.lower(F.trim(F.col("email"))))
    .withColumn("customer_type", F.upper(F.trim(F.col("customer_type"))))
    .withColumn("customer_status", F.upper(F.trim(F.col("customer_status"))))
)

# 2. Correct known status typo and create audit column
customers_clean = (
    customers_clean
    .withColumn(
        "status_correction",
        F.when(
            F.col("customer_status") == "ACTVE",
            F.lit("ACTVE -> ACTIVE")
        )
    )
    .withColumn(
        "customer_status",
        F.when(
            F.col("customer_status") == "ACTVE",
            F.lit("ACTIVE")
        ).otherwise(F.col("customer_status"))
    )
)

# 3. Parse registration_date (two accepted formats)
customers_clean = customers_clean.withColumn(
    "registration_date_parsed",
    F.coalesce(
        F.to_date(F.expr("try_to_timestamp(registration_date, 'yyyy-MM-dd')")),
        F.to_date(F.expr("try_to_timestamp(registration_date, 'dd/MM/yyyy')"))
    )
)

# 4. Parse created_at
customers_clean = customers_clean.withColumn(
    "created_at_parsed",
    F.expr("try_to_timestamp(created_at, 'yyyy-MM-dd HH:mm:ss')")
)

display(customers_clean)

# COMMAND ----------

customers_validated = (
    customers_clean
    .withColumn(
        "rejection_reason",
        F.concat_ws(
            " | ",
            F.when(
                F.col("customer_id").isNull() |
                (F.trim(F.col("customer_id")) == ""),
                "Missing customer_id"
            ),
            F.when(
                F.col("first_name").isNull() |
                (F.trim(F.col("first_name")) == ""),
                "Missing first_name"
            ),
            F.when(
                F.col("last_name").isNull() |
                (F.trim(F.col("last_name")) == ""),
                "Missing last_name"
            ),
            F.when(
                F.col("email").isNull() |
                (~F.col("email").rlike(
                    r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
                )),
                "Invalid email"
            ),
            F.when(
                F.col("customer_type").isNull() |
                (~F.col("customer_type").isin("PERSONAL", "BUSINESS")),
                "Invalid customer_type"
            ),
            F.when(
                F.col("customer_status").isNull() |
                (~F.col("customer_status").isin(
                    "ACTIVE", "INACTIVE", "BLOCKED"
                )),
                "Invalid customer_status"
            ),
            F.when(
                F.col("registration_date_parsed").isNull(),
                "Invalid registration_date"
            ),
            F.when(
                F.col("created_at_parsed").isNull(),
                "Invalid created_at"
            )
        )
    )
)

display(
    customers_validated.select(
        "customer_id",
        "customer_type",
        "customer_status",
        "registration_date_parsed",
        "created_at_parsed",
        "rejection_reason"
    ).orderBy("customer_id")
)

# COMMAND ----------

# 1. Identificăm duplicatele folosind customer_id
customer_window = Window.partitionBy("customer_id").orderBy("created_at")

customers_with_row_number = customers_validated.withColumn(
    "row_num",
    F.row_number().over(customer_window)
)

# Păstrăm prima înregistrare și izolăm duplicatele
customers_deduplicated = (
    customers_with_row_number
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

customers_duplicates = (
    customers_with_row_number
    .filter(F.col("row_num") > 1)
    .drop("row_num")
)

# 2. Separăm înregistrările valide de cele respinse
customers_silver = customers_deduplicated.filter(
    F.col("rejection_reason") == ""
)

customers_rejected = customers_deduplicated.filter(
    F.col("rejection_reason") != ""
)

# 3. Verificăm rezultatele
print("Valid customers:", customers_silver.count())
print("Rejected customers:", customers_rejected.count())
print("Duplicate records:", customers_duplicates.count())

display(customers_silver.orderBy("customer_id"))

# COMMAND ----------

# Save validated customers
customers_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.customers")

# Save rejected customers
customers_rejected.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.customers_rejected")

# Save duplicate records
customers_duplicates.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.customers_duplicates")

print("Customers Silver tables created successfully!")

# COMMAND ----------

for table_name in [
    "customers",
    "customers_rejected",
    "customers_duplicates"
]:
    df = spark.table(f"payment_catalog.silver.{table_name}")
    print(f"{table_name}: {df.count()} rows")

# COMMAND ----------

accounts_bronze = spark.table("payment_catalog.bronze.accounts")

display(
    accounts_bronze.orderBy("account_id")
)

# COMMAND ----------

accounts_clean = accounts_bronze

accounts_clean = (
    accounts_clean
    .withColumn("account_id", F.trim(F.col("account_id")))
    .withColumn("customer_id", F.trim(F.col("customer_id")))
    .withColumn("account_type", F.upper(F.trim(F.col("account_type"))))
    .withColumn("currency", F.upper(F.trim(F.col("currency"))))
    .withColumn("account_status", F.upper(F.trim(F.col("account_status"))))
)

# Correct known status typo and keep audit information
accounts_clean = (
    accounts_clean
    .withColumn(
        "status_correction",
        F.when(
            F.col("account_status") == "ACTVE",
            F.lit("ACTVE -> ACTIVE")
        )
    )
    .withColumn(
        "account_status",
        F.when(
            F.col("account_status") == "ACTVE",
            F.lit("ACTIVE")
        ).otherwise(F.col("account_status"))
    )
)

# Convert balance safely to numeric
accounts_clean = accounts_clean.withColumn(
    "current_balance_parsed",
    F.expr("try_cast(current_balance AS DECIMAL(18,2))")
)

# Convert opened_at safely to timestamp
accounts_clean = accounts_clean.withColumn(
    "opened_at_parsed",
    F.expr("try_to_timestamp(opened_at, 'yyyy-MM-dd HH:mm:ss')")
)

display(accounts_clean.orderBy("account_id"))

# COMMAND ----------

# Get valid customer IDs from Silver
valid_customer_ids = (
    spark.table("payment_catalog.silver.customers")
    .select("customer_id")
    .distinct()
)

# Check whether each account references a valid customer
accounts_checked = (
    accounts_clean
    .join(
        valid_customer_ids.withColumn("customer_exists", F.lit(True)),
        on="customer_id",
        how="left"
    )
)

# Apply validation rules
accounts_validated = accounts_checked.withColumn(
    "rejection_reason",
    F.concat_ws(
        " | ",
        F.when(
            F.col("account_id").isNull() |
            (F.trim(F.col("account_id")) == ""),
            "Missing account_id"
        ),
        F.when(
            F.col("customer_exists").isNull(),
            "Invalid customer_id - customer not found in Silver"
        ),
        F.when(
            ~F.col("account_type").isin("CHECKING", "SAVINGS"),
            "Invalid account_type"
        ),
        F.when(
            ~F.col("currency").rlike(r"^[A-Z]{3}$"),
            "Invalid currency"
        ),
        F.when(
            ~F.col("account_status").isin(
                "ACTIVE", "BLOCKED", "CLOSED"
            ),
            "Invalid account_status"
        ),
        F.when(
            F.col("current_balance_parsed").isNull(),
            "Invalid current_balance"
        ),
        F.when(
            F.col("current_balance_parsed") < 0,
            "Negative current_balance"
        ),
        F.when(
            F.col("opened_at_parsed").isNull(),
            "Invalid opened_at"
        )
    )
).drop("customer_exists")

display(
    accounts_validated.select(
        "account_id",
        "customer_id",
        "account_type",
        "account_status",
        "current_balance_parsed",
        "opened_at_parsed",
        "rejection_reason"
    ).orderBy("account_id")
)

# COMMAND ----------

# 1. Identify duplicate accounts
account_window = Window.partitionBy("account_id").orderBy("opened_at")

accounts_with_row_number = accounts_validated.withColumn(
    "row_num",
    F.row_number().over(account_window)
)

# 2. Keep one record per account_id
accounts_deduplicated = (
    accounts_with_row_number
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# 3. Preserve duplicate records separately
accounts_duplicates = (
    accounts_with_row_number
    .filter(F.col("row_num") > 1)
    .drop("row_num")
)

# 4. Separate valid and rejected accounts
accounts_silver = accounts_deduplicated.filter(
    F.col("rejection_reason") == ""
)

accounts_rejected = accounts_deduplicated.filter(
    F.col("rejection_reason") != ""
)

# 5. Verify results
print("Valid accounts:", accounts_silver.count())
print("Rejected accounts:", accounts_rejected.count())
print("Duplicate records:", accounts_duplicates.count())

display(accounts_silver.orderBy("account_id"))

# COMMAND ----------

# Save valid accounts
accounts_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.accounts")

# Save rejected accounts
accounts_rejected.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.accounts_rejected")

# Save duplicate accounts
accounts_duplicates.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.accounts_duplicates")

print("Accounts Silver tables created successfully!")

# COMMAND ----------

for table_name in [
    "accounts",
    "accounts_rejected",
    "accounts_duplicates"
]:
    df = spark.table(f"payment_catalog.silver.{table_name}")
    print(f"{table_name}: {df.count()} rows")

# COMMAND ----------

cards_bronze = spark.table("payment_catalog.bronze.cards")

display(
    cards_bronze.orderBy("card_id")
)

# COMMAND ----------

cards_clean = cards_bronze

# Standardize text columns
cards_clean = (
    cards_clean
    .withColumn("card_id", F.trim(F.col("card_id")))
    .withColumn("account_id", F.trim(F.col("account_id")))
    .withColumn("card_type", F.upper(F.trim(F.col("card_type"))))
    .withColumn("card_brand", F.upper(F.trim(F.col("card_brand"))))
    .withColumn("card_status", F.upper(F.trim(F.col("card_status"))))
    .withColumn("card_last_four", F.trim(F.col("card_last_four")))
)

# Correct known status typo and keep audit information
cards_clean = (
    cards_clean
    .withColumn(
        "status_correction",
        F.when(
            F.col("card_status") == "ACTVE",
            F.lit("ACTVE -> ACTIVE")
        )
    )
    .withColumn(
        "card_status",
        F.when(
            F.col("card_status") == "ACTVE",
            F.lit("ACTIVE")
        ).otherwise(F.col("card_status"))
    )
)

# Convert expiry fields safely to integers
cards_clean = (
    cards_clean
    .withColumn(
        "expiry_month_parsed",
        F.expr("try_cast(expiry_month AS INT)")
    )
    .withColumn(
        "expiry_year_parsed",
        F.expr("try_cast(expiry_year AS INT)")
    )
)

# Parse ISO 8601 timestamp
cards_clean = cards_clean.withColumn(
    "issued_at_parsed",
    F.expr("try_to_timestamp(issued_at)")
)

display(cards_clean.orderBy("card_id"))

# COMMAND ----------

# Get valid account IDs from Silver
valid_account_ids = (
    spark.table("payment_catalog.silver.accounts")
    .select("account_id")
    .distinct()
)

# Check whether each card references a valid account
cards_checked = (
    cards_clean
    .join(
        valid_account_ids.withColumn("account_exists", F.lit(True)),
        on="account_id",
        how="left"
    )
)

# Apply validation rules
cards_validated = cards_checked.withColumn(
    "rejection_reason",
    F.concat_ws(
        " | ",
        F.when(
            F.col("card_id").isNull() |
            (F.trim(F.col("card_id")) == ""),
            "Missing card_id"
        ),
        F.when(
            F.col("account_exists").isNull(),
            "Invalid account_id - account not found in Silver"
        ),
        F.when(
            ~F.col("card_type").isin("DEBIT", "CREDIT"),
            "Invalid card_type"
        ),
        F.when(
            ~F.col("card_brand").isin("VISA", "MASTERCARD"),
            "Invalid card_brand"
        ),
        F.when(
            ~F.col("card_last_four").rlike(r"^[0-9]{4}$"),
            "Invalid card_last_four"
        ),
        F.when(
            F.col("expiry_month_parsed").isNull() |
            (~F.col("expiry_month_parsed").between(1, 12)),
            "Invalid expiry_month"
        ),
        F.when(
            F.col("expiry_year_parsed").isNull() |
            (~F.col("expiry_year").rlike(r"^[0-9]{4}$")),
            "Invalid expiry_year"
        ),
        F.when(
            ~F.col("card_status").isin(
                "ACTIVE", "BLOCKED", "EXPIRED"
            ),
            "Invalid card_status"
        ),
        F.when(
            F.col("issued_at_parsed").isNull(),
            "Invalid issued_at"
        )
    )
).drop("account_exists")

display(
    cards_validated.select(
        "card_id",
        "account_id",
        "card_type",
        "card_brand",
        "expiry_month_parsed",
        "expiry_year_parsed",
        "card_status",
        "issued_at_parsed",
        "rejection_reason"
    ).orderBy("card_id")
)

# COMMAND ----------

# 1. Identify duplicate cards
card_window = Window.partitionBy("card_id").orderBy("issued_at")

cards_with_row_number = cards_validated.withColumn(
    "row_num",
    F.row_number().over(card_window)
)

# 2. Keep one record per card_id
cards_deduplicated = (
    cards_with_row_number
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# 3. Preserve duplicate records separately
cards_duplicates = (
    cards_with_row_number
    .filter(F.col("row_num") > 1)
    .drop("row_num")
)

# 4. Separate valid and rejected cards
cards_silver = cards_deduplicated.filter(
    F.col("rejection_reason") == ""
)

cards_rejected = cards_deduplicated.filter(
    F.col("rejection_reason") != ""
)

# 5. Verify results
print("Valid cards:", cards_silver.count())
print("Rejected cards:", cards_rejected.count())
print("Duplicate records:", cards_duplicates.count())

display(cards_silver.orderBy("card_id"))

# COMMAND ----------

# Save valid cards
cards_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.cards")

# Save rejected cards
cards_rejected.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.cards_rejected")

# Save duplicate cards
cards_duplicates.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.cards_duplicates")

print("Cards Silver tables created successfully!")

# COMMAND ----------

for table_name in [
    "cards",
    "cards_rejected",
    "cards_duplicates"
]:
    df = spark.table(f"payment_catalog.silver.{table_name}")
    print(f"{table_name}: {df.count()} rows")

# COMMAND ----------

merchants_bronze = spark.table("payment_catalog.bronze.merchants")

print("Total merchants:", merchants_bronze.count())

display(
    merchants_bronze.orderBy("merchant_id")
)

# COMMAND ----------

merchants_clean = merchants_bronze

merchants_clean = (
    merchants_clean
    .withColumn("merchant_id", F.trim(F.col("merchant_id")))
    .withColumn("merchant_name", F.trim(F.col("merchant_name")))
    .withColumn("merchant_category", F.upper(F.trim(F.col("merchant_category"))))
    .withColumn("country", F.trim(F.col("country")))
    .withColumn("settlement_currency", F.upper(F.trim(F.col("settlement_currency"))))
    .withColumn("country_code", F.upper(F.trim(F.col("country_code"))))
    .withColumn("merchant_status", F.upper(F.trim(F.col("merchant_status"))))
)

# Correct merchant status typo
merchants_clean = (
    merchants_clean
    .withColumn(
        "status_correction",
        F.when(
            F.col("merchant_status") == "ACTVE",
            F.lit("ACTVE -> ACTIVE")
        )
    )
    .withColumn(
        "merchant_status",
        F.when(
            F.col("merchant_status") == "ACTVE",
            F.lit("ACTIVE")
        ).otherwise(F.col("merchant_status"))
    )
)

# Parse created_at
merchants_clean = merchants_clean.withColumn(
    "created_at_parsed",
    F.expr("try_to_timestamp(created_at)")
)

display(merchants_clean.orderBy("merchant_id"))

# COMMAND ----------

merchants_validated = merchants_clean.withColumn(
    "rejection_reason",
    F.concat_ws(
        " | ",
        F.when(
            F.col("merchant_id").isNull() |
            (F.col("merchant_id") == ""),
            "Missing merchant_id"
        ),
        F.when(
            F.col("merchant_name").isNull() |
            (F.col("merchant_name") == ""),
            "Missing merchant_name"
        ),
        F.when(
            F.col("merchant_category").isNull() |
            (F.col("merchant_category") == ""),
            "Missing merchant_category"
        ),
        F.when(
            F.col("country").isNull() |
            (F.col("country") == ""),
            "Missing country"
        ),
        F.when(
            ~F.col("settlement_currency").rlike(r"^[A-Z]{3}$"),
            "Invalid settlement_currency"
        ),
        F.when(
            ~F.col("country_code").rlike(r"^[A-Z]{2}$"),
            "Invalid country_code"
        ),
        F.when(
            ~F.col("merchant_status").isin("ACTIVE", "INACTIVE", "BLOCKED"),
            "Invalid merchant_status"
        ),
        F.when(
            F.col("created_at_parsed").isNull(),
            "Invalid created_at"
        )
    )
)

display(
    merchants_validated
    .select(
        "merchant_id",
        "merchant_name",
        "merchant_status",
        "created_at_parsed",
        "rejection_reason"
    )
    .orderBy("merchant_id")
)

# COMMAND ----------

# 1. Identify duplicate merchant IDs
merchant_window = Window.partitionBy("merchant_id").orderBy("created_at")

merchants_with_row_number = merchants_validated.withColumn(
    "row_num",
    F.row_number().over(merchant_window)
)

# 2. Keep one record per merchant_id
merchants_deduplicated = (
    merchants_with_row_number
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# 3. Preserve duplicate records separately
merchants_duplicates = (
    merchants_with_row_number
    .filter(F.col("row_num") > 1)
    .drop("row_num")
)

# 4. Separate valid and rejected merchants
merchants_silver = merchants_deduplicated.filter(
    F.col("rejection_reason") == ""
)

merchants_rejected = merchants_deduplicated.filter(
    F.col("rejection_reason") != ""
)

# 5. Verify results
print("Valid merchants:", merchants_silver.count())
print("Rejected merchants:", merchants_rejected.count())
print("Duplicate records:", merchants_duplicates.count())

display(merchants_silver.orderBy("merchant_id"))

# COMMAND ----------

# Save valid merchants
merchants_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.merchants")

# Save rejected merchants
merchants_rejected.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.merchants_rejected")

# Save duplicate merchants
merchants_duplicates.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.merchants_duplicates")

print("Merchants Silver tables created successfully!")

# COMMAND ----------

for table_name in [
    "merchants",
    "merchants_rejected",
    "merchants_duplicates"
]:
    df = spark.table(f"payment_catalog.silver.{table_name}")
    print(f"{table_name}: {df.count()} rows")

# COMMAND ----------

authorizations_bronze = spark.table(
    "payment_catalog.bronze.authorizations"
)

print("Total authorizations:", authorizations_bronze.count())

display(
    authorizations_bronze.orderBy("authorization_id")
)

# COMMAND ----------

authorizations_clean = authorizations_bronze

authorizations_clean = (
    authorizations_clean
    .withColumn("authorization_id", F.trim(F.col("authorization_id")))
    .withColumn("card_id", F.trim(F.col("card_id")))
    .withColumn("merchant_id", F.trim(F.col("merchant_id")))
    .withColumn("currency", F.upper(F.trim(F.col("currency"))))
    .withColumn(
        "authorization_status",
        F.upper(F.trim(F.col("authorization_status")))
    )
    .withColumn("response_code", F.trim(F.col("response_code")))
    .withColumn("authorization_code", F.trim(F.col("authorization_code")))
    .withColumn("channel", F.upper(F.trim(F.col("channel"))))
)

# Parse amount
authorizations_clean = authorizations_clean.withColumn(
    "authorization_amount_parsed",
    F.expr("try_cast(authorization_amount AS DECIMAL(18,2))")
)

# Parse timestamp
authorizations_clean = authorizations_clean.withColumn(
    "authorized_at_parsed",
    F.expr("try_to_timestamp(authorized_at)")
)

display(
    authorizations_clean.orderBy("authorization_id")
)

# COMMAND ----------

# Get valid parent IDs from Silver tables
valid_card_ids = (
    spark.table("payment_catalog.silver.cards")
    .select("card_id")
    .distinct()
)

valid_merchant_ids = (
    spark.table("payment_catalog.silver.merchants")
    .select("merchant_id")
    .distinct()
)

# Check card and merchant relationships
authorizations_checked = (
    authorizations_clean
    .join(
        valid_card_ids.withColumn("card_exists", F.lit(True)),
        on="card_id",
        how="left"
    )
    .join(
        valid_merchant_ids.withColumn("merchant_exists", F.lit(True)),
        on="merchant_id",
        how="left"
    )
)

display(
    authorizations_checked.select(
        "authorization_id",
        "card_id",
        "card_exists",
        "merchant_id",
        "merchant_exists"
    ).orderBy("authorization_id")
)

# COMMAND ----------

authorizations_validated = authorizations_checked.withColumn(
    "rejection_reason",
    F.concat_ws(
        " | ",
        F.when(
            F.col("authorization_id").isNull() |
            (F.col("authorization_id") == ""),
            "Missing authorization_id"
        ),
        F.when(
            F.col("card_exists").isNull(),
            "Invalid card_id - card not found in Silver"
        ),
        F.when(
            F.col("merchant_exists").isNull(),
            "Invalid merchant_id - merchant not found in Silver"
        ),
        F.when(
            F.col("authorization_amount_parsed").isNull() |
            (F.col("authorization_amount_parsed") <= 0),
            "Invalid authorization_amount"
        ),
        F.when(
            ~F.col("currency").rlike(r"^[A-Z]{3}$"),
            "Invalid currency"
        ),
        F.when(
            ~F.col("authorization_status").isin("APPROVED", "DECLINED"),
            "Invalid authorization_status"
        ),
        F.when(
            F.col("response_code").isNull() |
            (F.col("response_code") == ""),
            "Missing response_code"
        ),
        F.when(
            (F.col("authorization_status") == "APPROVED") &
            (
                F.col("authorization_code").isNull() |
                (F.col("authorization_code") == "")
            ),
            "Missing authorization_code for APPROVED authorization"
        ),
        F.when(
            ~F.col("channel").isin("POS", "ECOMMERCE", "CONTACTLESS"),
            "Invalid channel"
        ),
        F.when(
            F.col("authorized_at_parsed").isNull(),
            "Invalid authorized_at"
        )
    )
).drop("card_exists", "merchant_exists")

display(
    authorizations_validated.select(
        "authorization_id",
        "authorization_status",
        "authorization_code",
        "rejection_reason"
    ).orderBy("authorization_id")
)

# COMMAND ----------

# 1. Identify duplicate authorization IDs
authorization_window = Window.partitionBy(
    "authorization_id"
).orderBy("authorized_at")

authorizations_with_row_number = authorizations_validated.withColumn(
    "row_num",
    F.row_number().over(authorization_window)
)

# 2. Keep one record per authorization_id
authorizations_deduplicated = (
    authorizations_with_row_number
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# 3. Preserve duplicate records separately
authorizations_duplicates = (
    authorizations_with_row_number
    .filter(F.col("row_num") > 1)
    .drop("row_num")
)

# 4. Separate valid and rejected authorizations
authorizations_silver = authorizations_deduplicated.filter(
    F.col("rejection_reason") == ""
)

authorizations_rejected = authorizations_deduplicated.filter(
    F.col("rejection_reason") != ""
)

# 5. Verify results
print("Valid authorizations:", authorizations_silver.count())
print("Rejected authorizations:", authorizations_rejected.count())
print("Duplicate records:", authorizations_duplicates.count())

display(
    authorizations_silver.orderBy("authorization_id")
)

# COMMAND ----------

# Save valid authorizations
authorizations_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.authorizations")

# Save rejected authorizations
authorizations_rejected.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.authorizations_rejected")

# Save duplicate authorizations
authorizations_duplicates.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.authorizations_duplicates")

print("Authorizations Silver tables created successfully!")

# COMMAND ----------

for table_name in [
    "authorizations",
    "authorizations_rejected",
    "authorizations_duplicates"
]:
    df = spark.table(f"payment_catalog.silver.{table_name}")
    print(f"{table_name}: {df.count()} rows")

# COMMAND ----------

transactions_bronze = spark.table(
    "payment_catalog.bronze.transactions"
)

print("Total transactions:", transactions_bronze.count())

display(
    transactions_bronze.orderBy("transaction_id")
)

# COMMAND ----------

transactions_clean = transactions_bronze

transactions_clean = (
    transactions_clean
    .withColumn("transaction_id", F.trim(F.col("transaction_id")))
    .withColumn("authorization_id", F.trim(F.col("authorization_id")))
    .withColumn("card_id", F.trim(F.col("card_id")))
    .withColumn("merchant_id", F.trim(F.col("merchant_id")))
    .withColumn("currency", F.upper(F.trim(F.col("currency"))))
    .withColumn(
        "transaction_status",
        F.upper(F.trim(F.col("transaction_status")))
    )
    .withColumn("order_reference", F.trim(F.col("order_reference")))
)

# Convert transaction amount
transactions_clean = transactions_clean.withColumn(
    "transaction_amount_parsed",
    F.expr("try_cast(transaction_amount AS DECIMAL(18,2))")
)

# Convert transaction timestamp
transactions_clean = transactions_clean.withColumn(
    "transaction_at_parsed",
    F.expr("try_to_timestamp(transaction_at)")
)

# Convert settlement timestamp
transactions_clean = transactions_clean.withColumn(
    "settled_at_parsed",
    F.expr("try_to_timestamp(settled_at)")
)

display(
    transactions_clean.orderBy("transaction_id")
)

# COMMAND ----------

# Get valid parent IDs from Silver tables
valid_authorization_ids = (
    spark.table("payment_catalog.silver.authorizations")
    .select("authorization_id")
    .distinct()
)

valid_card_ids = (
    spark.table("payment_catalog.silver.cards")
    .select("card_id")
    .distinct()
)

valid_merchant_ids = (
    spark.table("payment_catalog.silver.merchants")
    .select("merchant_id")
    .distinct()
)

# Check all three relationships
transactions_checked = (
    transactions_clean
    .join(
        valid_authorization_ids.withColumn(
            "authorization_exists", F.lit(True)
        ),
        on="authorization_id",
        how="left"
    )
    .join(
        valid_card_ids.withColumn(
            "card_exists", F.lit(True)
        ),
        on="card_id",
        how="left"
    )
    .join(
        valid_merchant_ids.withColumn(
            "merchant_exists", F.lit(True)
        ),
        on="merchant_id",
        how="left"
    )
)

display(
    transactions_checked.select(
        "transaction_id",
        "authorization_id",
        "authorization_exists",
        "card_id",
        "card_exists",
        "merchant_id",
        "merchant_exists"
    ).orderBy("transaction_id")
)

# COMMAND ----------

transactions_validated = transactions_checked.withColumn(
    "rejection_reason",
    F.concat_ws(
        " | ",
        F.when(
            F.col("transaction_id").isNull() |
            (F.col("transaction_id") == ""),
            "Missing transaction_id"
        ),
        F.when(
            F.col("authorization_exists").isNull(),
            "Invalid authorization_id - authorization not found in Silver"
        ),
        F.when(
            F.col("card_exists").isNull(),
            "Invalid card_id - card not found in Silver"
        ),
        F.when(
            F.col("merchant_exists").isNull(),
            "Invalid merchant_id - merchant not found in Silver"
        ),
        F.when(
            F.col("transaction_amount_parsed").isNull() |
            (F.col("transaction_amount_parsed") <= 0),
            "Invalid transaction_amount"
        ),
        F.when(
            ~F.col("currency").rlike(r"^[A-Z]{3}$"),
            "Invalid currency"
        ),
        F.when(
            ~F.col("transaction_status").isin("CAPTURED", "DECLINED"),
            "Invalid transaction_status"
        ),
        F.when(
            F.col("transaction_at_parsed").isNull(),
            "Invalid transaction_at"
        ),
        F.when(
            (F.col("transaction_status") == "CAPTURED") &
            F.col("settled_at_parsed").isNull(),
            "Missing settled_at for CAPTURED transaction"
        ),
        F.when(
            F.col("order_reference").isNull() |
            (F.col("order_reference") == ""),
            "Missing order_reference"
        )
    )
).drop(
    "authorization_exists",
    "card_exists",
    "merchant_exists"
)

display(
    transactions_validated.select(
        "transaction_id",
        "transaction_status",
        "transaction_amount_parsed",
        "transaction_at_parsed",
        "settled_at_parsed",
        "rejection_reason"
    ).orderBy("transaction_id")
)

# COMMAND ----------

# 1. Identify duplicate transaction IDs
transaction_window = Window.partitionBy(
    "transaction_id"
).orderBy("transaction_at")

transactions_with_row_number = transactions_validated.withColumn(
    "row_num",
    F.row_number().over(transaction_window)
)

# 2. Keep one record per transaction_id
transactions_deduplicated = (
    transactions_with_row_number
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# 3. Preserve duplicate records separately
transactions_duplicates = (
    transactions_with_row_number
    .filter(F.col("row_num") > 1)
    .drop("row_num")
)

# 4. Separate valid and rejected transactions
transactions_silver = transactions_deduplicated.filter(
    F.col("rejection_reason") == ""
)

transactions_rejected = transactions_deduplicated.filter(
    F.col("rejection_reason") != ""
)

# 5. Verify results
print("Valid transactions:", transactions_silver.count())
print("Rejected transactions:", transactions_rejected.count())
print("Duplicate records:", transactions_duplicates.count())

display(
    transactions_silver.orderBy("transaction_id")
)

# COMMAND ----------

# Save valid transactions
transactions_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.transactions")

# Save rejected transactions
transactions_rejected.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.transactions_rejected")

# Save duplicate transactions
transactions_duplicates.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.silver.transactions_duplicates")

print("Transactions Silver tables created successfully!")

# COMMAND ----------

for table_name in [
    "transactions",
    "transactions_rejected",
    "transactions_duplicates"
]:
    df = spark.table(f"payment_catalog.silver.{table_name}")
    print(f"{table_name}: {df.count()} rows")

# COMMAND ----------

for table_name in [
    "customers",
    "accounts",
    "cards",
    "merchants",
    "authorizations",
    "transactions"
]:
    print(f"\n--- {table_name.upper()} ---")
    spark.table(f"payment_catalog.silver.{table_name}").printSchema()