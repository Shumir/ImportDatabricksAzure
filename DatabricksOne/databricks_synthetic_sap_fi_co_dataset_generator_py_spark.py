# Databricks notebook source
# MAGIC %md
# MAGIC # Synthetic SAP‑like Financial Dataset (Delta, UC‑ready)
# MAGIC **Goal:** Generate a realistic, correlated multi‑table dataset (FI/CO‑style) for pipelines, joins, and analytics.
# MAGIC
# MAGIC **Tables:**
# MAGIC - Master: `company`, `cost_center`, `gl_account`, `vendor`, `customer`, `fx_rate`
# MAGIC - Purchasing: `purchase_order`, `purchase_order_item`, `invoice`, `payment`
# MAGIC - Sales: `sales_order`, `sales_order_item`
# MAGIC - Accounting: `journal_entry`
# MAGIC
# MAGIC **Notes:**
# MAGIC - Uses only PySpark + builtin functions (no external deps).
# MAGIC - Deterministic with `seed`.
# MAGIC - Writes **Delta** into **Unity Catalog**: `<catalog>.<schema>.<table>`.
# MAGIC - Creates minimally balanced double‑entry postings via `journal_entry` derived from purchasing & sales flows.

# COMMAND ----------

# DBTITLE 1,Parameters (Widgets)
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql import Window
import random

# Defaults — you can tweak via widgets or assign directly
try:
    dbutils.widgets.text("catalog", "ws")                # Your UC catalog
    dbutils.widgets.text("schema", "sap_sim")             # Your UC schema
    dbutils.widgets.text("seed", "42")
    dbutils.widgets.text("months", "12")                 # number of months back from start_date
    dbutils.widgets.text("start_date", "2024-01-01")     # inclusive start of synthetic calendar
    dbutils.widgets.text("n_companies", "4")
    dbutils.widgets.text("cc_per_company", "20")
    dbutils.widgets.text("n_vendors", "250")
    dbutils.widgets.text("n_customers", "1000")
    dbutils.widgets.text("n_pos", "4000")                # purchase orders (headers)
    dbutils.widgets.text("n_sos", "6000")                # sales orders (headers)
except Exception:
    # Not running in Databricks widgets context — set fallbacks
    pass

catalog = dbutils.widgets.get("catalog") if 'dbutils' in globals() else "ws"
schema  = dbutils.widgets.get("schema")  if 'dbutils' in globals() else "sap_sim"
seed    = int(dbutils.widgets.get("seed")) if 'dbutils' in globals() else 42
months  = int(dbutils.widgets.get("months")) if 'dbutils' in globals() else 12
start_date = dbutils.widgets.get("start_date") if 'dbutils' in globals() else "2024-01-01"
n_companies = int(dbutils.widgets.get("n_companies")) if 'dbutils' in globals() else 4
cc_per_company = int(dbutils.widgets.get("cc_per_company")) if 'dbutils' in globals() else 20
n_vendors = int(dbutils.widgets.get("n_vendors")) if 'dbutils' in globals() else 250
n_customers = int(dbutils.widgets.get("n_customers")) if 'dbutils' in globals() else 1000
n_pos = int(dbutils.widgets.get("n_pos")) if 'dbutils' in globals() else 4000
n_sos = int(dbutils.widgets.get("n_sos")) if 'dbutils' in globals() else 6000

random.seed(seed)
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"USE {catalog}.{schema}")

# COMMAND ----------

# DBTITLE 1,Utility helpers
# sequence of calendar dates for N months from start_date (month granularity)
cal_df = (spark.range(months)
    .withColumn("month_index", F.col("id"))
    .withColumn("month_start", F.add_months(F.to_date(F.lit(start_date)), F.col("month_index")))
    .drop("id"))

# Simple in-memory lists for countries & currencies
countries = [
    ("DE", "EUR"), ("PL", "PLN"), ("US", "USD"), ("GB", "GBP"), ("FR", "EUR"), ("CZ", "CZK"), ("SE", "SEK")
]
industries = ["Manufacturing", "Energy", "Retail", "Finance", "Healthcare", "Automotive", "Tech"]
segments = ["Enterprise", "MidMarket", "SMB", "Public"]
payment_methods = ["BankTransfer", "Card", "Cash"]

# COMMAND ----------

# DBTITLE 1,Company (master)
company_rows = []
for i in range(n_companies):
    ctry, curr = random.choice(countries)
    company_rows.append((i+1, f"Company_{i+1:02d}", ctry, curr, random.choice(industries)))

company_df = spark.createDataFrame(company_rows, schema=T.StructType([
    T.StructField("CompanyID", T.IntegerType(), False),
    T.StructField("CompanyName", T.StringType(), False),
    T.StructField("Country", T.StringType(), False),
    T.StructField("Currency", T.StringType(), False),
    T.StructField("Industry", T.StringType(), False),
]))

(company_df
 .write.mode("overwrite")
 .option("overwriteSchema", "true")
 .format("delta").saveAsTable("company"))

# COMMAND ----------

# DBTITLE 1,Cost Center (master, with validity)
# --- Cost Center (fixed) ---
from datetime import date

def add_months_py(d: date, months: int) -> date:
    # safe month add without external libs
    y = d.year + (d.month - 1 + months) // 12
    m = (d.month - 1 + months) % 12 + 1
    # days in month
    dim = [31, 29 if (y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m-1]
    day = min(d.day, dim)
    return date(y, m, day)

# collect month starts ONCE
month_starts = [r["month_start"] for r in cal_df.collect()]

cc_rows = []
for c in company_rows:  # (CompanyID, ...)
    for i in range(cc_per_company):
        valid_from_idx = random.randint(0, max(0, months - 6))
        duration_m = random.randint(3, 18)  # 3–18 months validity
        valid_from = month_starts[valid_from_idx]
        valid_to   = add_months_py(valid_from, duration_m)
        cc_rows.append((
            len(cc_rows)+1,
            c[0],  # CompanyID
            f"CC_{c[0]:02d}_{i+1:03d}",
            f"Manager_{(i%17)+1:02d}",
            valid_from,
            valid_to
        ))

cc_schema = T.StructType([
    T.StructField("CostCenterID", T.IntegerType(), False),
    T.StructField("CompanyID",   T.IntegerType(), False),
    T.StructField("Name",        T.StringType(),  False),
    T.StructField("Manager",     T.StringType(),  False),
    T.StructField("ValidFrom",   T.DateType(),    False),
    T.StructField("ValidTo",     T.DateType(),    False),
])

cost_center_df = spark.createDataFrame(cc_rows, cc_schema)

(cost_center_df
 .write.mode("overwrite")
 .option("overwriteSchema", "true")
 .format("delta").saveAsTable("cost_center"))


# COMMAND ----------

# DBTITLE 1,GL Account (chart of accounts)
# Minimal realistic set
coa = [
    (100000, "Cash", "Asset", "Current Asset"),
    (120000, "Accounts Receivable", "Asset", "Current Asset"),
    (200000, "Accounts Payable", "Liability", "Current Liability"),
    (400000, "Sales Revenue", "Revenue", "Revenue"),
    (500000, "COGS", "Expense", "Cost of Sales"),
    (600100, "Office Supplies", "Expense", "Opex"),
    (600200, "IT Services", "Expense", "Opex"),
    (600300, "Travel", "Expense", "Opex"),
]

gl_df = spark.createDataFrame(coa, schema=T.StructType([
    T.StructField("GLAccountID", T.IntegerType(), False),
    T.StructField("AccountName", T.StringType(), False),
    T.StructField("AccountType", T.StringType(), False),
    T.StructField("BalanceSheetCategory", T.StringType(), False),
]))

(gl_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("gl_account"))

# COMMAND ----------

# DBTITLE 1,Vendor & Customer (masters)
ven_rows = []
for i in range(n_vendors):
    ctry, _ = random.choice(countries)
    ven_rows.append((i+1, f"Vendor_{i+1:05d}", ctry, random.choice(industries)))

vendor_df = spark.createDataFrame(ven_rows, T.StructType([
    T.StructField("VendorID", T.IntegerType(), False),
    T.StructField("VendorName", T.StringType(), False),
    T.StructField("Country", T.StringType(), False),
    T.StructField("Industry", T.StringType(), False),
]))

cus_rows = []
for i in range(n_customers):
    ctry, _ = random.choice(countries)
    cus_rows.append((i+1, f"Customer_{i+1:06d}", ctry, random.choice(segments)))

customer_df = spark.createDataFrame(cus_rows, T.StructType([
    T.StructField("CustomerID", T.IntegerType(), False),
    T.StructField("CustomerName", T.StringType(), False),
    T.StructField("Country", T.StringType(), False),
    T.StructField("Segment", T.StringType(), False),
]))

vendor_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("vendor")
customer_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("customer")

# COMMAND ----------

# DBTITLE 1,FX rates per month (home currency: company.Currency)
fx_rows = []
for m in range(months):
    for ctry, curr in set(countries):
        # base EUR reference, add mild drift & noise; make PLN, GBP, USD plausible but synthetic
        base = 1.0
        if curr == "EUR": base = 1.0 + 0.01*(m/months)
        elif curr == "USD": base = 1.08 + 0.015*(m/months)
        elif curr == "PLN": base = 4.3 + 0.05*(m/months)
        elif curr == "GBP": base = 0.86 + 0.005*(m/months)
        elif curr == "CZK": base = 25.0 + 0.2*(m/months)
        elif curr == "SEK": base = 11.2 + 0.05*(m/months)
        else: base = 1.0
        noise = (random.random()-0.5) * (0.02 if curr in ("EUR","USD","GBP") else 0.3)
        fx_rows.append((
            m,
            curr,
            base + noise,
        ))

fx_df = spark.createDataFrame(fx_rows, T.StructType([
    T.StructField("MonthIndex", T.IntegerType(), False),
    T.StructField("Currency", T.StringType(), False),
    T.StructField("RateToEUR", T.DoubleType(), False),
])).dropDuplicates(["MonthIndex","Currency"]).join(cal_df, F.col("MonthIndex") == F.col("month_index")).drop("month_index")

fx_df.write.mode("overwrite").option("overwriteSchema","true").format("delta").saveAsTable("fx_rate")

# COMMAND ----------

# DBTITLE 1,Helper UDFs for skew/seasonality
@F.udf("double")
def seasonality_multiplier(order_date):
    # stronger sales in Q2/Q4, lower in Q1
    m = int(order_date.strftime("%m"))
    if m in (4,5,6):
        return 1.15
    if m in (10,11,12):
        return 1.25
    if m in (1,2):
        return 0.9
    return 1.0

@F.udf("double")
def segment_multiplier(seg):
    return {"Enterprise":1.4, "MidMarket":1.1, "SMB":0.7, "Public":1.0}.get(seg,1.0)

@F.udf("double")
def industry_po_spend_mult(ind):
    return {"Manufacturing":1.3, "Energy":1.25, "Retail":1.0, "Finance":0.9, "Healthcare":1.1, "Automotive":1.2, "Tech":1.15}.get(ind,1.0)

# COMMAND ----------

# DBTITLE 1,Purchase Orders (headers)
# Join company + vendor to bias cross-border probability and spend by industry
company_bc = F.broadcast(company_df)
vendor_bc = F.broadcast(vendor_df)

po_base = (spark.range(n_pos)
    .withColumn("POID", (F.col("id")+1).cast("int"))
    .withColumn("CompanyID", (F.rand(seed)*n_companies+1).cast("int"))
    .drop("id"))

po_df = (po_base
    .join(company_bc, "CompanyID")
    .withColumn("VendorID", (F.rand(seed+1)*n_vendors+1).cast("int"))
    .join(vendor_bc.select("VendorID","Country","Industry").withColumnRenamed("Country","VendorCountry").withColumnRenamed("Industry","VendorIndustry"), "VendorID")
    .withColumn("OrderMonthIndex", (F.rand(seed+2)*months).cast("int"))
    .join(cal_df.withColumnRenamed("month_start","OrderDate"), F.col("OrderMonthIndex")==F.col("month_index"))
    .drop("month_index")
    .withColumn("CrossBorder", (F.col("Country") != F.col("VendorCountry")))
    .withColumn("BaseAmount", (F.rand(seed+3)*8000 + 2000) * industry_po_spend_mult(F.col("VendorIndustry")))
    .withColumn("TotalAmount", (F.col("BaseAmount") * (F.when(F.col("CrossBorder"), 1.08).otherwise(1.0))))
    .withColumn("Currency", F.col("Currency"))
    .withColumn("Status", F.when(F.rand(seed+4) > 0.1, F.lit("Released")).otherwise("Draft"))
    .select("POID","CompanyID","VendorID","OrderDate","TotalAmount","Currency","Status"))

po_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("purchase_order")

# COMMAND ----------

# DBTITLE 1,Purchase Order Items (1..5 per PO)
items_per_po = (po_df
    .withColumn("n_items", (F.rand(seed+5)*5+1).cast("int")))

item_rows = (items_per_po
    .select("POID","CompanyID","OrderDate","n_items")
    .withColumn("exploded", F.expr("sequence(1, n_items)"))
    .withColumn("line", F.explode("exploded")).drop("exploded"))

# Map lines to expense GLs and valid cost centers
expense_gl = gl_df.filter(F.col("AccountType") == "Expense").select("GLAccountID").cache()
cc_valid = cost_center_df.select("CostCenterID","CompanyID","ValidFrom","ValidTo")

poi_df = (item_rows
    .withColumn("POItemID", (F.monotonically_increasing_id() % 900000000).cast("long"))
    .withColumn("Quantity", (F.rand(seed+6)*50+1).cast("int"))
    .withColumn("UnitPrice", (F.rand(seed+7)*400+20))
    .withColumn("Amount", F.round(F.col("Quantity")*F.col("UnitPrice"),2))
    .join(expense_gl.withColumn("rn", F.row_number().over(Window.orderBy(F.lit(1)))).limit(1), how="cross")
    .withColumnRenamed("GLAccountID","GLAccountID")
    .join(cc_valid, ["CompanyID"]) 
    .where((F.col("OrderDate")>=F.col("ValidFrom")) & (F.col("OrderDate")<=F.col("ValidTo")))
    .withColumn("CostCenterID", F.col("CostCenterID"))
    .select("POItemID","POID","GLAccountID","CostCenterID","Quantity","UnitPrice","Amount"))

poi_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable("purchase_order_item")

# COMMAND ----------

# DBTITLE 1,Invoices (0.9 probability per PO, delayed from OrderDate)
inv_df = (po_df
    .withColumn("emit", F.rand(seed+8) > 0.1)
    .filter("emit")
    .withColumn("InvoiceID", (F.monotonically_increasing_id() % 900000000).cast("long"))
    .withColumn("InvoiceDate", F.date_add(F.col("OrderDate"), (F.rand(seed+9)*30+5).cast("int")))
    .withColumn("Amount", F.round(F.col("TotalAmount") * (F.rand(seed+10)*0.1 + 0.95),2))
    .withColumn("PaymentStatus", F.when(F.rand(seed+11) > 0.2, "Open").otherwise("PartiallyPaid"))
    .select("InvoiceID","POID","VendorID","InvoiceDate","Amount","Currency","PaymentStatus"))

inv_df.write.mode("overwrite").option("overwriteSchema","true").format("delta").saveAsTable("invoice")

# COMMAND ----------

# DBTITLE 1,Payments (some full, some partial, some none)
pay_df = (inv_df
    .withColumn("make_payment", F.rand(seed+12) > 0.35)
    .filter("make_payment")
    .withColumn("PaymentID", (F.monotonically_increasing_id() % 900000000).cast("long"))
    .withColumn("PaymentDate", F.date_add(F.col("InvoiceDate"), (F.rand(seed+13)*40+5).cast("int")))
    .withColumn("Method", F.when(F.rand(seed+14) < 0.8, F.lit("BankTransfer")).otherwise(F.lit("Card")))
    .withColumn("Amount", F.round(F.col("Amount") * (F.rand(seed+15)*0.4 + 0.5),2))
    .select("PaymentID","InvoiceID","PaymentDate","Amount","Method"))

pay_df.write.mode("overwrite").option("overwriteSchema","true").format("delta").saveAsTable("payment")

# COMMAND ----------

# DBTITLE 1,Sales Orders (headers)
customer_bc = F.broadcast(customer_df)

so_base = (spark.range(n_sos)
    .withColumn("SOID", (F.col("id")+1).cast("int"))
    .withColumn("CompanyID", (F.rand(seed+16)*n_companies+1).cast("int"))
    .drop("id"))

so_df = (so_base
    .join(company_bc, "CompanyID")
    .withColumn("CustomerID", (F.rand(seed+17)*n_customers+1).cast("int"))
    .join(customer_bc.select("CustomerID","Segment").alias("C"), "CustomerID")
    .withColumn("OrderMonthIndex", (F.rand(seed+18)*months).cast("int"))
    .join(cal_df.withColumnRenamed("month_start","OrderDate"), F.col("OrderMonthIndex")==F.col("month_index")).drop("month_index")
    .withColumn("Base", (F.rand(seed+19)*9000 + 1000))
    .withColumn("TotalAmount", F.round(F.col("Base") * seasonality_multiplier(F.col("OrderDate")) * segment_multiplier(F.col("Segment")),2))
    .withColumn("Currency", F.col("Currency"))
    .withColumn("Status", F.when(F.rand(seed+20) > 0.15, "Confirmed").otherwise("Draft"))
    .select("SOID","CompanyID","CustomerID","OrderDate","TotalAmount","Currency","Status"))

so_df.write.mode("overwrite").option("overwriteSchema","true").format("delta").saveAsTable("sales_order")

# COMMAND ----------

# DBTITLE 1,Sales Order Items (1..6 per SO)
rev_gl = gl_df.filter(F.col("AccountName") == "Sales Revenue").select("GLAccountID").limit(1)

so_items = (so_df
    .withColumn("n_items", (F.rand(seed+21)*6+1).cast("int"))
    .select("SOID","CompanyID","OrderDate","n_items")
    .withColumn("exploded", F.expr("sequence(1, n_items)"))
    .withColumn("line", F.explode("exploded")).drop("exploded"))

soi_df = (so_items
    .withColumn("SOItemID", (F.monotonically_increasing_id() % 900000000).cast("long"))
    .withColumn("Quantity", (F.rand(seed+22)*60+1).cast("int"))
    .withColumn("UnitPrice", (F.rand(seed+23)*600+30))
    .withColumn("Amount", F.round(F.col("Quantity")*F.col("UnitPrice"),2))
    .join(rev_gl)
    .select("SOItemID","SOID","GLAccountID","Quantity","UnitPrice","Amount"))

soi_df.write.mode("overwrite").option("overwriteSchema","true").format("delta").saveAsTable("sales_order_item")

# COMMAND ----------

# DBTITLE 1,Journal Entries (derived & balanced)
# Purchasing: Invoice -> Dr Expense, Cr AP; Payment -> Dr AP, Cr Cash
exp_gl_ids = [r[0] for r in expense_gl.collect()]

je_schema = T.StructType([
    T.StructField("EntryID", T.LongType(), False),
    T.StructField("CompanyID", T.IntegerType(), False),
    T.StructField("PostingDate", T.DateType(), False),
    T.StructField("GLAccountID", T.IntegerType(), False),
    T.StructField("Debit", T.DoubleType(), False),
    T.StructField("Credit", T.DoubleType(), False),
    T.StructField("CostCenterID", T.IntegerType(), True),
    T.StructField("VendorID", T.IntegerType(), True),
    T.StructField("CustomerID", T.IntegerType(), True),
    T.StructField("Reference", T.StringType(), True),
])

# Map PO->Company & random cost center valid on invoice date
po_hdr = po_df.select("POID","CompanyID","OrderDate")
cc_for_po = (cost_center_df
    .withColumn("rn", F.row_number().over(Window.partitionBy("CompanyID").orderBy("CostCenterID"))))

inv_enriched = (inv_df
    .join(po_hdr, "POID")
    .join(cc_for_po, "CompanyID")
    .where((F.col("InvoiceDate")>=F.col("ValidFrom")) & (F.col("InvoiceDate")<=F.col("ValidTo")))
    .withColumn("rn2", F.row_number().over(Window.partitionBy("InvoiceID").orderBy("rn")))
    .filter("rn2=1")
    .select("InvoiceID","VendorID","CompanyID","InvoiceDate","Amount","CostCenterID"))

# JE from invoices
je_inv_expense = (inv_enriched
    .withColumn("EntryID", (F.monotonically_increasing_id() % 900000000))
    .withColumn("GLAccountID", F.array(*[F.lit(x) for x in exp_gl_ids]).getItem((F.rand(seed+24)*len(exp_gl_ids)).cast("int")))
    .withColumn("PostingDate", F.col("InvoiceDate"))
    .withColumn("Debit", F.col("Amount"))
    .withColumn("Credit", F.lit(0.0))
    .withColumn("VendorID", F.col("VendorID"))
    .withColumn("CustomerID", F.lit(None).cast("int"))
    .withColumn("Reference", F.concat(F.lit("INV-EXP-"), F.col("InvoiceID")))
    .select("EntryID","CompanyID","PostingDate","GLAccountID","Debit","Credit","CostCenterID","VendorID","CustomerID","Reference"))

je_inv_ap = (inv_enriched
    .withColumn("EntryID", (F.monotonically_increasing_id() % 900000000)+1000000000)
    .withColumn("GLAccountID", F.lit(200000))
    .withColumn("PostingDate", F.col("InvoiceDate"))
    .withColumn("Debit", F.lit(0.0))
    .withColumn("Credit", F.col("Amount"))
    .withColumn("VendorID", F.col("VendorID"))
    .withColumn("CustomerID", F.lit(None).cast("int"))
    .withColumn("CostCenterID", F.lit(None).cast("int"))
    .withColumn("Reference", F.concat(F.lit("INV-AP-"), F.col("InvoiceID")))
    .select("EntryID","CompanyID","PostingDate","GLAccountID","Debit","Credit","CostCenterID","VendorID","CustomerID","Reference"))

# JE from payments
pay_enriched = (pay_df
    .join(inv_df.select("InvoiceID","POID","VendorID","Amount","InvoiceDate"), "InvoiceID")
    .join(po_hdr, "POID"))

je_pay_ap = (pay_enriched
    .withColumn("EntryID", (F.monotonically_increasing_id() % 900000000)+2000000000)
    .withColumn("GLAccountID", F.lit(200000))
    .withColumn("PostingDate", F.col("PaymentDate"))
    .withColumn("Debit", F.col("Amount"))
    .withColumn("Credit", F.lit(0.0))
    .withColumn("VendorID", F.col("VendorID"))
    .withColumn("Reference", F.concat(F.lit("PAY-AP-"), F.col("InvoiceID")))
    .select("EntryID","CompanyID","PostingDate","GLAccountID","Debit","Credit",F.lit(None).cast("int").alias("CostCenterID"),"VendorID",F.lit(None).cast("int").alias("CustomerID"),"Reference"))

je_pay_cash = (pay_enriched
    .withColumn("EntryID", (F.monotonically_increasing_id() % 900000000)+3000000000)
    .withColumn("GLAccountID", F.lit(100000))
    .withColumn("PostingDate", F.col("PaymentDate"))
    .withColumn("Debit", F.lit(0.0))
    .withColumn("Credit", F.col("Amount"))
    .withColumn("VendorID", F.col("VendorID"))
    .withColumn("Reference", F.concat(F.lit("PAY-CASH-"), F.col("InvoiceID")))
    .select("EntryID","CompanyID","PostingDate","GLAccountID","Debit","Credit",F.lit(None).cast("int").alias("CostCenterID"),"VendorID",F.lit(None).cast("int").alias("CustomerID"),"Reference"))

# Sales: SO -> recognize revenue & AR (simplified; assume shipped same month)
so_rev = (so_df
    .withColumn("InvoiceDate", F.date_add(F.col("OrderDate"), (F.rand(seed+25)*15+3).cast("int")))
    .withColumn("Amount", F.col("TotalAmount"))
    .select("SOID","CompanyID","CustomerID","InvoiceDate","Amount"))

je_so_rev = (so_rev
    .withColumn("EntryID", (F.monotonically_increasing_id() % 900000000)+4000000000)
    .withColumn("GLAccountID", F.lit(400000))
    .withColumn("PostingDate", F.col("InvoiceDate"))
    .withColumn("Debit", F.lit(0.0))
    .withColumn("Credit", F.col("Amount"))
    .withColumn("CustomerID", F.col("CustomerID"))
    .withColumn("Reference", F.concat(F.lit("SO-REV-"), F.col("SOID")))
    .select("EntryID","CompanyID","PostingDate","GLAccountID","Debit","Credit",F.lit(None).cast("int").alias("CostCenterID"),F.lit(None).cast("int").alias("VendorID"),"CustomerID","Reference"))

je_so_ar = (so_rev
    .withColumn("EntryID", (F.monotonically_increasing_id() % 900000000)+5000000000)
    .withColumn("GLAccountID", F.lit(120000))
    .withColumn("PostingDate", F.col("InvoiceDate"))
    .withColumn("Debit", F.col("Amount"))
    .withColumn("Credit", F.lit(0.0))
    .withColumn("CustomerID", F.col("CustomerID"))
    .withColumn("Reference", F.concat(F.lit("SO-AR-"), F.col("SOID")))
    .select("EntryID","CompanyID","PostingDate","GLAccountID","Debit","Credit",F.lit(None).cast("int").alias("CostCenterID"),F.lit(None).cast("int").alias("VendorID"),"CustomerID","Reference"))

journal_df = je_inv_expense.unionByName(je_inv_ap).unionByName(je_pay_ap).unionByName(je_pay_cash).unionByName(je_so_rev).unionByName(je_so_ar)

(journal_df
 .write.mode("overwrite").option("overwriteSchema","true").format("delta").saveAsTable("journal_entry"))

# COMMAND ----------

# DBTITLE 1,Optional: Table properties & simple expectations
for tbl in ["company","cost_center","gl_account","vendor","customer","fx_rate","purchase_order","purchase_order_item","invoice","payment","sales_order","sales_order_item","journal_entry"]:
    spark.sql(f"ALTER TABLE {tbl} SET TBLPROPERTIES (delta.enableChangeDataFeed=true)")

spark.sql("""
CREATE OR REPLACE TEMP VIEW data_quality AS
SELECT 'po_total_nonnegative' AS check, COUNT(*) AS bad
FROM purchase_order WHERE TotalAmount < 0
UNION ALL
SELECT 'invoice_amount_nonnegative', COUNT(*) FROM invoice WHERE Amount < 0
UNION ALL
SELECT 'payment_amount_nonnegative', COUNT(*) FROM payment WHERE Amount < 0
UNION ALL
SELECT 'je_balanced_by_company_month', COUNT(*) FROM (
  SELECT CompanyID, date_trunc('month', PostingDate) mth,
         ROUND(SUM(Debit - Credit),2) diff
  FROM journal_entry GROUP BY CompanyID, mth HAVING ROUND(SUM(Debit - Credit),2) != 0
)
""")

display(spark.table("data_quality"))

# COMMAND ----------

# DBTITLE 1,Sanity queries (examples)
# 1) AP aging snapshot (synthetic)
spark.sql("""
WITH inv AS (
  SELECT i.InvoiceID, i.VendorID, i.Amount AS InvAmt, i.InvoiceDate, p.Amount AS PaidAmt, p.PaymentDate
  FROM invoice i
  LEFT JOIN payment p USING(InvoiceID)
), agg AS (
  SELECT InvoiceID, VendorID, InvoiceDate, InvAmt, COALESCE(SUM(PaidAmt),0) AS Paid
  FROM inv GROUP BY InvoiceID, VendorID, InvoiceDate, InvAmt
)
SELECT v.VendorName,
       DATE_TRUNC('month', a.InvoiceDate) AS InvoiceMonth,
       SUM(a.InvAmt - a.Paid) AS OpenBalance
FROM agg a JOIN vendor v USING(VendorID)
GROUP BY v.VendorName, DATE_TRUNC('month', a.InvoiceDate)
ORDER BY InvoiceMonth, OpenBalance DESC
LIMIT 50
""").show(20, truncate=False)

# 2) Profit proxy: Revenue - (PO exp recognized via invoices)
spark.sql("""
WITH rev AS (
  SELECT CompanyID, DATE_TRUNC('month', PostingDate) m, SUM(Credit) AS revenue
  FROM journal_entry WHERE GLAccountID = 400000 GROUP BY CompanyID, m
), exp AS (
  SELECT CompanyID, DATE_TRUNC('month', PostingDate) m, SUM(Debit) AS expense
  FROM journal_entry WHERE GLAccountID IN (600100,600200,600300,500000) GROUP BY CompanyID, m
)
SELECT c.CompanyName, r.m AS Month, COALESCE(r.revenue,0) - COALESCE(e.expense,0) AS ProfitProxy
FROM company c
LEFT JOIN rev r ON c.CompanyID = r.CompanyID
LEFT JOIN exp e ON c.CompanyID = e.CompanyID AND r.m = e.m
ORDER BY CompanyName, Month
LIMIT 100
""").show(20, truncate=False)

# 3) Cost by cost center (invoice‑recognized)
spark.sql("""
SELECT cc.Name AS CostCenter, DATE_TRUNC('month', je.PostingDate) AS Month, SUM(je.Debit) AS Expense
FROM journal_entry je JOIN cost_center cc USING(CostCenterID)
WHERE je.GLAccountID IN (600100,600200,600300,500000)
GROUP BY cc.Name, DATE_TRUNC('month', je.PostingDate)
ORDER BY Expense DESC
LIMIT 50
""").show(20, truncate=False)

# COMMAND ----------

# DBTITLE 1,Output sizes
for t in ["company","cost_center","gl_account","vendor","customer","fx_rate","purchase_order","purchase_order_item","invoice","payment","sales_order","sales_order_item","journal_entry"]:
    cnt = spark.table(t).count()
    print(f"{t}: {cnt}")

# Done. Adjust widget params and re-run to scale volumes or date ranges.