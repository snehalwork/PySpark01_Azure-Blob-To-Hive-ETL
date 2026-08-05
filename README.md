# Azure Blob Storage to Hive ETL using PySpark

## Project Overview
This project demonstrates an ETL pipeline using Azure Blob Storage, Azure Databricks (PySpark), and Hive Metastore.

## Source
Azure Blob Storage (employees.csv)

## Transformations
- Read CSV using PySpark
- Validate Schema
- Validate Datatypes
- Remove Duplicate Records
- Fill Null Values
- Filter Salary > 100000

## Target
Hive Metastore (Delta Table)

## Technologies
- Azure Blob Storage
- Azure Databricks
- PySpark
- Hive Metastore


Absolutely. Since you've completed the project, I recommend organizing it as a **production-style ETL notebook** rather than as individual practice cells. It will look much more professional during interviews and for GitHub.

Below is the recommended notebook structure.

---

# Azure Blob Storage to Hive ETL using PySpark

## Workflow


Azure Blob Storage (employees.csv)
            │
            ▼
      Read CSV File
            │
            ▼
     Validate Schema
            │
            ▼
   Validate Data Types
            │
            ▼
 Remove Duplicate Records
            │
            ▼
     Fill Null Values
            │
            ▼
 Filter Salary > 30000
            │
            ▼
   Write into Hive (Delta)
            │
            ▼
      Verify the Data


---

# Cell 1 - Markdown

text
# Azure Blob Storage to Hive ETL using PySpark

## ETL Workflow

Azure Blob Storage (employees.csv)

↓

Extract
- Read CSV

↓

Transform
- Validate Schema
- Validate Datatypes
- Remove Duplicate Records
- Fill Null Values
- Filter Salary > 30000

↓

Load
- Write to Hive Metastore (Delta Table)


---

# Cell 2 - Configure Azure Blob Storage


# ----------------------------------------
# Azure Blob Storage Configuration
# ----------------------------------------

storage_account_name = "snehalstorage12345"

# Replace with your Azure Storage Account Key
storage_account_key = "<YOUR_STORAGE_ACCOUNT_KEY>"

spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.blob.core.windows.net",
    storage_account_key
)

print("Azure Blob Storage Connected Successfully.")


---

# Cell 3 - Imports


from pyspark.sql import DataFrame
from pyspark.sql.functions import col


---

# Cell 4 - Read CSV Function


def read_csv(file_path: str) -> DataFrame:

    """
    Read CSV file from Azure Blob Storage.
    """

    try:

        print("="*60)
        print("Reading CSV File")
        print("="*60)

        df = (
            spark.read
                 .option("header", True)
                 .option("inferSchema", True)
                 .csv(file_path)
        )

        print(f"Total Records : {df.count()}")

        return df

    except Exception as e:

        print(f"Error : {e}")
        raise


---

# Cell 5 - Validate Schema


def validate_schema(df):

    try:

        print("="*60)
        print("Schema Validation")
        print("="*60)

        df.printSchema()

    except Exception as e:

        print(e)
        raise


---

# Cell 6 - Validate Datatypes


def validate_datatypes(df):

    try:

        expected = {
            "Employee_ID":"string",
            "Name":"string",
            "Department":"string",
            "Salary":"double",
            "Performance_Score":"double",
            "Years_at_Company":"int"
        }

        actual = dict(df.dtypes)

        print("="*60)
        print("Datatype Validation")
        print("="*60)

        for c,t in expected.items():

            if actual.get(c)==t:

                print(f"{c} : OK ({t})")

            else:

                print(f"{c} : Expected {t} Found {actual.get(c)}")

    except Exception as e:

        print(e)
        raise


---

# Cell 7 - Remove Duplicate Records


def remove_duplicates(df):

    try:

        before = df.count()

        df = df.dropDuplicates()

        after = df.count()

        print("="*60)
        print("Duplicate Removal")
        print("="*60)

        print(f"Before : {before}")
        print(f"After  : {after}")
        print(f"Removed : {before-after}")

        return df

    except Exception as e:

        print(e)
        raise


---

# Cell 8 - Fill Null Values


def fill_null_values(df):

    try:

        print("="*60)
        print("Fill Null Values")
        print("="*60)

        df = df.fillna({

            "Name":"Unknown",

            "Department":"Not Assigned",

            "Salary":0,

            "Performance_Score":0.0,

            "Years_at_Company":0

        })

        return df

    except Exception as e:

        print(e)
        raise


---

# Cell 9 - Filter Salary


def filter_salary(df):

    try:

        print("="*60)
        print("Filter Salary > 30000")
        print("="*60)

        df = df.filter(col("Salary") > 30000)

        print(f"Remaining Records : {df.count()}")

        return df

    except Exception as e:

        print(e)
        raise


---

# Cell 10 - Create Database


try:

    spark.sql("""

    CREATE DATABASE IF NOT EXISTS employee_db

    """)

    print("Database Created.")

except Exception as e:

    print(e)


---

# Cell 11 - Write to Hive


def write_to_hive(df):

    try:

        table = "employee_db.employee_details"

        df.write \
          .format("delta") \
          .mode("overwrite") \
          .saveAsTable(table)

        print(f"Data Loaded into {table}")

    except Exception as e:

        print(e)
        raise


---

# Cell 12 - Verify Data


spark.sql("""

SELECT *
FROM employee_db.employee_details

""").show()


---

# Cell 13 - Verify Count


spark.sql("""

SELECT COUNT(*) Total_Employees

FROM employee_db.employee_details

""").show()


---

# Cell 14 - Main Function


def main():

    try:

        print("="*70)
        print("Azure Blob Storage to Hive ETL Started")
        print("="*70)

        file_path = "wasbs://input@snehalstorage12345.blob.core.windows.net/employees.csv"

        # Extract
        df = read_csv(file_path)

        # Transform
        validate_schema(df)

        validate_datatypes(df)

        df = remove_duplicates(df)

        df = fill_null_values(df)

        df = filter_salary(df)

        # Load
        write_to_hive(df)

        print("="*70)
        print("ETL Completed Successfully")
        print("="*70)

    except Exception as e:

        print("="*70)
        print("ETL Failed")
        print("="*70)

        print(e)

        raise


---

# Cell 15 - Execute ETL


main()
