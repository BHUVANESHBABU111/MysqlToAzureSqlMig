# Databricks notebook source
dbutils.widgets.text("TableName"," ")
table_name = dbutils.widgets.get("TableName")
print("Source Table:",table_name)
        

# COMMAND ----------

jdbcHostname = "bhuvaneshmydatabase.database.windows.net"
jdbcPort = 1433
jdbcDatabase = "AZDOPAT1"
jdbcUsername = "ADF"
jdbcPassword = "Santhosh003@"
 
jdbcUrl = f"jdbc:sqlserver://{jdbcHostname}:{jdbcPort};database={jdbcDatabase}"
 
connectionProperties = {
    "user": jdbcUsername,
    "password": jdbcPassword,
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}

# COMMAND ----------

stage_table = "dbo."+table_name+"_stage"
print("Staget Table:", stage_table)

# COMMAND ----------

create_stage_sql = f"""
IF OBJECT_ID('{stage_table}', 'U') IS NULL
BEGIN
    SELECT TOP 0 *
    INTO {stage_table}
    FROM dbo.{table_name};
END
"""
 
connection = spark.sparkContext._gateway.jvm.java.sql.DriverManager.getConnection(
    jdbcUrl,
    jdbcUsername,
    jdbcPassword
)
 
statement = connection.createStatement()
 
statement.execute(create_stage_sql)
 
statement.close()
connection.close()
 
print("Stage table created")
 

# COMMAND ----------

pk_query = f"""
(
SELECT COLUMN_NAME
FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
WHERE OBJECTPROPERTY(
OBJECT_ID(CONSTRAINT_SCHEMA+'.'+CONSTRAINT_NAME),
'IsPrimaryKey')=1
AND TABLE_NAME='{table_name}'
) PK
"""
 
pk_df = spark.read.jdbc(
    url=jdbcUrl,
    table=pk_query,
    properties=connectionProperties
)
 
pk = pk_df.collect()[0][0]
 
print(pk)

# COMMAND ----------

column_query = f"""
(
SELECT COLUMN_NAME
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_NAME='{table_name}'
) C
"""
 
columns_df = spark.read.jdbc(
    url=jdbcUrl,
    table=column_query,
    properties=connectionProperties
)
 
columns = [r.COLUMN_NAME for r in columns_df.collect()]
 
print(columns)
 

# COMMAND ----------

update_columns = ",".join(
    [f"T.{c}=S.{c}" for c in columns if c != pk]
)
 
insert_columns = ",".join(columns)
 
insert_values = ",".join([f"S.{c}" for c in columns])
 
merge_sql = f"""
MERGE {table_name} AS T
USING {stage_table} AS S
ON T.{pk}=S.{pk}
 
WHEN MATCHED THEN
UPDATE SET
{update_columns}
 
WHEN NOT MATCHED THEN
INSERT ({insert_columns})
VALUES ({insert_values});
"""
 
print(merge_sql)

# COMMAND ----------

connection = (
    spark.sparkContext._gateway.jvm.java.sql.DriverManager.getConnection(
        jdbcUrl,
        jdbcUsername,
        jdbcPassword
    )
)
 
statement = connection.createStatement()
 
statement.execute(merge_sql)
 
statement.close()
connection.close()
 
print("Merge completed successfully")

# COMMAND ----------

connection = (
    spark.sparkContext._gateway.jvm.java.sql.DriverManager.getConnection(
        jdbcUrl,
        jdbcUsername,
        jdbcPassword
    )
)
 
statement = connection.createStatement()
 
statement.execute(f"TRUNCATE TABLE {stage_table}")
 
statement.close()
connection.close()
 
print("Stage table truncated successfully")