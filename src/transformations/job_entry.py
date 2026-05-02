from my_transformations.logic import transform

df = spark.read.table("input_table")
df2 = transform(df)

df2.write.saveAsTable("output_table")