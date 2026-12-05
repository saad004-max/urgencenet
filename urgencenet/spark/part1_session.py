from common import get_spark
spark = get_spark("urgencenet-part1")
sc = spark.sparkContext
print("Spark version      :", spark.version)
print("Master             :", sc.master)
print("appName            :", sc.appName)
print("defaultParallelism :", sc.defaultParallelism)
spark.stop()
