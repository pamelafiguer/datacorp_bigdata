import os
from pyspark.sql import SparkSession
from pyspark.conf import SparkConf

# Configurar variables de entorno
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["JAVA_HOME"] = r"C:\Program Files\Java\jdk-17"  # Ajusta si es distinto

def create_spark_session(app_name="DataCorpAnalysis"):
    conf = SparkConf()
    conf.set("spark.app.name", app_name)
    conf.set("spark.master", "local[*]")
    conf.set("spark.sql.adaptive.enabled", "true")
    conf.set("spark.executor.memory", "4g")
    conf.set("spark.driver.memory", "2g")
    conf.set("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.2.1")
    conf.set("spark.sql.warehouse.dir", "file:///C:/tmp/spark-warehouse")

    # Opciones para Java 17
    extra_opts = (
        "--add-opens=java.base/java.lang=ALL-UNNAMED "
        "--add-opens=java.base/java.util=ALL-UNNAMED "
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
        "--add-opens=java.base/java.nio=ALL-UNNAMED "
        "--add-opens=java.base/sun.security.ssl=ALL-UNNAMED"
    )
    conf.set("spark.driver.extraJavaOptions", extra_opts)
    conf.set("spark.executor.extraJavaOptions", extra_opts)

    spark = SparkSession.builder.config(conf=conf).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

if __name__ == "__main__":
    spark = create_spark_session("TestSession")
    print("Spark configurado correctamente")
    print(f"Versión de Spark: {spark.version}")
    spark.stop()
