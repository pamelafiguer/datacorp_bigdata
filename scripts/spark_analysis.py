# scripts\spark_analysis.py
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from datetime import datetime

# Configurar Hadoop para Windows
os.environ["HADOOP_HOME"] = "C:\\hadoop"

class DataCorpSparkAnalyzer:
    def __init__(self):
        self.spark = self.create_spark_session()
        
    def create_spark_session(self):
        return SparkSession.builder \
            .appName("DataCorpAnalysis") \
            .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:3.0.1") \
            .config("spark.sql.warehouse.dir", "file:///C:/tmp/spark-warehouse") \
            .config("spark.driver.extraJavaOptions", "-Djava.security.manager=default") \
            .getOrCreate()
    
    def load_data_from_mongodb(self):
        """Cargar datos desde MongoDB usando Spark"""
        
        try:
            # Cargar colecciones
            self.transactions_df = self.spark.read \
                .format("mongo") \
                .option("uri", "mongodb://localhost:27017/datacorp_db.transactions") \
                .load()
                
            self.social_media_df = self.spark.read \
                .format("mongo") \
                .option("uri", "mongodb://localhost:27017/datacorp_db.social_media") \
                .load()
                
            self.iot_sensors_df = self.spark.read \
                .format("mongo") \
                .option("uri", "mongodb://localhost:27017/datacorp_db.iot_sensors") \
                .load()
                
            self.customers_df = self.spark.read \
                .format("mongo") \
                .option("uri", "mongodb://localhost:27017/datacorp_db.customer_profiles") \
                .load()
                
            print("✅ Datos cargados desde MongoDB")
            return True
        except Exception as e:
            print(f"❌ Error cargando desde MongoDB: {e}")
            return False
            
    def load_data_from_files(self, json_file_path):
        """Cargar datos desde archivos JSON"""
        
        try:
            # Verificar que el archivo existe
            if not os.path.exists(json_file_path):
                print(f"❌ Archivo no encontrado: {json_file_path}")
                return False
            
            # Cargar JSON completo
            full_df = self.spark.read.json(json_file_path)
            
            # Separar por tipo de registro
            self.transactions_df = full_df.filter(col("record_type") == "transaction")
            self.social_media_df = full_df.filter(col("record_type") == "social_media") 
            self.iot_sensors_df = full_df.filter(col("record_type") == "iot_sensor")
            self.customers_df = full_df.filter(col("record_type") == "customer_profile")
            
            print("✅ Datos cargados desde archivos")
            return True
        except Exception as e:
            print(f"❌ Error cargando archivos: {e}")
            return False
        
    def analyze_sales_trends(self):
        """Análisis de tendencias de ventas"""
        print("📈 Analizando tendencias de ventas...")
        
        try:
            # Ventas por categoría
            sales_by_category = self.transactions_df \
                .groupBy("category") \
                .agg(
                    sum("total_amount").alias("total_sales"),
                    count("transaction_id").alias("transaction_count"),
                    avg("total_amount").alias("avg_order_value")
                ) \
                .orderBy(desc("total_sales"))
                
            print("🏆 Top 5 Categorías por Ventas:")
            sales_by_category.show(5, truncate=False)
            
            # Tendencias temporales
            sales_by_month = self.transactions_df \
                .withColumn("year_month", date_format(col("timestamp"), "yyyy-MM")) \
                .groupBy("year_month") \
                .agg(
                    sum("total_amount").alias("monthly_sales"),
                    count("transaction_id").alias("monthly_transactions")
                ) \
                .orderBy("year_month")
                
            print("\n📅 Tendencias Mensuales:")
            sales_by_month.show(10, truncate=False)
            
            # Análisis por ciudad
            sales_by_city = self.transactions_df \
                .groupBy("city") \
                .agg(
                    sum("total_amount").alias("total_sales"),
                    count("transaction_id").alias("transaction_count")
                ) \
                .orderBy(desc("total_sales"))
                
            print("\n🌍 Ventas por Ciudad:")
            sales_by_city.show(10, truncate=False)
            
            return {
                "sales_by_category": sales_by_category,
                "sales_by_month": sales_by_month,
                "sales_by_city": sales_by_city
            }
        except Exception as e:
            print(f"❌ Error en análisis de ventas: {e}")
            return {}
        
    def analyze_customer_behavior(self):
        """Análisis de comportamiento de clientes"""
        print("👥 Analizando comportamiento de clientes...")
        
        try:
            # Segmentación por valor
            customer_segments = self.customers_df \
                .groupBy("income_bracket", "loyalty_tier") \
                .agg(
                    count("customer_id").alias("customer_count"),
                    avg("total_spent").alias("avg_spending"),
                    avg("churn_risk_score").alias("avg_churn_risk")
                ) \
                .orderBy("income_bracket", "loyalty_tier")
                
            print("💎 Segmentación de Clientes:")
            customer_segments.show(truncate=False)
            
            # Análisis de retención
            retention_analysis = self.customers_df \
                .groupBy("loyalty_tier") \
                .agg(
                    count("customer_id").alias("total_customers"),
                    avg("last_purchase_days_ago").alias("avg_days_since_purchase"),
                    avg("churn_risk_score").alias("avg_churn_risk"),
                    sum("lifetime_value").alias("total_ltv")
                )
                
            print("\n🔄 Análisis de Retención:")
            retention_analysis.show(truncate=False)
            
            return {
                "customer_segments": customer_segments,
                "retention_analysis": retention_analysis
            }
        except Exception as e:
            print(f"❌ Error en análisis de clientes: {e}")
            return {}
        
    def analyze_social_sentiment(self):
        """Análisis de sentimientos en redes sociales"""
        print("📱 Analizando sentimientos en redes sociales...")
        
        try:
            # Distribución de sentimientos por plataforma
            sentiment_by_platform = self.social_media_df \
                .groupBy("platform", "sentiment") \
                .agg(
                    count("post_id").alias("post_count"),
                    avg("engagement_score").alias("avg_engagement")
                ) \
                .orderBy("platform", "sentiment")
                
            print("😊 Sentimientos por Plataforma:")
            sentiment_by_platform.show(20, truncate=False)
            
            # Posts virales (alto engagement)
            viral_posts = self.social_media_df \
                .filter(col("engagement_score") > 80) \
                .groupBy("platform") \
                .agg(
                    count("post_id").alias("viral_posts"),
                    avg("reach_estimate").alias("avg_reach")
                ) \
                .orderBy(desc("viral_posts"))
                
            print("\n🚀 Posts Virales por Plataforma:")
            viral_posts.show(truncate=False)
            
            return {
                "sentiment_by_platform": sentiment_by_platform,
                "viral_posts": viral_posts
            }
        except Exception as e:
            print(f"❌ Error en análisis social: {e}")
            return {}
        
    def analyze_iot_patterns(self):
        """Análisis de patrones IoT"""
        print("🌐 Analizando patrones de sensores IoT...")
        
        try:
            # Patrones de tráfico por zona
            traffic_by_zone = self.iot_sensors_df \
                .groupBy("zone", "city") \
                .agg(
                    avg("foot_traffic").alias("avg_foot_traffic"),
                    avg("dwell_time_minutes").alias("avg_dwell_time"),
                    avg("temperature").alias("avg_temperature")
                ) \
                .orderBy(desc("avg_foot_traffic"))
                
            print("🚶 Tráfico Promedio por Zona:")
            traffic_by_zone.show(20, truncate=False)
            
            # Análisis de ocupación por horario
            hourly_patterns = self.iot_sensors_df \
                .withColumn("hour", hour(col("timestamp"))) \
                .groupBy("hour") \
                .agg(
                    avg("foot_traffic").alias("avg_foot_traffic"),
                    count("sensor_id").alias("sensor_readings")
                ) \
                .orderBy("hour")
                
            print("\n⏰ Patrones Horarios:")
            hourly_patterns.show(24, truncate=False)
            
            return {
                "traffic_by_zone": traffic_by_zone,
                "hourly_patterns": hourly_patterns
            }
        except Exception as e:
            print(f"❌ Error en análisis IoT: {e}")
            return {}
        
    def advanced_analytics(self):
        """Análisis avanzados con machine learning"""
        print("🤖 Ejecutando análisis avanzados...")
        
        try:
            from pyspark.ml.feature import VectorAssembler
            from pyspark.ml.clustering import KMeans
            from pyspark.ml.regression import LinearRegression
            
            # Customer Clustering
            customer_features = ["age", "total_spent", "total_purchases", "churn_risk_score"]
            
            assembler = VectorAssembler(
                inputCols=customer_features,
                outputCol="features"
            )
            
            customers_vector = assembler.transform(
                self.customers_df.select(*customer_features).na.drop()
            )
            
            # K-Means clustering
            kmeans = KMeans(k=4, seed=42)
            model = kmeans.fit(customers_vector)
            predictions = model.transform(customers_vector)
            
            cluster_summary = predictions \
                .groupBy("prediction") \
                .agg(
                    count("*").alias("cluster_size"),
                    avg("age").alias("avg_age"),
                    avg("total_spent").alias("avg_spending")
                )
                
            print("🎯 Clustering de Clientes:")
            cluster_summary.show()
            
            return {"customer_clusters": cluster_summary}
        except Exception as e:
            print(f"❌ Error en análisis avanzado: {e}")
            return {}
        
    def generate_insights_report(self):
        """Generar reporte completo de insights"""
        print("📋 Generando reporte de insights...")
        
        try:
            # Ejecutar todos los análisis
            sales_results = self.analyze_sales_trends()
            customer_results = self.analyze_customer_behavior()
            social_results = self.analyze_social_sentiment()
            iot_results = self.analyze_iot_patterns()
            ml_results = self.advanced_analytics()
            
            # Guardar resultados
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            
            # Crear directorio de resultados si no existe
            results_dir = "results"
            if not os.path.exists(results_dir):
                os.makedirs(results_dir)
            
            # Convertir a Pandas para visualizaciones (si hay datos)
            if sales_results and "sales_by_category" in sales_results:
                sales_by_category_pd = sales_results["sales_by_category"].toPandas()
                
                # Crear visualizaciones
                plt.figure(figsize=(12, 8))
                
                plt.subplot(2, 2, 1)
                plt.bar(sales_by_category_pd["category"], sales_by_category_pd["total_sales"])
                plt.title("Ventas por Categoría")
                plt.xticks(rotation=45)
                
                if social_results and "sentiment_by_platform" in social_results:
                    plt.subplot(2, 2, 2)
                    sentiment_data = social_results["sentiment_by_platform"].toPandas()
                    if not sentiment_data.empty:
                        sentiment_pivot = sentiment_data.pivot_table(
                            index="platform", 
                            columns="sentiment", 
                            values="post_count",
                            fill_value=0
                        )
                        sentiment_pivot.plot(kind="bar", stacked=True, ax=plt.gca())
                        plt.title("Sentimientos por Plataforma")
                
                plt.tight_layout()
                plt.savefig(f"{results_dir}\\datacorp_insights_{timestamp}.png", dpi=300, bbox_inches='tight')
                plt.close()
                
                print(f"✅ Reporte guardado: {results_dir}\\datacorp_insights_{timestamp}.png")
            
            return {
                "sales": sales_results,
                "customers": customer_results,
                "social": social_results,
                "iot": iot_results,
                "ml": ml_results
            }
        except Exception as e:
            print(f"❌ Error generando reporte: {e}")
            return {}

if __name__ == "__main__":
    analyzer = DataCorpSparkAnalyzer()
    
    # Buscar archivo de datos más reciente
    data_dir = "data"
    if os.path.exists(data_dir):
        json_files = [f for f in os.listdir(data_dir) if f.startswith("datacorp_dataset") and f.endswith(".json")]
        if json_files:
            latest_file = max(json_files, key=lambda f: os.path.getctime(os.path.join(data_dir, f)))
            file_path = os.path.join(data_dir, latest_file)
            
            print(f"📁 Usando archivo: {file_path}")
            
            # Cargar datos
            if analyzer.load_data_from_files(file_path):
                # Generar reporte completo
                results = analyzer.generate_insights_report()
                print("🎉 Análisis completado exitosamente!")
            else:
                print("❌ Error cargando datos")
        else:
            print("❌ No se encontraron archivos de dataset en la carpeta 'data'")
    else:
        print("❌ Directorio 'data' no encontrado")
    
    # Cerrar Spark
    analyzer.spark.stop()