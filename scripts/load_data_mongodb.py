# scripts\load_data_mongodb.py
import json
import pandas as pd
from pymongo import MongoClient
from datetime import datetime
import logging
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataCorpMongoLoader:
    def __init__(self, connection_string="mongodb://localhost:27017/"):
        self.client = MongoClient(connection_string)
        self.db = self.client['datacorp_db']
        
    def load_json_dataset(self, json_file_path):
        """Cargar dataset JSON a MongoDB"""
        logger.info(f"Cargando dataset desde: {json_file_path}")

        if not os.path.exists(json_file_path):
            logger.error(f"Archivo no encontrado: {json_file_path}")
            return {}

        with open(json_file_path, 'r', encoding='utf-8') as f:
            dataset = json.load(f)

    # Detectar colección según nombre del archivo
        file_name = os.path.basename(json_file_path).lower()
        if "transacciones" in file_name:
                collection_name = "transactions"
        elif "redes_sociales" in file_name:
                collection_name = "social_media"
        elif "sensores_iot" in file_name:
                collection_name = "iot_sensors"
        elif "perfiles_clientes" in file_name:
                collection_name = "customer_profiles"
        else:
                logger.warning(f"No se reconoce el tipo de archivo: {file_name}")
                return {}

    # Procesar fechas según el tipo de colección
        if collection_name in ["transactions", "social_media", "iot_sensors"]:
            for record in dataset:
                if 'timestamp' in record:
                    record['timestamp'] = datetime.fromisoformat(record['timestamp'].replace('Z', '+00:00'))
        elif collection_name == "customer_profiles":
            for record in dataset:
                if 'registration_date' in record:
                    record['registration_date'] = datetime.fromisoformat(record['registration_date'])

    # Insertar datos en la colección
        logger.info(f"Insertando {len(dataset)} registros en {collection_name}")
        result = self.db[collection_name].insert_many(dataset)
        logger.info(f"✅ {collection_name}: {len(result.inserted_ids)} registros insertados")

        return {collection_name: len(result.inserted_ids)}

    
    def create_aggregation_views(self):
        """Crear vistas agregadas para análisis rápido"""
        
        # Vista de ventas por categoría y ciudad
        sales_by_category_pipeline = [
            {
                "$group": {
                    "_id": {
                        "category": "$category",
                        "city": "$city"
                    },
                    "total_sales": {"$sum": "$total_amount"},
                    "total_quantity": {"$sum": "$quantity"},
                    "avg_order_value": {"$avg": "$total_amount"},
                    "transaction_count": {"$sum": 1}
                }
            },
            {
                "$project": {
                    "category": "$_id.category",
                    "city": "$_id.city", 
                    "total_sales": {"$round": ["$total_sales", 2]},
                    "total_quantity": 1,
                    "avg_order_value": {"$round": ["$avg_order_value", 2]},
                    "transaction_count": 1,
                    "_id": 0
                }
            }
        ]
        
        # Vista de sentimientos por plataforma
        sentiment_pipeline = [
            {
                "$group": {
                    "_id": {
                        "platform": "$platform",
                        "sentiment": "$sentiment"
                    },
                    "count": {"$sum": 1},
                    "avg_engagement": {"$avg": "$engagement_score"}
                }
            }
        ]
        
        logger.info("Creando vistas agregadas...")
        
        # Ejecutar pipelines y guardar resultados
        sales_results = list(self.db.transactions.aggregate(sales_by_category_pipeline))
        sentiment_results = list(self.db.social_media.aggregate(sentiment_pipeline))
        
        # Guardar en colecciones de resultados
        if sales_results:
            self.db.sales_summary.drop()
            self.db.sales_summary.insert_many(sales_results)
            
        if sentiment_results:
            self.db.sentiment_summary.drop()
            self.db.sentiment_summary.insert_many(sentiment_results)
            
        logger.info("✅ Vistas agregadas creadas")

if __name__ == "__main__":
    loader = DataCorpMongoLoader()
    
    # Buscar todos los JSON dentro de data/*/*.json
    json_files = []
    for root, dirs, files in os.walk("data"):
        for file in files:
            if file.endswith(".json"):
                json_files.append(os.path.join(root, file))

    if not json_files:
        print("❌ No se encontraron archivos JSON en la carpeta 'data'")
        exit(1)

    print(f"📁 Se encontraron {len(json_files)} archivos JSON")

    total_results = {}
    for file_path in json_files:
        print(f"📂 Cargando archivo: {file_path}")
        results = loader.load_json_dataset(file_path)

        # Acumular resultados por colección
        for collection, count in results.items():
            total_results[collection] = total_results.get(collection, 0) + count

    print("\n📊 Resumen total de carga:")
    for collection, count in total_results.items():
        print(f"  {collection}: {count:,} registros")

    # Crear vistas agregadas
    loader.create_aggregation_views()

    print("✅ Carga de datos completada")