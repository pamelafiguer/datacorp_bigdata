# scripts\real_time_monitor.py
import time
import random
from datetime import datetime, timedelta
import json
import os
import logging
from pymongo import MongoClient
import pandas as pd

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class RealTimeDataSimulatorWindows:
    def __init__(self):
        try:
            self.client = MongoClient("mongodb://localhost:27017/")
            self.db = self.client['datacorp_db']
            # Probar conexión
            self.client.admin.command('ping')
            self.is_running = False
            logger.info("Conectado a MongoDB")
        except Exception as e:
            logger.error(f" Error conectando a MongoDB: {e}")
            self.client = None
            self.db = None
        
    def generate_real_time_transaction(self):
        """Generar transacción en tiempo real"""
        categories = ['electronics', 'fashion', 'home', 'beauty', 'sports', 'books']
        cities = ['Lima', 'Arequipa', 'Trujillo', 'Cusco', 'Chiclayo', 'Piura', 'Iquitos', 'Huancayo']
        
        return {
            'transaction_id': f"RT_TXN_{random.randint(100000, 999999)}",
            'customer_id': f"CUST_{random.randint(1000, 9999)}",
            'product_id': f"PROD_{random.randint(100, 999)}",
            'category': random.choice(categories),
            'total_amount': round(random.uniform(20, 800), 2),
            'quantity': random.randint(1, 5),
            'timestamp': datetime.now(),
            'city': random.choice(cities),
            'store_type': random.choice(['online', 'physical']),
            'payment_method': random.choice(['credit_card', 'debit_card', 'cash', 'digital_wallet']),
            'record_type': 'transaction'
        }
        
    def generate_real_time_social(self):
        """Generar post de red social en tiempo real"""
        platforms = ['Instagram', 'Facebook', 'Twitter', 'TikTok', 'LinkedIn']
        sentiments = ['positive', 'neutral', 'negative']
        
        return {
            'post_id': f"RT_POST_{random.randint(100000, 999999)}",
            'platform': random.choice(platforms),
            'sentiment': random.choice(sentiments),
            'engagement_score': round(random.uniform(0, 100), 2),
            'timestamp': datetime.now(),
            'reach_estimate': random.randint(100, 50000),
            'likes_count': random.randint(0, 1000),
            'shares_count': random.randint(0, 100),
            'record_type': 'social_media'
        }
        
    def generate_real_time_iot(self):
        """Generar datos de sensor IoT en tiempo real"""
        zones = ['entrance', 'electronics', 'fashion', 'food_court', 'parking']
        cities = ['Lima', 'Arequipa', 'Trujillo', 'Cusco']
        
        return {
            'sensor_id': f"IOT_{random.randint(1000, 9999)}",
            'store_id': f"STORE_{random.randint(100, 999)}",
            'zone': random.choice(zones),
            'city': random.choice(cities),
            'foot_traffic': random.randint(0, 200),
            'temperature': round(random.uniform(18, 28), 1),
            'humidity': round(random.uniform(40, 80), 1),
            'dwell_time_minutes': round(random.uniform(5, 45), 1),
            'timestamp': datetime.now(),
            'record_type': 'iot_sensor'
        }
        
    def save_to_json_backup(self, data, data_type):
        """Guardar datos en JSON como respaldo"""
        try:
            backup_dir = "data\\real_time_backup"
            if not os.path.exists(backup_dir):
                os.makedirs(backup_dir)
            
            filename = f"{backup_dir}\\rt_{data_type}_{datetime.now().strftime('%Y%m%d_%H')}.json"
            
            # Leer datos existentes o crear lista vacía
            if os.path.exists(filename):
                with open(filename, 'r', encoding='utf-8') as f:
                    existing_data = json.load(f)
            else:
                existing_data = []
            
            # Agregar nuevos datos
            existing_data.append(data)
            
            # Guardar actualizado
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(existing_data, f, default=str, indent=2, ensure_ascii=False)
                
        except Exception as e:
            logger.error(f"Error guardando backup: {e}")
        
    def start_simulation(self, duration_minutes=60):
        """Iniciar simulación en tiempo real"""
        logger.info(f"🚀 Iniciando simulación en tiempo real por {duration_minutes} minutos...")
        logger.info("⏹️ Presiona Ctrl+C para detener la simulación")
        
        start_time = datetime.now()
        self.is_running = True
        transaction_count = 0
        social_count = 0
        iot_count = 0
        
        try:
            while self.is_running and (datetime.now() - start_time).seconds < duration_minutes * 60:
                # Generar eventos aleatorios
                if random.random() > 0.2:  # 80% probabilidad de transacción
                    transaction = self.generate_real_time_transaction()
                    
                    if self.db is not None:
                        try:
                            self.db.real_time_transactions.insert_one(transaction)
                        except Exception as e:
                            logger.error(f"Error insertando transacción: {e}")
                    
                    self.save_to_json_backup(transaction, "transactions")
                    transaction_count += 1
                    logger.info(f"💳 Transacción #{transaction_count}: ${transaction['total_amount']} en {transaction['city']}")
                    
                if random.random() > 0.4:  # 60% probabilidad de post social
                    social_post = self.generate_real_time_social()
                    
                    if self.db is not None:
                        try:
                            self.db.real_time_social.insert_one(social_post)
                        except Exception as e:
                            logger.error(f"Error insertando post social: {e}")
                    
                    self.save_to_json_backup(social_post, "social")
                    social_count += 1
                    logger.info(f"📱 Post #{social_count} {social_post['platform']}: {social_post['sentiment']} (engagement: {social_post['engagement_score']:.1f})")
                    
                if random.random() > 0.6:  # 40% probabilidad de sensor IoT
                    iot_data = self.generate_real_time_iot()
                    
                    if self.db is not None:
                        try:
                            self.db.real_time_iot.insert_one(iot_data)
                        except Exception as e:
                            logger.error(f"Error insertando datos IoT: {e}")
                    
                    self.save_to_json_backup(iot_data, "iot")
                    iot_count += 1
                    logger.info(f"🌐 IoT #{iot_count} Zona {iot_data['zone']}: {iot_data['foot_traffic']} personas")
                
                # Mostrar estadísticas cada 10 eventos
                total_events = transaction_count + social_count + iot_count
                if total_events % 10 == 0 and total_events > 0:
                    elapsed = datetime.now() - start_time
                    events_per_minute = total_events / (elapsed.seconds / 60) if elapsed.seconds > 0 else 0
                    logger.info(f"📊 Estadísticas: {total_events} eventos en {elapsed} ({events_per_minute:.1f} eventos/min)")
                
                # Esperar entre eventos
                time.sleep(random.uniform(0.5, 3.0))
                
        except KeyboardInterrupt:
            logger.info("\n⏹️ Simulación detenida por el usuario")
        except Exception as e:
            logger.error(f"❌ Error en simulación: {e}")
        finally:
            self.is_running = False
            elapsed = datetime.now() - start_time
            logger.info(f"✅ Simulación completada en {elapsed}")
            logger.info(f"📈 Total eventos generados:")
            logger.info(f"   💳 Transacciones: {transaction_count}")
            logger.info(f"   📱 Posts Sociales: {social_count}")
            logger.info(f"   🌐 Eventos IoT: {iot_count}")
            logger.info(f"   📊 Total: {transaction_count + social_count + iot_count}")
        
    def get_real_time_stats(self):
        """Obtener estadísticas en tiempo real"""
        if not self.db:
            logger.error("❌ No hay conexión a MongoDB")
            return {}
            
        try:
            now = datetime.now()
            last_hour = now - timedelta(hours=1)
            
            # Estadísticas de la última hora
            stats = {}
            
            # Transacciones
            recent_transactions = list(self.db.real_time_transactions.find({
                'timestamp': {'$gte': last_hour}
            }))
            stats['transactions_last_hour'] = len(recent_transactions)
            stats['revenue_last_hour'] = sum(t.get('total_amount', 0) for t in recent_transactions)
            
            # Posts sociales
            recent_social = list(self.db.real_time_social.find({
                'timestamp': {'$gte': last_hour}
            }))
            stats['social_posts_last_hour'] = len(recent_social)
            stats['avg_engagement_last_hour'] = (
                sum(p.get('engagement_score', 0) for p in recent_social) / len(recent_social) 
                if recent_social else 0
            )
            
            # Datos IoT
            recent_iot = list(self.db.real_time_iot.find({
                'timestamp': {'$gte': last_hour}
            }))
            stats['iot_events_last_hour'] = len(recent_iot)
            stats['avg_foot_traffic_last_hour'] = (
                sum(i.get('foot_traffic', 0) for i in recent_iot) / len(recent_iot)
                if recent_iot else 0
            )
            
            return stats
        except Exception as e:
            logger.error(f"Error obteniendo estadísticas: {e}")
            return {}
    
    def generate_summary_report(self):
        """Generar reporte resumen"""
        logger.info("📋 Generando reporte de simulación...")
        
        try:
            stats = self.get_real_time_stats()
            
            if stats:
                logger.info("📊 REPORTE DE SIMULACIÓN EN TIEMPO REAL")
                logger.info("="*50)
                logger.info(f"💳 Transacciones última hora: {stats.get('transactions_last_hour', 0)}")
                logger.info(f"💰 Ingresos última hora: ${stats.get('revenue_last_hour', 0):,.2f}")
                logger.info(f"📱 Posts sociales última hora: {stats.get('social_posts_last_hour', 0)}")
                logger.info(f"😊 Engagement promedio: {stats.get('avg_engagement_last_hour', 0):.2f}")
                logger.info(f"🌐 Eventos IoT última hora: {stats.get('iot_events_last_hour', 0)}")
                logger.info(f"🚶 Tráfico promedio: {stats.get('avg_foot_traffic_last_hour', 0):.1f}")
                logger.info("="*50)
            else:
                logger.warning("⚠️ No se pudieron obtener estadísticas")
                
        except Exception as e:
            logger.error(f"Error generando reporte: {e}")

def main():
    simulator = RealTimeDataSimulatorWindows()
    
    print(" DataCorp Real-Time Simulator (Windows)")
    print("="*50)
    print("Opciones:")
    print("1. Simulación rápida (5 minutos)")
    print("2. Simulación media (30 minutos)")
    print("3. Simulación larga (60 minutos)")
    print("4. Simulación personalizada")
    print("5. Ver estadísticas actuales")
    print("6. Salir")
    
    try:
        choice = input("\nSelecciona una opción (1-6): ").strip()
        
        if choice == '1':
            simulator.start_simulation(duration_minutes=5)
        elif choice == '2':
            simulator.start_simulation(duration_minutes=30)
        elif choice == '3':
            simulator.start_simulation(duration_minutes=60)
        elif choice == '4':
            try:
                duration = int(input("Ingresa duración en minutos: "))
                simulator.start_simulation(duration_minutes=duration)
            except ValueError:
                print("❌ Duración inválida")
        elif choice == '5':
            stats = simulator.get_real_time_stats()
            if stats:
                print("\n📊 ESTADÍSTICAS ACTUALES:")
                for key, value in stats.items():
                    print(f"  {key}: {value}")
            else:
                print("❌ No se pudieron obtener estadísticas")
        elif choice == '6':
            print("👋 ¡Hasta luego!")
        else:
            print("❌ Opción inválida")
            
    except KeyboardInterrupt:
        print("\n⏹️ Programa interrumpido por el usuario")
    except Exception as e:
        print(f"❌ Error: {e}")
    finally:
        if simulator.client:
            simulator.client.close()

if __name__ == "__main__":
    main()