import subprocess
import time
import logging
import os
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataCorpPipelineWindows:
    def __init__(self):
        self.start_time = datetime.now()
        self.python_exe = "python"  # Usar python en lugar de python3
        
    def step_1_generate_data(self):
        """Paso 1: Generar dataset"""
        logger.info("🔄 PASO 1: Generando dataset...")
        
        try:
            result = subprocess.run([self.python_exe, "datacorp_dataset_generator.py"], 
                                  capture_output=True, text=True, cwd="scripts")
            if result.returncode == 0:
                logger.info("✅ Dataset generado exitosamente")
                return True
            else:
                logger.error(f"❌ Error generando dataset: {result.stderr}")
                return False
        except FileNotFoundError:
            logger.error("❌ Script datacorp_dataset_generator.py no encontrado")
            return False
        except Exception as e:
            logger.error(f"❌ Error ejecutando generador: {e}")
            return False
            
    def step_2_load_mongodb(self):
        """Paso 2: Cargar datos a MongoDB"""
        logger.info("🔄 PASO 2: Cargando datos a MongoDB...")
        
        try:
            # Buscar el archivo JSON más reciente
            data_dir = "data"
            if not os.path.exists(data_dir):
                logger.error("❌ Directorio 'data' no encontrado")
                return False
                
            json_files = [f for f in os.listdir(data_dir) if f.startswith("datacorp_dataset") and f.endswith(".json")]
            if not json_files:
                logger.error("❌ No se encontraron archivos de dataset")
                return False
                
            latest_file = max(json_files, key=lambda f: os.path.getctime(os.path.join(data_dir, f)))
            json_file_path = os.path.join(data_dir, latest_file)
            
            result = subprocess.run([self.python_exe, "load_data_mongodb.py"], 
                                  capture_output=True, text=True, cwd="scripts")
            if result.returncode == 0:
                logger.info("✅ Datos cargados a MongoDB exitosamente")
                return True
            else:
                logger.error(f"❌ Error cargando a MongoDB: {result.stderr}")
                return False
        except Exception as e:
            logger.error(f"❌ Error en carga MongoDB: {e}")
            return False
            
    def step_3_spark_analysis(self):
        """Paso 3: Análisis con Spark"""
        logger.info("🔄 PASO 3: Ejecutando análisis con Spark...")
        
        try:
            result = subprocess.run([self.python_exe, "spark_analysis.py"], 
                                  capture_output=True, text=True, cwd="scripts")
            if result.returncode == 0:
                logger.info("✅ Análisis con Spark completado")
                return True
            else:
                logger.error(f"❌ Error en análisis Spark: {result.stderr}")
                return False
        except Exception as e:
            logger.error(f"❌ Error ejecutando Spark: {e}")
            return False
            
    def step_4_generate_dashboard(self):
        """Paso 4: Generar dashboard web"""
        logger.info("🔄 PASO 4: Preparando dashboard...")
        
        try:
            # Verificar que Streamlit esté instalado
            result = subprocess.run([self.python_exe, "-c", "import streamlit"], 
                                  capture_output=True, text=True)
            if result.returncode == 0:
                logger.info("✅ Dashboard listo para lanzar")
                logger.info("💡 Para iniciar dashboard ejecutar: streamlit run scripts\\datacorp_dashboard.py")
                return True
            else:
                logger.error("❌ Streamlit no está instalado")
                return False
        except Exception as e:
            logger.error(f"❌ Error verificando dashboard: {e}")
            return False
            
    def run_complete_pipeline(self):
        """Ejecutar pipeline completo"""
        logger.info("🚀 Iniciando pipeline completo DataCorp en Windows...")
        
        steps = [
            ("Generar Dataset", self.step_1_generate_data),
            ("Cargar MongoDB", self.step_2_load_mongodb),
            ("Análisis Spark", self.step_3_spark_analysis),
            ("Dashboard", self.step_4_generate_dashboard)
        ]
        
        for step_name, step_func in steps:
            logger.info(f"\n{'='*50}")
            logger.info(f"Ejecutando: {step_name}")
            logger.info(f"{'='*50}")
            
            if not step_func():
                logger.error(f"❌ Pipeline falló en: {step_name}")
                return False
                
            time.sleep(2)  # Pausa entre pasos
            
        elapsed = datetime.now() - self.start_time
        logger.info(f"\n🎉 Pipeline completado exitosamente en {elapsed}")
        logger.info(f"\n📋 PRÓXIMOS PASOS:")
        logger.info(f"   1. Para ver dashboard: streamlit run scripts\\datacorp_dashboard.py")
        logger.info(f"   2. Para análisis jupyter: jupyter notebook notebooks\\")
        logger.info(f"   3. Resultados en: .\\results\\")
        return True

    def check_prerequisites(self):
        """Verificar prerrequisitos del sistema"""
        logger.info("🔍 Verificando prerrequisitos...")
        
        checks = []
        
        # Verificar Python
        try:
            result = subprocess.run([self.python_exe, "--version"], capture_output=True, text=True)
            if result.returncode == 0:
                checks.append(("✅ Python", result.stdout.strip()))
            else:
                checks.append(("❌ Python", "No encontrado"))
        except:
            checks.append(("❌ Python", "No encontrado"))
        
        # Verificar Java
        try:
            result = subprocess.run(["java", "-version"], capture_output=True, text=True)
            if result.returncode == 0:
                checks.append(("✅ Java", "Instalado"))
            else:
                checks.append(("❌ Java", "No encontrado"))
        except:
            checks.append(("❌ Java", "No encontrado"))
        
        # Verificar MongoDB
        try:
            result = subprocess.run(["mongosh", "--version"], capture_output=True, text=True)
            if result.returncode == 0:
                checks.append(("✅ MongoDB", "Instalado"))
            else:
                checks.append(("❌ MongoDB", "No encontrado"))
        except:
            checks.append(("❌ MongoDB", "No encontrado"))
        
        # Verificar paquetes Python
        packages = ["pandas", "pymongo", "pyspark", "streamlit", "plotly"]
        for package in packages:
            try:
                result = subprocess.run([self.python_exe, "-c", f"import {package}"], 
                                      capture_output=True, text=True)
                if result.returncode == 0:
                    checks.append((f"✅ {package}", "Instalado"))
                else:
                    checks.append((f"❌ {package}", "No encontrado"))
            except:
                checks.append((f"❌ {package}", "No encontrado"))
        
        logger.info("\n📋 ESTADO DE PRERREQUISITOS:")
        for check, status in checks:
            logger.info(f"   {check}: {status}")
        
        return all("✅" in check for check, _ in checks)

if __name__ == "__main__":
    pipeline = DataCorpPipelineWindows()
    
    # Verificar prerrequisitos primero
    if pipeline.check_prerequisites():
        logger.info("\n✅ Todos los prerrequisitos están cumplidos")
        pipeline.run_complete_pipeline()
    else:
        logger.error("\n❌ Faltan prerrequisitos. Por favor instalar componentes faltantes.")
        logger.info("\n💡 GUÍA DE INSTALACIÓN:")
        logger.info("   1. Python: https://python.org/downloads/")
        logger.info("   2. Java: https://adoptium.net/")
        logger.info("   3. MongoDB: https://www.mongodb.com/try/download/community")
        logger.info("   4. Paquetes: pip install pandas pymongo pyspark streamlit plotly")

    print("Pipeline ejecutado correctamente")
    