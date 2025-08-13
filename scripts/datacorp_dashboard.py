import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from pymongo import MongoClient
import numpy as np
import os
from datetime import datetime

st.set_page_config(
    page_title="DataCorp Big Data Dashboard",
    page_icon="📊",
    layout="wide"
)

class DataCorpDashboardWindows:
    def __init__(self):
        try:
            self.client = MongoClient("mongodb://localhost:27017/")
            self.db = self.client['datacorp_db']
            # Probar conexión
            self.client.admin.command('ping')
            self.mongodb_connected = True
        except Exception as e:
            st.error(f"❌ Error conectando a MongoDB: {e}")
            self.mongodb_connected = False
        
    @st.cache_data
    def load_data_from_mongodb(_self):
        """Cargar datos desde MongoDB"""
        if not _self.mongodb_connected:
            return None
            
        try:
            transactions = list(_self.db.transactions.find())
            social_media = list(_self.db.social_media.find())
            iot_sensors = list(_self.db.iot_sensors.find())
            customers = list(_self.db.customer_profiles.find())
            
            return {
                'transactions': pd.DataFrame(transactions),
                'social_media': pd.DataFrame(social_media),
                'iot_sensors': pd.DataFrame(iot_sensors),
                'customers': pd.DataFrame(customers)
            }
        except Exception as e:
            st.error(f"Error cargando datos de MongoDB: {e}")
            return None
    
    @st.cache_data
    def load_data_from_files(_self):
        """Cargar datos desde archivos JSON como alternativa"""
        try:
            data_dir = "..\\data"  
            if not os.path.exists(data_dir):
                data_dir = "data"
            
            if not os.path.exists(data_dir):
                return None
                
            json_files = [f for f in os.listdir(data_dir) if f.startswith("datacorp_dataset") and f.endswith(".json")]
            if not json_files:
                return None
                
            latest_file = max(json_files, key=lambda f: os.path.getctime(os.path.join(data_dir, f)))
            file_path = os.path.join(data_dir, latest_file)
            
            # Cargar JSON
            import json
            with open(file_path, 'r', encoding='utf-8') as f:
                dataset = json.load(f)
            
            # Separar por tipo usando el campo correcto
            transactions = [d for d in dataset if d.get('tipo_registro') == 'transacción']
            social_media = [d for d in dataset if d.get('tipo_registro') == 'redes_sociales']
            iot_sensors = [d for d in dataset if d.get('tipo_registro') == 'sensor_iot']
            customers = [d for d in dataset if d.get('tipo_registro') == 'perfil_cliente']
            
            return {
                'transactions': pd.DataFrame(transactions),
                'social_media': pd.DataFrame(social_media),
                'iot_sensors': pd.DataFrame(iot_sensors),
                'customers': pd.DataFrame(customers)
            }
        except Exception as e:
            st.error(f"Error cargando datos desde archivos: {e}")
            return None
        
    def create_kpi_cards(self, data):
        """Crear tarjetas KPI"""
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            if not data['transactions'].empty and 'monto_total' in data['transactions'].columns:
                total_revenue = data['transactions']['monto_total'].sum()
                st.metric("💰 Ingresos Totales", f"${total_revenue:,.2f}")
            else:
                st.metric("💰 Ingresos Totales", "Sin datos")
            
        with col2:
            total_customers = len(data['customers'])
            st.metric("👥 Total Clientes", f"{total_customers:,}")
            
        with col3:
            if not data['social_media'].empty and 'sentimiento' in data['social_media'].columns:
                positive_sentiment = len(data['social_media'][data['social_media']['sentimiento'] == 'positivo'])
                sentiment_rate = (positive_sentiment / len(data['social_media'])) * 100 if len(data['social_media']) > 0 else 0
                st.metric("😊 Sentimiento Positivo", f"{sentiment_rate:.1f}%")
            else:
                st.metric("😊 Sentimiento Positivo", "Sin datos")
            
        with col4:
            if not data['iot_sensors'].empty and 'personas_detectadas' in data['iot_sensors'].columns:
                avg_foot_traffic = data['iot_sensors']['personas_detectadas'].mean()
                st.metric("🚶 Tráfico Promedio", f"{avg_foot_traffic:.0f}")
            else:
                st.metric("🚶 Tráfico Promedio", "Sin datos")
            
    def create_sales_analysis(self, data):
        """Crear análisis de ventas"""
        st.header("📈 Análisis de Ventas")
        
        if data['transactions'].empty:
            st.warning("No hay datos de transacciones disponibles")
            return
        
        col1, col2 = st.columns(2)
        
        with col1:
            # Ventas por categoría
            if 'categoría' in data['transactions'].columns and 'monto_total' in data['transactions'].columns:
                sales_by_category = data['transactions'].groupby('categoría')['monto_total'].sum().reset_index()
                fig = px.bar(sales_by_category, x='categoría', y='monto_total', 
                            title="Ventas por Categoría",
                            color='monto_total',
                            color_continuous_scale='viridis')
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Faltan campos necesarios para el análisis por categoría")
            
        with col2:
            # Ventas por ciudad
            if 'ciudad' in data['transactions'].columns and 'monto_total' in data['transactions'].columns:
                sales_by_city = data['transactions'].groupby('ciudad')['monto_total'].sum().reset_index()
                fig = px.pie(sales_by_city, values='monto_total', names='ciudad', 
                            title="Distribución de Ventas por Ciudad")
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Faltan campos necesarios para el análisis por ciudad")
            
        # Tendencias temporales
        try:
            if 'fecha' in data['transactions'].columns:
                data['transactions']['fecha'] = pd.to_datetime(data['transactions']['fecha'])
                data['transactions']['date'] = data['transactions']['fecha'].dt.date
                daily_sales = data['transactions'].groupby('date')['monto_total'].sum().reset_index()
                fig = px.line(daily_sales, x='date', y='monto_total', 
                            title="Tendencia de Ventas Diarias",
                            markers=True)
                fig.update_layout(xaxis_title="Fecha", yaxis_title="Ventas ($)")
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Campo 'fecha' no encontrado para análisis temporal")
        except Exception as e:
            st.error(f"Error procesando tendencias temporales: {e}")
        
    def create_social_analysis(self, data):
        """Crear análisis de redes sociales"""
        st.header("📱 Análisis de Redes Sociales")
        
        if data['social_media'].empty:
            st.warning("No hay datos de redes sociales disponibles")
            return
        
        col1, col2 = st.columns(2)
        
        with col1:
            # Distribución de sentimientos
            if 'sentimiento' in data['social_media'].columns:
                sentiment_dist = data['social_media']['sentimiento'].value_counts().reset_index()
                sentiment_dist.columns = ['sentimiento', 'count']  # Renombrar columnas para claridad
                fig = px.bar(sentiment_dist, x='sentimiento', y='count', 
                            title="Distribución de Sentimientos",
                            color='sentimiento',
                            color_discrete_map={
                                'positivo': '#2E8B57',
                                'neutral': '#FFD700', 
                                'negativo': '#DC143C'
                            })
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Campo 'sentimiento' no encontrado")
            
        with col2:
            # Engagement por plataforma (simular engagement_score si no existe)
            if 'plataforma' in data['social_media'].columns:
                # Simular engagement score basado en frecuencia de posts
                platform_counts = data['social_media']['plataforma'].value_counts().reset_index()
                platform_counts.columns = ['plataforma', 'engagement_simulado']
                fig = px.bar(platform_counts, x='plataforma', y='engagement_simulado',
                            title="Actividad por Plataforma (Posts)",
                            color='engagement_simulado',
                            color_continuous_scale='blues')
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Campo 'plataforma' no encontrado")
            
        # Análisis temporal de sentimientos
        try:
            if 'fecha' in data['social_media'].columns and 'sentimiento' in data['social_media'].columns:
                data['social_media']['fecha'] = pd.to_datetime(data['social_media']['fecha'])
                data['social_media']['date'] = data['social_media']['fecha'].dt.date
                
                sentiment_over_time = data['social_media'].groupby(['date', 'sentimiento']).size().reset_index(name='count')
                fig = px.line(sentiment_over_time, x='date', y='count', color='sentimiento',
                             title="Evolución de Sentimientos en el Tiempo",
                             markers=True)
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Faltan campos necesarios para análisis temporal de sentimientos")
        except Exception as e:
            st.error(f"Error procesando tendencias de sentimientos: {e}")
        
    def create_iot_analysis(self, data):
        """Crear análisis IoT"""
        st.header("🌐 Análisis de Sensores IoT")
        
        if data['iot_sensors'].empty:
            st.warning("No hay datos de sensores IoT disponibles")
            return
        
        col1, col2 = st.columns(2)
        
        with col1:
            # Tráfico por zona
            if 'zona' in data['iot_sensors'].columns and 'personas_detectadas' in data['iot_sensors'].columns:
                traffic_by_zone = data['iot_sensors'].groupby('zona')['personas_detectadas'].mean().reset_index()
                fig = px.bar(traffic_by_zone, x='zona', y='personas_detectadas',
                            title="Tráfico Promedio por Zona",
                            color='personas_detectadas',
                            color_continuous_scale='plasma')
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Faltan campos necesarios para análisis por zona")
            
        with col2:
            # Distribución de personas detectadas por ciudad
            if 'ciudad' in data['iot_sensors'].columns and 'personas_detectadas' in data['iot_sensors'].columns:
                fig = px.box(data['iot_sensors'], x='ciudad', y='personas_detectadas',
                           title="Distribución de Tráfico por Ciudad",
                           color='ciudad')
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Faltan campos necesarios para análisis por ciudad")
            
        # Mapa de calor de ocupación
        try:
            if 'fecha' in data['iot_sensors'].columns and 'personas_detectadas' in data['iot_sensors'].columns:
                data['iot_sensors']['fecha'] = pd.to_datetime(data['iot_sensors']['fecha'])
                data['iot_sensors']['hour'] = data['iot_sensors']['fecha'].dt.hour
                data['iot_sensors']['day_of_week'] = data['iot_sensors']['fecha'].dt.dayofweek
                
                heatmap_data = data['iot_sensors'].groupby(['hour', 'day_of_week'])['personas_detectadas'].mean().reset_index()
                heatmap_pivot = heatmap_data.pivot(index='hour', columns='day_of_week', values='personas_detectadas')
                
                fig = px.imshow(heatmap_pivot, title="Mapa de Calor - Tráfico por Hora y Día",
                               labels=dict(x="Día de la Semana", y="Hora", color="Tráfico"),
                               aspect="auto")
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Faltan campos necesarios para mapa de calor")
        except Exception as e:
            st.error(f"Error creando mapa de calor: {e}")
        
    def create_customer_analysis(self, data):
        """Crear análisis de clientes"""
        st.header("👥 Análisis de Clientes")
        
        if data['customers'].empty:
            st.warning("No hay datos de clientes disponibles")
            return
        
        col1, col2 = st.columns(2)
        
        with col1:
            # Distribución por género
            if 'género' in data['customers'].columns:
                gender_dist = data['customers']['género'].value_counts().reset_index()
                gender_dist.columns = ['género', 'count']
                fig = px.pie(gender_dist, values='count', names='género',
                            title="Distribución por Género")
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Campo 'género' no encontrado")
            
        with col2:
            # Distribución por edad
            if 'edad' in data['customers'].columns:
                # Crear rangos de edad
                data['customers']['rango_edad'] = pd.cut(data['customers']['edad'], 
                                                       bins=[0, 30, 45, 60, 100], 
                                                       labels=['18-30', '31-45', '46-60', '60+'])
                age_dist = data['customers']['rango_edad'].value_counts().reset_index()
                age_dist.columns = ['rango_edad', 'count']
                fig = px.bar(age_dist, x='rango_edad', y='count',
                            title="Distribución por Rango de Edad",
                            color='count',
                            color_continuous_scale='viridis')
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("Campo 'edad' no encontrado")
            
        # Análisis de categorías preferidas
        if 'categorías_preferidas' in data['customers'].columns:
            st.subheader("📊 Categorías Más Populares")
            # Expandir las categorías preferidas
            all_categories = []
            for categories_list in data['customers']['categorías_preferidas'].dropna():
                if isinstance(categories_list, list):
                    all_categories.extend(categories_list)
            
            if all_categories:
                category_counts = pd.Series(all_categories).value_counts().head(10)
                fig = px.bar(x=category_counts.values, y=category_counts.index, 
                            orientation='h',
                            title="Top 10 Categorías Preferidas",
                            color=category_counts.values,
                            color_continuous_scale='plasma')
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.warning("No se encontraron categorías preferidas válidas")
        
        # Distribución geográfica
        if 'ciudad' in data['customers'].columns:
            city_dist = data['customers']['ciudad'].value_counts().reset_index()
            city_dist.columns = ['ciudad', 'clientes']
            fig = px.pie(city_dist, values='clientes', names='ciudad',
                        title="Distribución de Clientes por Ciudad")
            st.plotly_chart(fig, use_container_width=True)

def main():
    st.title("📊 DataCorp - Big Data Dashboard")
    st.sidebar.title("🛠️ Navegación")
    
    dashboard = DataCorpDashboardWindows()
    
    # Selector de fuente de datos
    data_source = st.sidebar.radio("Fuente de datos:", ["MongoDB", "Archivos JSON"])
    
    # Cargar datos
    with st.spinner("Cargando datos..."):
        if data_source == "MongoDB":
            data = dashboard.load_data_from_mongodb()
        else:
            data = dashboard.load_data_from_files()
    
    if data is None:
        st.error("❌ No se pudieron cargar los datos")
        st.info("💡 Asegúrate de que MongoDB esté ejecutándose o que existan archivos JSON en la carpeta 'data'")
        st.stop()
    
    # Selector de página
    page = st.sidebar.selectbox("Seleccionar Análisis:", 
                               ["Overview", "Ventas", "Redes Sociales", "IoT", "Clientes"])
    
    # Mostrar información de datos cargados
    st.sidebar.markdown("---")
    st.sidebar.info(f"""
    **Sistema DataCorp Big Data (Windows)**
    
    📊 Registros cargados:
    - Transacciones: {len(data['transactions']):,}
    - Posts Sociales: {len(data['social_media']):,}  
    - Eventos IoT: {len(data['iot_sensors']):,}
    - Perfiles Cliente: {len(data['customers']):,}
    
    🔄 Fuente: {data_source}
    📅 Actualizado: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
    """)
    
    if page == "Overview":
        st.header("🎯 Resumen Ejecutivo")
        dashboard.create_kpi_cards(data)
        
        # Gráfico de resumen
        col1, col2 = st.columns(2)
        with col1:
            if not data['transactions'].empty and 'categoría' in data['transactions'].columns and 'monto_total' in data['transactions'].columns:
                sales_summary = data['transactions'].groupby('categoría')['monto_total'].sum().head(5)
                fig = px.bar(x=sales_summary.values, y=sales_summary.index, orientation='h',
                            title="Top 5 Categorías por Ventas")
                st.plotly_chart(fig, use_container_width=True)
            
        with col2:
            if not data['social_media'].empty and 'sentimiento' in data['social_media'].columns:
                sentiment_summary = data['social_media']['sentimiento'].value_counts()
                fig = px.pie(values=sentiment_summary.values, names=sentiment_summary.index,
                            title="Distribución General de Sentimientos")
                st.plotly_chart(fig, use_container_width=True)
            
    elif page == "Ventas":
        dashboard.create_sales_analysis(data)
        
    elif page == "Redes Sociales":
        dashboard.create_social_analysis(data)
        
    elif page == "IoT":
        dashboard.create_iot_analysis(data)
        
    elif page == "Clientes":
        dashboard.create_customer_analysis(data)
    
    # Información del sistema
    st.sidebar.markdown("---")
    st.sidebar.info(f"""
    **Sistema DataCorp Big Data**
    
    📊 Registros cargados:
    - Transacciones: {len(data['transactions']):,}
    - Posts Sociales: {len(data['social_media']):,}  
    - Eventos IoT: {len(data['iot_sensors']):,}
    - Perfiles Cliente: {len(data['customers']):,}
    
    🔄 Última actualización: {pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S')}
    """)

if __name__ == "__main__":
    main()