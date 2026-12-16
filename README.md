# 🍔 Pipeline ETL & Inteligencia de Mercado — Food Delivery (EE. UU.)

**Trabajo Práctico Integrador (TPI)** — *Python para Análisis de Datos (ETL en Databricks)*  
**Programa:** Data Academy Latam (Edición 5)  
**Docente:** Ing. Christian Condori  
**Autor:** Alexi Poma  

---

## 🎯 Contexto y Objetivo de Negocio

Una startup de **Food Delivery** planea su expansión en Estados Unidos y necesita información estratégica antes de definir en qué ciudades invertir. Actuando como **Data Engineer y Analista BI**, se diseñó, construyó y orquestó un **pipeline ETL End-to-End en Databricks** para:

1. Ingestar y consolidar millones de registros crudos provenientes de Web Scraping.
2. Aplicar limpieza profunda, ingeniería de características y optimización de memoria RAM.
3. Persistir una tabla analítica gobernada en **Unity Catalog (Delta Lake)**.
4. Responder a las **4 preguntas críticas del CEO** mediante **Spark SQL**, visualizaciones ejecutivas y conclusiones orientadas a la toma de decisiones.

---

## 🏗️ Arquitectura del Lakehouse & Stack Tecnológico

```text
GitHub (CSVs Particionados)
        │
        ▼
[1. EXTRACT]  Pandas + Consolidación automática (10 particiones CSV) + Data Profiling
        │
        ▼
[2. TRANSFORM] Limpieza de texto, Split de direcciones, Mapeo de precios, Filtro RAM & Inner Join
        │
        ▼
[3. LOAD]     PySpark (spark.createDataFrame) ──► Unity Catalog (Delta Table)
        │
        ▼
[4. BI]       Databricks Spark SQL ──► Matplotlib & Seaborn ──► Reporte Ejecutivo al CEO
```

* **Plataforma Cloud:** Databricks (Serverless Compute & Git Folders)
* **Procesamiento y ETL:** Python, Pandas, NumPy, PySpark
* **Almacenamiento y Gobernanza:** Unity Catalog & Delta Lake
* **Analítica y Visualización:** Databricks Spark SQL, Matplotlib, Seaborn
* **Orquestación:** Databricks Jobs & Pipelines (Workflows)
* **Control de Versiones:** GitHub

---

## 📂 Datasets Utilizados

| Carpeta / Archivo | Descripción | Volumen Aprox. |
| :--- | :--- | :---: |
| `restaurants.csv/` | Catálogo maestro de restaurantes (dirección concatenada, categoría, puntaje, calificaciones y rango de precios en `$`). | ~63,000 filas |
| `restaurant-menus.csv/` | Detalle de ítems vendidos por restaurante y precio en texto (`USD`), particionado en **10 archivos CSV** (`parte_1` a `parte_10`). | ~5,000,000 filas |

---

## ⚙️ Desarrollo del Pipeline ETL

El proyecto se estructuró de forma modular en **2 notebooks independientes** orquestados en secuencia:

### 📘 `Notebooks01-02-03` — Fases EXTRACT, TRANSFORM & LOAD

1. **📥 Fase 1: EXTRACT (Extracción y Diagnóstico)**
   * Implementación de la función reutilizable `consolidar_carpeta_csv()` para recorrer los directorios, validar consistencia de esquema entre los 10 CSV particionados y concatenarlos eficientemente en un único DataFrame (`pd.concat`).
   * **Data Profiling inicial:** auditoría de dimensiones (`.shape`), tipos de datos (`.dtypes`) y conteo de valores nulos (`.isnull().sum()`).

2. **🧹 Fase 2: TRANSFORM (Limpieza, Ingeniería de Características y Optimización)**
   * **En `df_restaurantes`:**
     * **Mapeo de precios:** transformación de símbolos (`$`, `$$`, `$$$`, `$$$$`) a categorías legibles (`Económico`, `Moderadamente caro`, `Caro`, `Muy caro`) mediante diccionario y `.map()`.
     * **Desanidado de ubicaciones:** separación de `full_address` con `.str.split(',', n=2, expand=True)` en `calle`, `ciudad` (limpiada con `.str.strip()`) y `estado_zip`.
     * **Filtro de calidad:** eliminación de registros con `score` nulo o `<= 0` y estandarización de `category` a minúsculas.
   * **En `df_menus`:**
     * Limpieza de la columna `price` eliminando `"USD"`, reemplazando comas por puntos y casteando a decimal (`float`) en `precio_usd`.
     * Eliminación de ítems con precio nulo o igual/menor a `0.0`.
   * **Optimización de RAM y Cruce:**
     * Filtrado estratégico de restaurantes consolidados (`ratings > 100`) para optimizar el consumo de memoria en el driver.
     * Cruce `INNER JOIN` (`pd.merge`) por ID del restaurante generando `df_master` con nombres de columnas estandarizados y compatibles con Delta Lake.

3. **🗄️ Fase 3: LOAD (Carga en Unity Catalog)**
   * Conversión de `df_master` de Pandas a PySpark (`spark.createDataFrame(df_master)`).
   * Persistencia permanente en formato Delta bajo la estructura de tres niveles `catalogo.esquema.tabla`:
     ```text
     cursodataacademy.curso_python.master_food_data
     ```

---

### 📊 `Notebooks-04` — Fase BUSINESS INTELLIGENCE (Reporte al CEO)

Consultas SQL nativas ejecutadas sobre Unity Catalog mediante `spark.sql(query).toPandas()`, utilizando `COUNT(DISTINCT id)` y CTEs para evitar duplicidad de restaurantes en métricas agregadas:

1. **🏙️ Penetración Geográfica:** Top 5 ciudades con mayor cantidad de restaurantes consolidados *(Gráfico de barras horizontal ordenado)*.
2. **💰 Análisis de Oportunidad de Precio:** Distribución de restaurantes por `rango_de_precios` para validar si el mercado es predominantemente caro o accesible *(Gráfico Donut)*.
3. **🍽️ Estrategia de Menú por Ciudad:** Comparativa del precio promedio de los platos en las 3 ciudades más populares *(Gráfico de barras comparativo)*.
4. **⭐ Correlación Precio vs. Calidad:** Evaluación del puntaje (`score`) promedio agrupado por categoría de precio *(Gráfico de líneas)* para determinar si un mayor precio garantiza mejor satisfacción.

Cada visualización incluye su tabla resumen (`display()`) y una **conclusión ejecutiva de 1 línea dirigida al Directorio**.

---

## 🔄 Orquestación en Databricks Workflows

Para llevar el pipeline a un flujo automatizado tipo producción, se configuró un Job en **Databricks Jobs & Pipelines** (`AlexiPomajobPY`) ejecutado sobre **Serverless Compute**:

* **Tarea 1 (`Notebooks01-02-03`):** Ejecución completa del flujo Extract → Transform → Load (`Succeeded` — **40s**).
* **Tarea 2 (`Notebooks-04`):** Dependiente de la Tarea 1; generación de consultas SQL y visualizaciones BI (`Succeeded` — **17s**).
* **Duración total del pipeline End-to-End:** **58 segundos** (`Succeeded`).

![Orquestación Databricks Workflows](Evidenciasjobs/JOBPY.png)

---

## 📁 Estructura del Repositorio

```text
├── Notebooks/
│   ├── Notebooks01-02-03.ipynb        # Fases EXTRACT, TRANSFORM y LOAD a Unity Catalog
│   └── Notebooks-04.ipynb             # Fase BUSINESS INTELLIGENCE (Spark SQL + Gráficos + Conclusiones)
├── restaurants.csv/                   # Dataset crudo de restaurantes
├── restaurant-menus.csv/              # Dataset crudo de menús (10 archivos particionados)
├── Trabajo Práctico Integrador - Pipeline ETL Databricks.pdf
├── JOBPY.png                          # Evidencia de orquestación en Databricks Workflows
└── README.md                          # Documentación completa del proyecto
```

---

## 🚀 Cómo reproducir este proyecto

1. Clonar o importar este repositorio en Databricks mediante **Git Folders**.
2. Verificar las rutas locales en `Notebooks01-02-03` apuntando a `restaurants.csv` y `restaurant-menus.csv`.
3. Ejecutar `Notebooks01-02-03` para generar y poblar la tabla en Unity Catalog.
4. Ejecutar `Notebooks-04` para consultar la tabla Delta y visualizar los gráficos ejecutivos.
