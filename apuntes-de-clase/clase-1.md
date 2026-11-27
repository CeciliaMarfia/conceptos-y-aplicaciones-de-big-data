# Clase 1 – Conceptos de Big Data

> Temas: qué es Big Data, sus dimensiones (las V), tipos de datos, bases de datos NoSQL, tiempo real vs. batch, desafíos, tecnologías y casos de uso.

---

## La materia
- **Contenidos:** fundamentos y conceptos de Big Data, y frameworks para soluciones de Big Data: **MapReduce** y **Spark**.
- **Procesamiento batch:** Hadoop MapReduce y Apache Spark.
- **Procesamiento de streams:** Spark Streaming.
- Es introductoria y con enfoque práctico: modalidad taller en la sala de PC, con desarrollos en **Python** (se recomienda Google Colab).
- **Evaluación (presencial, con promoción):** 70 % de asistencia, aprobar los trabajos integradores y aprobar un **examen teórico**.

---

## ¿Qué es Big Data?
- **No es fácil de definir:** es un término que **"inventó el marketing"** y que involucra **múltiples tecnologías**.
- Surge por el **crecimiento exponencial del volumen de datos**:
	- el auge de Internet, las redes sociales, los sitios de contenido multimedia y el comercio electrónico;
	- el avance tecnológico, que permite **generar y capturar datos de sensores en tiempo real**.

### La marea de información digital
- En **2015** el universo digital tenía **16 ZB** de datos; para **2025** se preveían **181 ZB**.
- **1 ZB = 1000 EB**; **1 EB = 1000 PB**; **1 PB = 1000 TB**.
- 181 ZB en discos de 10 TB serían **más de 18.000 millones de discos**.
- Usuarios de Internet: de **3 mil millones (2014)** a **5,5 mil millones (2024)**.

### ¿Big Data o no Big Data?
**No hay un límite claro.** Depende de:
- **los datos:** fuentes, tipo y forma de recolección;
- **el procesamiento:** almacenamiento y consultas;
- **el costo.**

**Ejemplo:** un dataset de **4 TB** en un disco de **500 MB/s**:
```
4 TB = 4.194.304 MB
4.194.304 MB / 500 MB/s ≈ 8.388 s ≈ 2,3 horas
```
**Cualquier proceso tarda más de 2 horas solo en leer los datos** en una sola máquina. Si además el volumen crece, hay que pensar en distribuir el procesamiento.

**¿Cloud o no cloud?** En el ejemplo de la clase, un cluster de 4 instancias (2 vCPU, 4 GB de RAM y 1 TB cada una):
- **Cloud (AWS):** ≈ U$S 478 por mes → **≈ U$S 5.742 por año**.
- **Hardware propio:** ≈ **U$S 2.188** (compra única de 4 equipos).

No hay una respuesta universal: depende del **tiempo de uso**, de la **escala** y de la **proyección a futuro**.

### Definición de IDC
> Big Data representa una **nueva generación de tecnologías y arquitecturas**, diseñadas para **extraer valor económicamente** de **volúmenes muy grandes** de una **amplia variedad** de datos, permitiendo la captura, el descubrimiento y/o el análisis de **alta velocidad**.

---

## Las V de Big Data
| V | Qué significa |
|---|---|
| **Volumen** | El universo digital sigue **expandiendo sus fronteras**: cada vez hay más datos |
| **Velocidad** | Los datos se **generan muy rápido** (por ejemplo, la proliferación de sensores). Los **datos en tránsito**, de vida efímera pero con mucho valor para el negocio, crecen más rápido que el resto |
| **Variedad** | Los datos no solo crecen, sino que **cambian su forma**: aumenta el contenido **no estructurado** |
| **Valor** (la cuarta V) | **Extraer valor** de los datos: mejor rendimiento del negocio, segmentación de clientes, toma de decisiones, automatización de decisiones tácticas, etc. |

---

## Tipos de datos
- **Estructurados:** tienen un esquema fijo. Ej.: **bases de datos relacionales**.
- **Semiestructurados:** tienen algo de estructura, pero no un esquema rígido. Ej.: **archivos de texto plano, planillas de cálculo** (y formatos como JSON o XML).
- **No estructurados:** no tienen un formato predefinido. Ej.: **texto en lenguaje natural** y **contenido multimedia** (imágenes, fotos, audio, video).

| | Generados por humanos | Generados por computadoras |
|---|---|---|
| **Estructurados** | Ingreso de datos, actividad web (sitios, páginas, clics), datos de juegos | Sensores, logs de aplicaciones o servidores, códigos de barra, operaciones bancarias |
| **No estructurados** | Informes, reportes, redes sociales | Imágenes satelitales, monitoreo sísmico o atmosférico, fotografía, video, radares |

---

## Bases de datos (DBMS)
- **Relacionales (SQL):** MySQL, PostgreSQL, Derby.
- **No relacionales (NoSQL, *Not only SQL*):**

| Tipo | Características | Ejemplo |
|---|---|---|
| **Clave/valor** | No requieren esquema; no son tipadas (por lo general todo se guarda como string); manejan colecciones de pares clave/valor | Riak |
| **Documentos** | Guardan la estructura de cada documento en formato **JSON**; útiles cuando se generan muchos reportes | MongoDB, CouchDB |
| **Orientadas a columnas** | Permiten agregar columnas fácilmente, que se van llenando fila a fila. Modeladas según **BigTable** de Google: cada elemento se indexa por **fila, columna y timestamp** | HBase |
| **Orientadas a grafos** | El elemento básico es el par **nodo–relación**; se navega de nodo en nodo siguiendo las relaciones. Para problemas con naturaleza de grafo | Neo4J |

---

## ¿Tiempo real o batch?
- **Tiempo real:** detección de fraudes, detección de fallas, detección de eventos en redes sociales (alertas tempranas), publicidad web.
- **No tiempo real (batch):** segmentación de clientes, toma de decisiones periódicas (semanales, mensuales, anuales).

## Desafíos de Big Data
- **Almacenamiento.**
- **Procesamiento**, que tiene que ser rápido y efectivo.
- **Diversidad de los datos:** estructurados, semiestructurados y no estructurados.

## Tecnologías
**Big Data no es una tecnología**: es la **combinación de varias tecnologías** que facilitan el tratamiento de los datos actuales. Requiere hardware y software específicos: **clusters, sistemas distribuidos y cloud computing**.

**Herramientas:** Hadoop MapReduce, Spark, Hive, Kafka, Flume, Storm, HPCC, Hana, Databricks, Elasticsearch, MongoDB, Cassandra, Drill, Oozie, entre otras.

## Casos de uso
| Área | Ejemplos | Quién lo hace |
|---|---|---|
| **Segmentación de clientes** | Marketing, ventas, *churn* (abandono) de clientes | Empresas de comunicación, hipermercados, aseguradoras, campañas electorales |
| **Optimización de procesos de negocio** | Stock, recursos humanos, rutas de reparto | Cadenas de venta, correo |
| **Rendimiento personal** | Calorías, condición física, patrones de sueño | Google Fit, Apple Watch, Jawbone |
| **Salud** | Material genético, dietas, activación de genes | Laboratorios, farmacias, hospitales |
| **Deportes** | Patrones y análisis de juego, imágenes y sensores | SlamTracker (tenis), NBA, béisbol |
| **Seguridad** | Fraudes, ciberataques, perfiles criminales | — |
| **Smart cities** | Tráfico, suministro eléctrico | — |
| **Otros** | Ciencia, auto autónomo, trading financiero (NASA, CERN, Facebook, campaña de Obama) | — |

---

## Preguntas para repasar
1. ¿Por qué es difícil definir Big Data? ¿Cuál es la definición de IDC?
2. Explicá las cuatro V de Big Data.
3. ¿De qué depende que un problema sea o no de Big Data? Usá el ejemplo de los 4 TB.
4. Diferencia entre datos estructurados, semiestructurados y no estructurados, con ejemplos.
5. Nombrá los cuatro tipos de bases de datos NoSQL y un ejemplo de cada uno.
6. Dá ejemplos de problemas de tiempo real y de problemas batch.
7. ¿Por qué se dice que Big Data no es una tecnología?
