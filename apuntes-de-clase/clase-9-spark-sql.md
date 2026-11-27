# Clase 9 – Spark SQL, MLlib y GraphX

> Temas: Spark SQL, DataFrames, consultas SQL, funciones window y UDFs. MLlib y GraphX.

---

## Spark SQL
Spark SQL es una **interfaz que permite usar Spark con datos estructurados**, es decir, con datos que tienen un **esquema** (campos con nombre y tipo).
- Permite usar el **lenguaje SQL** para tareas de **selección, filtrado, agrupación y joins**.
- Puede cargar datos de distintos formatos: **JSON, Hive, Parquet, ODBC, JDBC**, etc.
- Permite una **fácil integración** entre SQL y Python, Scala o Java.
- Se puede integrar con **HiveQL**.

**¿Por qué hace falta?** Con RDDs, los campos se acceden por posición (`t[1][0][0]`, `t[1][1][1]`…) y el código se vuelve ilegible. Con Spark SQL, los campos **tienen nombre** y las consultas se escriben como en una base de datos.

### SQLContext
Se crea **a partir del SparkContext**:
```python
from pyspark import SparkContext
from pyspark.sql import SQLContext, Row

sc = SparkContext("local", "My program")
sqlContext = SQLContext(sc)
```

---

## DataFrames
Spark SQL trabaja con una **abstracción de las RDDs: los DataFrames**.
- Un **DataFrame es una RDD con esquema**: tuplas cuyos campos tienen **nombre y tipo de dato**.
- Son **distribuidos**, porque son una abstracción de una RDD.
- Se crean mediante el **sqlContext**.

### Crear un DataFrame desde una RDD
1. Se arma una RDD donde **cada tupla es un objeto `Row`**, con los campos nombrados:
```python
cliente = sc.textFile("Clientes")
cliente = cliente.map(lambda t: t.split("\t"))
cliente = cliente.map(lambda t: Row(id = int(t[0]),
                                    nom_y_ape = t[1] + " " + t[2],
                                    dni = int(t[3]),
                                    fecha = t[4],
                                    nacionalidad = t[5]))
# cliente sigue siendo una RDD (de objetos Row)
```
2. Se le pide al sqlContext que cree el DataFrame:
```python
clienteDF = sqlContext.createDataFrame(cliente)
```

### Cargar datos estructurados directamente
El SQLContext también **carga datos estructurados y devuelve directamente un DataFrame**:
```python
clienteDF = sqlContext.jsonFile("Clientes_json")
cajaDeAhorroDF = sqlContext.jsonFile("CajaAhorro_json")
prestamoDF = sqlContext.jsonFile("Prestamo_json")
```
También permite cargar XML, Parquet, bases de datos, etc.

### API de los DataFrames
Los DataFrames tienen **su propia API**: `agg, cache, collect, count, crossJoin, distinct, drop, filter, intersect, join, orderBy, repartition, sample, take, transform, union`, …

Para visualizarlos:
- **`printSchema()`:** muestra el esquema (campos y tipos).
- **`show()`:** muestra las filas en forma de tabla.

---

## Consultas SQL
Para usar el **nombre de una tabla** en una consulta, hay que **registrarlo** a partir de un DataFrame:
```python
clienteDF.registerTempTable("Cliente")
cajaDeAhorroDF.registerTempTable("CajaDeAhorro")
prestamoDF.registerTempTable("Prestamo")

result1 = sqlContext.sql("SELECT cantidad_cuotas FROM Prestamo WHERE cuota > 20000")
result2 = sqlContext.sql("SELECT nombre, apellido FROM Cliente WHERE nacionalidad = 'ARG'")
```
- **El resultado de una consulta SQL es otro DataFrame.**
- **Cualquier DataFrame se puede registrar como tabla**, tanto si se cargó de una fuente de datos como si es el resultado de una consulta:
```python
argentinos = sqlContext.sql("SELECT nombre, apellido FROM Cliente WHERE nacionalidad = 'ARG'")
argentinos.registerTempTable("Argentinos")
```

### Un DataFrame también es una RDD
Como un DataFrame es una abstracción de una RDD, se le pueden aplicar **todas las funciones de las RDDs**: first, count, take, collect, map, filter, reduce, reduceByKey, countByKey, etc.
```python
res = clienteDF.rdd.filter(lambda row: row.nacionalidad == "ARG")
```
`row` es de tipo **`Row`**: representa una fila de un DataFrame y permite **acceder a los campos por su nombre**.

### Ejemplo: los 10 clientes con más deuda, de tres formas
**1) SQL puro:**
```python
deudas = sqlContext.sql("""
    SELECT nom_y_ape, dni, sum(P.monto) AS prestado
    FROM Prestamo AS P
         INNER JOIN CajaDeAhorro AS CA ON P.id_caja = CA.id
         INNER JOIN Cliente AS Cl ON CA.id_cliente = Cl.id
    GROUP BY nom_y_ape, dni
    SORT BY prestado DESC
    LIMIT 10""")
```

**2) Mezclando la API de DataFrames con RDDs:**
```python
caconp = cajasDeAhorroDF.join(prestamosDF, cajasDeAhorroDF.id == prestamosDF.id_caja)
clconp = caconp.rdd.map(lambda t: (t.id_cliente, t.monto))
ddporcl = clconp.reduceByKey(lambda t1, t2: t1 + t2)
ddporcl = ddporcl.map(lambda t: Row(id = t[0], prestado = t[1]))
ddporcl = sqlContext.createDataFrame(ddporcl)
dds = ddporcl.join(clientesDF, ddporcl.id == clientesDF.id)
dds = dds.sort(dds.prestado.desc())
print(dds.take(10))
```

**3) Solo con la API de DataFrames:**
```python
caconp = cajasDeAhorroDF.join(prestamosDF, cajasDeAhorroDF.id == prestamosDF.id_caja)
clconp = caconp.select(caconp.id_cliente, caconp.monto)
ddporcl = clconp.groupBy(clconp.id_cliente).sum('monto')
ddporcl = ddporcl.withColumnRenamed('sum(monto)', 'prestado')
dds = ddporcl.join(clientesDF, ddporcl.id_cliente == clientesDF.id)
dds = dds.sort(dds.prestado.desc())
print(dds.take(10))
```

---

## Funciones window
Permiten hacer **resúmenes agrupados sin perder las filas individuales**: calcular la distribución acumulativa o la media móvil, o acceder a las filas anteriores o siguientes de una fila.
- **Agregación:** `min, max, avg, count, sum`.
- **Ranking:** `rank, dense_rank, percent_rank, row_number, ntile`.
- **Analíticas:** `cume_dist, lag, lead`.
- **Límites:** `rangeBetween, rowsBetween`.

> **Diferencia con GROUP BY:** un GROUP BY devuelve **una fila por grupo**. Una función window agrega **una columna nueva a cada fila**, calculada sobre su grupo (su "ventana").

```python
from pyspark.sql import Window
from pyspark.sql import functions as F

windowPorPais = Window.partitionBy("nacionalidad")     # cómo agrupar (puede ser más de un campo)
```

**Agregación (más joven y más viejo de cada país):**
```python
mn_mx_pais = clientesDF \
    .withColumn("más joven", F.min("edad").over(windowPorPais)) \
    .withColumn("más viejo", F.max("edad").over(windowPorPais)) \
    .select("nacionalidad", "más joven", "más viejo") \
    .dropDuplicates()
mn_mx_pais.show()
```

**Ranking (cajas de cada cliente, de mayor a menor saldo):**
```python
windowPorIDCliente = Window.partitionBy("id_cliente").orderBy(F.desc("saldo"))
rank_clientes = cajasDeAhorroDF.withColumn("Ranking", F.rank().over(windowPorIDCliente))
```
Además de `F.rank` están `F.dense_rank`, `F.row_number`, `F.percent_rank` y `F.ntile(n)`.

**Analítica (acceder a la fila anterior):**
```python
rank_clientes = cajasDeAhorroDF.withColumn("Anterior", F.lag("id", 1).over(windowPorIDCliente))
```
`F.lead` accede a la fila siguiente.

**Window personalizada (con límites):**
```python
windowPorPaisYEdad = Window.partitionBy("nac").orderBy(F.desc("edad")).rangeBetween(0, 3)
count_porPais = clientesDF.withColumn("cuantos", F.count("edad").over(windowPorPaisYEdad))
```
- `rangeBetween(0, 3)`: la ventana va **por valor**: incluye las filas cuyo valor del campo de orden está entre el actual y el actual + 3.
- `rowsBetween(-2, 2)`: la ventana va **por posición**: incluye 2 filas antes y 2 después.

---

## UDFs (*User Defined Functions*)
Permiten **usar funciones propias de Python dentro de SQL** o de las operaciones con DataFrames.
```python
def validar(dni):
    return len(str(dni)) == 8

# Con RDDs: un filtro normal
dni_invalidos = clientes.filter(lambda t: not validar(t['dni']))
```

**Dentro de una consulta SQL:** hay que **registrar la función** en el SQLContext, indicando **el tipo de retorno**:
```python
from pyspark.sql.types import BooleanType
sqlContext.udf.register("validarEnSQL", validar, BooleanType())

dni_invalidos = sqlContext.sql("SELECT * FROM Cliente WHERE NOT validarEnSQL(dni)")
```

**Como operador en DataFrames:**
```python
from pyspark.sql.functions import udf

validar_udf = udf(validar, BooleanType())
not_validar_udf = udf(lambda dni: not validar(dni), BooleanType())

invalidos = clientesDF.filter(not_validar_udf(clientesDF.dni))
check = clientesDF.withColumn("DNI_valido", validar_udf(clientesDF.dni))
```

---

## MLlib
**Inteligencia de datos:** analizar datos complejos y presentar la información de modo que ayude a **tomar decisiones de negocio**, basadas en la información analizada y en tiempo real. Aplicaciones: marketing digital, aumento de membresías, eficiencia operativa, vista unificada de operaciones, identificación de estudiantes en riesgo.

**Sistemas inteligentes:** resuelven problemas complejos de forma automática, como soporte a las decisiones de un experto. Familias: algoritmos simbolistas (razonamiento inductivo), redes neuronales, algoritmos genéticos y evolutivos, probabilísticos (teorema de Bayes) y de similitud (K-NN, SVM).

- Los algoritmos de **machine learning son iterativos**: dan **muchas "pasadas" sobre los datos**. Por eso tienen que estar optimizados, y Spark, que trabaja en memoria, es ideal para ellos.
- **MLlib** es la librería de machine learning de Spark, con algoritmos diseñados para ejecutarse **de forma eficiente en un ambiente distribuido**:
	- **Clasificación y regresión:** logistic regression, Naive Bayes, generalized linear regression, survival regression, decision trees, random forests, gradient-boosted trees.
	- **Clustering y otros:** K-means, Gaussian mixtures, LDA, ALS (recomendación), frequent itemsets, association rules, sequential pattern mining.

```python
from pyspark.ml.classification import DecisionTreeClassifier
dt = DecisionTreeClassifier(labelCol="indexedLabel", featuresCol="indexedFeatures")
modelo = dt.fit(datos)                    # entrenamiento
predicciones = modelo.transform(nuevos)   # predicción sobre datos nuevos
```
El esquema es siempre el mismo: **se crea el algoritmo con sus parámetros**, se **entrena con `fit`** y se **predice con `transform`**.

## GraphX
Librería de Spark para **problemas con grafos**, también diseñada para ambientes distribuidos. Algoritmos: **PageRank, componentes conexas, propagación de etiquetas, SVD++, componentes fuertemente conexas, conteo de triángulos**.
```python
from graphframes import GraphFrame
g = GraphFrame(vertices, edges)
print(g.inDegrees, g.outDegrees)
pr = g.pageRank(resetProbability=0.15, tol=0.01)
caminos = g.shortestPaths(landmarks=["a", "d"])
```

---

## Preguntas para repasar
1. ¿Qué es Spark SQL y qué ventaja tiene sobre trabajar con RDDs?
2. ¿Qué es un DataFrame? ¿Por qué es distribuido?
3. ¿Cómo se crea un DataFrame a partir de una RDD? ¿Y desde un archivo JSON?
4. ¿Qué hay que hacer para poder usar un DataFrame en una consulta SQL? ¿Qué devuelve la consulta?
5. ¿Qué diferencia hay entre una función window y un GROUP BY? Diferencia entre `rangeBetween` y `rowsBetween`.
6. ¿Qué es una UDF y cómo se registra para usarla en SQL?
7. ¿Por qué los algoritmos de machine learning se benefician de Spark?
