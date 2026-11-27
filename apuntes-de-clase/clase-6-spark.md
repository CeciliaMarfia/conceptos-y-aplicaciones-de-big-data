# Clase 6 – Spark: arquitectura, RDDs, transformaciones y acciones

## Spark
- Nace en **2009** en los laboratorios de la **Universidad de California (Berkeley)**. Desde **2013** pertenece a la **fundación Apache**.
- Soporta los dos modos de trabajo en Big Data:
	- **Consultas en grandes volúmenes de datos** (*batch processing*).
	- **Procesamiento de streaming.**
- Incluye **MLlib** (librería de machine learning).
- Soporta distintos lenguajes: **Java, Python, R y Scala**.
- Fue desarrollado para trabajar con el **HDFS de Hadoop**, pero también se integra con otros medios de almacenamiento:
	- HBase
	- Cassandra
	- MapR-DB
	- MongoDB
	- Amazon S3

#### Características de Spark
**Simple**
- Una gran cantidad de funciones (API) desarrolladas para trabajar con grandes volúmenes de datos.

**Velocidad**
- **Optimizado para trabajar en RAM:** mantiene en memoria todo lo que puede y solo baja a disco cuando es necesario. Así evita el cuello de botella de MapReduce, que **escribe a disco entre cada job**.
- Según benchmarks, Spark es **hasta 100 veces más rápido que Hadoop MapReduce**.

**Soporte**
- Permite trabajar en varios lenguajes.
- Permite la integración con varios medios de almacenamiento.

---

### Arquitectura de Spark

![](img/arquitectura-spark.png)

- **Spark core:** el **núcleo**. Maneja las funciones básicas (las RDDs y su API) y las tareas de **scheduling** (planificar y distribuir el trabajo en el cluster).
- **Spark SQL:** módulo para trabajar con **datos estructurados**. Soporta Hive y conexiones ODBC y JDBC. Permite escribir consultas SQL que se ejecutan en paralelo (ver [Clase 9 - Spark SQL](clase-9-spark-sql.md)).
- **Spark streaming:** procesamiento de flujos de datos. Optimizado para trabajar con **Flume** (gestor de logs) y **Kafka** (mensajería distribuida) (ver [Clase 11](clase-11.md)).
- **MLlib:** librería de **machine learning**, con algoritmos de clasificación, regresión y clustering.
- **GraphX:** librería para el análisis de **grafos**.

Por lo general, una aplicación Spark solo requiere **Spark core más una única librería**, pero se pueden desarrollar aplicaciones más potentes combinando varias.

---

### Resilient Distributed Datasets (RDDs)
Los **conjuntos de datos distribuidos y resilientes** (RDDs) son la estructura central del **núcleo de Spark**.

Están diseñados para **almacenar los datos en la RAM** de manera **distribuida** en un cluster:
- **Eficiencia:** paralelización usando varios nodos; permite el replicado de datos.
- **Tolerancia a fallas:** Spark **registra las operaciones** que generaron cada RDD (su *lineage*). Si se pierde una partición, **la recalcula** repitiendo esas operaciones desde los datos de origen. Por eso son "resilientes".

Además:
- Son **inmutables:** una RDD **no se modifica**. Se **transforma**, y cada transformación genera **una RDD nueva**.
- Se dividen en **particiones**, que se distribuyen entre los nodos del cluster. Cada nodo procesa sus particiones en paralelo.
- Se construyen:
	- **leyendo un archivo** o una base de datos,
	- o **paralelizando una colección** de datos del programa (con `sc.parallelize`, ver [Clase 8 - Spark](clase-8-spark.md)).

```
 RDD ─┬─ Partición 1 → Nodo 1
      ├─ Partición 2 → Nodo 2
      └─ Partición 3 → Nodo 3
```

---

#### Spark context: la entrada al cluster
Spark trabaja con el **modelo master-slave**.
- En el **master** se ejecuta el módulo principal, llamado **driver**, que se encarga de **enviar las operaciones** que hay que hacer sobre las RDDs **a cada nodo** del cluster.
- En cada **worker** hay un **executor**, que ejecuta las tareas sobre las particiones que tiene ese nodo.
- La conexión con el cluster se hace mediante un objeto llamado **SparkContext**.
- **El SparkContext crea y maneja las RDDs.**

![](img/spark-context.png)

#### Spark shell y creación del contexto
- De manera nativa, las aplicaciones Spark se programan en **Java**.
- Spark tiene además dos **shells** interactivas:
	- **Python:** `pyspark`. Crea automáticamente el SparkContext y lo deja en la variable **`sc`**.
	- **Scala:** `spark-shell`.
- En la materia usamos **scripts de Python** fuera del shell, así que el SparkContext se crea de forma explícita:

```python
from pyspark import SparkContext
sc = SparkContext("local", "MyProgram")   # "local" o la URL del nodo master del cluster
```
Y se ejecuta con:
```bash
spark-submit MyProgram.py
```
> El script **se ejecuta de manera secuencial** en el driver, pero **las operaciones sobre RDDs que se llaman en él se ejecutan en paralelo** en el cluster, de forma transparente para el usuario.

**Lectura de archivos**
```python
clientes = sc.textFile("Clientes")
cajaDeAhorro = sc.textFile("CajasDeAhorro")
prestamos = sc.textFile("Prestamos")
```
- Cada `textFile` genera una **RDD** con **una tupla por línea** del archivo, dividida en particiones que se cargan en la RAM de los workers.
- En la variable **solo se guarda una referencia** a la RDD; los datos quedan distribuidos en el cluster.
- Los directorios pueden ser **locales** o de un **DFS** (por ejemplo, HDFS).

```
'9750\tPjlkvohq\tBazyv\t20450941\t1959-02-22\tPAR'    ← cada tupla es un string con la línea
```

---

### Operaciones sobre RDDs
Con los datos cargados en una RDD se pueden hacer dos tipos de operaciones, ambas parte de la API de Spark:
- **Transformaciones:** generan **una RDD nueva** a partir de otra (map, filter…).
- **Acciones:** **calculan un valor** sobre una RDD (count, suma…) y lo **devuelven al driver**, o **guardan** la RDD en un medio de almacenamiento.

#### Transformaciones
Funciones de transformación: **map, filter, flatMap, union, intersection, subtract, cartesian, distinct, sample**, …

Toda transformación se aplica sobre una RDD y su resultado es **otra RDD**:

**Transformación(RDD_m) ➔ RDD_n**

#### Transformación map
Transforma **cada tupla** de una RDD en **otra tupla**. También se usa para **generar pares clave-valor**.

**map(RDD_n) ➔ RDD_n** (misma cantidad de tuplas)

Recibe como parámetro **una función** que dice qué hacer con cada tupla: recibe una tupla y **devuelve otra**.

**fmap(t_i) ➔ t_o**

```python
def fmap(tupl):
    return tupl * 2

res = rdd.map(fmap)
res = rdd.map(lambda tupl: tupl * 2)     # lo mismo, con una función lambda
```

**Ejemplo típico: parsear las líneas de un archivo**
```python
clientes = clientes.map(lambda line: line.split("\t"))
#  ['9750', 'Pjlkvohq', 'Bazyv', '20450941', '1959-02-22', 'PAR']
clientes = clientes.map(lambda t: (int(t[0]), t[1] + " " + t[2], int(t[3]), t[4], t[5]))
#  (9750, 'Pjlkvohq Bazyv', 20450941, '1959-02-22', 'PAR')
```

#### Transformación filter
**Filtra** las tuplas de una RDD.

**filter(RDD_n) ➔ RDD_m**, con m ≤ n

Recibe como parámetro una función que **devuelve un booleano**: `True` si la tupla "pasa" el filtro y `False` si no.

**ffilter(t) ➔ boolean**

```python
def ffilter(t):
    if t > 0:
        return True
    else:
        return False

res = rdd.filter(ffilter)
res = rdd.filter(lambda t: t > 0)

clienITA = clientes.filter(lambda t: t[4] == "ITA")
clienMayor = clientes.filter(lambda t: int(t[3][0:4]) < 1960)   # nacidos antes de 1960
```

#### Transformación union
**Une** dos RDDs: **union(RDD_n, RDD_m) ➔ RDD_n+m**.
- Se unen **todas las tuplas, aunque haya repetidas**: **no** es la unión de conjuntos.
- También están las demás operaciones de conjuntos: **intersection, subtract, cartesian**.
```python
cliens = clienITA.union(clienMayor)     # un italiano nacido antes de 1960 aparece dos veces
```

#### Transformación distinct
**Elimina las tuplas duplicadas**: **distinct(RDD_n) ➔ RDD_m**, con m ≤ n. Para saber si dos tuplas son iguales, usa la comparación del propio lenguaje.
```python
cliens = cliens.distinct()
```

---

### Spark "el perezoso" (*lazy evaluation*) y el DAG
**Las transformaciones no se ejecutan en el momento**: Spark solo **va armando un DAG** (grafo dirigido acíclico, también llamado *RDD lineage*) que vincula cada RDD con las operaciones que la generan.

```python
clientes = sc.textFile("Clientes")
clientes = clientes.map(lambda line: line.split("\t"))
clientes = clientes.map(lambda t: (int(t[0]), t[1] + " " + t[2], int(t[3]), t[4], t[5]))
clienITA = clientes.filter(lambda t: t[4] == "ITA")
clienMayores = clientes.filter(lambda t: int(t[3][0:4]) < 1960)
cliens = clienITA.union(clienMayores)
cliens = cliens.distinct()
cliens = cliens.map(lambda t: (t[1], t[2]))
#  ← hasta acá NO se leyó ni procesó nada
```

![](img/dag-lineage.png)

**Ejecución del DAG:**
- El DAG (todas las transformaciones) **se ejecuta recién al invocar una acción**.
- En ese momento, el SparkContext invoca a un proceso interno, el **DAGScheduler**, que **transforma el DAG en un plan de ejecución físico** y lo **distribuye** a todos los nodos del cluster.
- **Ventaja:** como Spark ve el DAG completo antes de ejecutar, puede **optimizarlo**: encadenar operaciones sobre la misma partición sin escribir resultados intermedios.

---

### Acciones
Funciones de acción: **count, first, take, takeSample, top, collect, reduce, saveAsTextFile**, …

Toda acción se aplica sobre una RDD, y su resultado es **un valor que se devuelve al driver**, o bien **la RDD guardada** en un medio de almacenamiento.

**Acción(RDD) ➔ valor al driver / RDD almacenada**

| Acción | Qué hace |
|---|---|
| `cliens.count()` | Cantidad de tuplas |
| `cliens.first()` | La primera tupla |
| `cliens.take(5)` | 5 tuplas cualesquiera; toma datos de cualquier partición, minimizando la cantidad de particiones a las que accede |
| `cliens.takeSample(True, 100)` | Muestra aleatoria de 100 tuplas, tomada **de todas las particiones**, con (`True`) o sin (`False`) reemplazo |
| `cliens.top(5)` | Las 5 "mayores" (incluye un **ordenamiento interno**) |
| `cliens.collect()` | **Devuelve todo el contenido** de la RDD al driver. **Puede ocupar muchísima memoria**: con Big Data puede no entrar |
| `cliens.saveAsTextFile("output")` | Guarda la RDD en un directorio local o del DFS |

#### Acción reduce
**Reduce o resume** una RDD a **un único valor**. La reducción se hace **por pares de tuplas**.

Recibe como parámetro una función que recibe **dos tuplas** y devuelve **otra del mismo tipo**:

**freduction(t1, t2) → t3**

```python
def freduction(t1, t2):
    return t1 + t2

total = rdd.reduce(freduction)
total = rdd.reduce(lambda t1, t2: t1 + t2)
```

Cada worker reduce **sus particiones en paralelo**, y después se combinan los resultados parciales hasta llegar al valor final, que se envía al driver:

![](img/accion-reduce.png)

> Como el orden en que se combinan los pares no está garantizado, la función tiene que ser **conmutativa y asociativa** (como la suma o el máximo).

**Máximo de un campo:**
```python
maximo = rdd.reduce(lambda t1, t2: t1 if t1 > t2 else t2)
```
**Máximo en una RDD de varios campos**, comparando por un campo. Hay que **devolver una tupla completa del mismo tipo**:
```python
maximo = rdd.reduce(lambda t1, t2: t1 if t1[1] > t2[1] else t2)
```
**Máximo de varios campos a la vez.** Se arma una tupla nueva con el máximo de cada campo; el primer campo (string) se deja vacío para respetar el tipo:
```python
maximos = rdd.reduce(lambda t1, t2: ("",
    t1[1] if t1[1] > t2[1] else t2[1],
    t1[2] if t1[2] > t2[2] else t2[2],
    t1[3] if t1[3] > t2[3] else t2[3]))
```

---

## Preguntas para repasar
1. ¿Por qué Spark es más rápido que Hadoop MapReduce?
2. Nombrá los componentes de la arquitectura de Spark y qué hace cada uno.
3. ¿Qué es una RDD? ¿Por qué es "resiliente"? ¿Qué significa que sea inmutable?
4. ¿Qué rol cumplen el driver, los workers y el SparkContext?
5. Diferencia entre transformación y acción, con ejemplos.
6. ¿Qué significa que Spark sea "perezoso"? ¿Cuándo se ejecuta el DAG y quién lo convierte en un plan físico?
7. ¿Por qué hay que tener cuidado con `collect()`?
8. ¿Qué condiciones tiene que cumplir la función que se le pasa a `reduce`?
