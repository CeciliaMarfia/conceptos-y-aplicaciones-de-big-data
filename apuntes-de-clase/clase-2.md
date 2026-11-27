# Clase 2 – Ecosistema Hadoop y paradigma MapReduce

> Temas: Hadoop y HDFS, ejecución de un job en Hadoop, el paradigma MapReduce, etapas map, shuffle, sort y reduce, y desarrollo con el emulador MRE.

---

## Hadoop
### Historia
- Google publicó en **2003** el diseño de su sistema de archivos distribuido (**GFS**) y en **2004** el del modelo **MapReduce**, que usaba para procesar grandes volúmenes de datos.
- A partir de esas ideas se desarrolló **Hadoop**, como proyecto open source. Desde **2006**, **Yahoo** impulsó su desarrollo, y ahí aparece **Hadoop MapReduce**.
- Hoy pertenece a **Apache** (Apache Hadoop).

### Qué es
- Un **framework** para procesar **grandes bases de datos en un ambiente distribuido**.
- Incluye un **sistema de archivos distribuido (HDFS)**.
- Es **tolerante a fallas**.
- Está diseñado para **procesamiento off-line (batch)**:
	- funciona con la idea de **"escribir una sola vez y leer muchas"**;
	- **no permite lectura aleatoria** (los datos se leen secuencialmente, completos);
	- **no permite procesamiento on-line**.
- **Se ejecuta donde están los datos:** en lugar de mover los datos hacia el programa, **lleva el programa a los nodos que tienen los datos**, porque mover terabytes por la red es mucho más caro que mover el código.

### Componentes
- **Common:** E/S, serialización, RPC.
- **HDFS:** file system distribuido.
- **Zookeeper:** coordinación de procesos.
- **MapReduce:** modelo de procesamiento de datos.
- **Pig:** lenguaje de scripting sobre MapReduce.
- **Cascading:** framework que simplifica el uso de MapReduce.
- **Hive:** lenguaje basado en SQL.

---

## HDFS (*Hadoop Distributed File System*)
Un **DFS (sistema de archivos distribuido)**:
- **Distribuye los archivos** entre varias computadoras.
- Da **transparencia** al usuario: se opera con todos los archivos del cluster como si fuera un único file system.
- Un mismo archivo puede estar guardado **en varias computadoras**.
- Hay varios DFS: **HDFS, HFTP, HSFTP, HAR, FTP, S3**. Hadoop tiene el suyo propio: **HDFS**.

**Cómo guarda los archivos:**
- Todos los archivos se dividen en **bloques del mismo tamaño** (**64 MB por defecto**, configurable).
- Los bloques pueden estar en **cualquier computadora** del cluster.
- Los bloques se **replican**, para optimizar el acceso y **recuperarse de fallas**: si se cae un nodo, el bloque sigue disponible en otro.

**Procesos del HDFS:**
| Proceso | Qué hace |
|---|---|
| **Namenode** | Maneja el **árbol del file system** y los **metadatos** de cada archivo y carpeta. **Sabe qué datanode tiene cada bloque.** Es el vínculo con el file system del SO |
| **Datanode** | **Lee y escribe los bloques** en el file system del SO de su nodo. **Crea, borra y replica** bloques |
| **Secondary namenode** | Hace **tareas auxiliares** del namenode |

---

## Ejecución de una aplicación en Hadoop
La administración de los procesos del cluster la hace **YARN** (MapReduce), con dos tipos de procesos:
- **JobTracker:** está en el **nodo master** y **maneja todos los trabajos** (jobs). Recibe los jobs de los clientes y **los distribuye** entre los nodos, teniendo en cuenta **el mapa del cluster** (dónde están los datos).
- **TaskTracker:** está en los demás nodos y **hace el procesamiento** de los datos: ejecuta la tarea asignada (map o reduce) y **reporta el progreso** al JobTracker.

![](img/ejecucion-job-mapreduce.png)

---

## El paradigma MapReduce
Es un **framework para distribuir tareas en múltiples nodos**, con el espíritu de **"escribir una vez y leer muchas"**.

**Ventajas:**
- Paralelización y distribución de tareas **automáticas**.
- **Escalable.**
- **Tolerante a fallos.**
- Monitoreo y seguridad.
- Flexibilidad de programación (Java, Python, C#, Ruby, C++).
- **Abstracción para el programador:** solo escribe dos funciones secuenciales (map y reduce); el framework se ocupa de la paralelización, la comunicación y la sincronización.

### Un cambio en la forma de pensar
MapReduce es también un **paradigma de programación**: hay que pensar cómo resolver el problema **sin tener acceso a todos los datos juntos**.

**Ejemplo: el promedio.** Secuencialmente:
```python
acum = 0
for d in datos:
    acum = acum + d
prom = acum / len(datos)
```
Pero si los datos están repartidos en muchos nodos, ninguno los tiene todos. Hay que **repensarlo**: **cada nodo suma y cuenta sus propios datos** (en paralelo) y después se combinan los resultados:
```python
acum = 0; n = 0
for nodo in cluster:
    acum = acum + nodo.acum
    n = n + nodo.n
promedio = acum / n
```
> No sirve promediar los promedios de cada nodo, porque cada uno puede tener una cantidad distinta de datos. Por eso cada nodo devuelve **la suma y la cantidad**.

### Las dos fases
- **Fase map:** los datos de entrada se procesan **uno a uno** y se transforman en un **conjunto intermedio** de datos. (En el promedio: cada nodo calcula su suma y su cantidad.)
- **Fase reduce:** se **reúnen los resultados intermedios** y se **reducen** a un conjunto resumido, que es el resultado final. (En el promedio: se suman las sumas y las cantidades y se divide.)

### Job
- La **unidad de trabajo** de MapReduce es el **job**, que se divide en una tarea **map** y una tarea **reduce**.
- Los clientes envían los jobs al **JobTracker**, que los distribuye entre los **TaskTrackers**.

---

## Etapas de un job: Map → Shuffle → Sort → Reduce
- **Map** y **reduce** son las que **programa el desarrollador**.
- **Shuffle** y **sort** son **internas** del framework:
	- **Shuffle:** **reparte** las tuplas intermedias para que **todas las de una misma clave vayan al mismo reducer**.
	- **Sort:** **ordena por clave** las tuplas que recibe cada reducer.

Todo trabaja con pares **<clave, valor>**:
```
<k1, v1> ──map──▶ list(<k2, v2>) ──shuffle y sort──▶ <k2, list(v2)> ──reduce──▶ list(<k3, v3>)
```

### Entrada de datos
- MapReduce se alimenta de **uno o más archivos**. En los archivos de texto plano, **cada línea es un dato** a procesar, y su clave es el **offset de la línea** dentro del archivo.
- Los archivos de entrada se dividen en **splits**, y **cada TaskTracker trabaja sobre un split**.

### Tarea map
- Se ejecutan **muchas instancias** de la tarea map, sobre distintas porciones del dataset.
- Se intenta que cada map trabaje sobre una **copia local** de los datos, para minimizar el tráfico. **Cada map solo ve una parte** del dataset.
- Lee pares `<k1, v1>` y produce una lista de **cero, uno o más** pares `<k2, v2>`:
```
<k1, v1> ➔ list(<k2, v2>)
```
- **k2** es un identificador que se elige según el problema y **sirve para agrupar los datos**.
- **Cada tupla se analiza de forma independiente** del resto.

**Promedio – map:**
```python
def map(k1, v1):
    values = v1.split()
    acum = 0
    for v in values:
        acum = acum + float(v)
    return (1, (acum, len(values)))
```
- La clave de entrada (k1) por lo general no se usa.
- La clave de salida es **un valor arbitrario (1)**, **igual para todos**, para que **todas las sumas parciales lleguen al mismo reduce**.
- El valor de salida es la tupla **(suma, cantidad)**.

### Tarea reduce
- Se ejecuta **después de shuffle y sort**.
- Lee pares `<k2, list(v2)>` y produce una lista de **cero o más** pares `<k3, v3>`:
```
<k2, list(v2)> ➔ list(<k3, v3>)
```
- Tiene **todos los valores de una clave**, así que puede hacer cualquier operación de "resumen".
- **Siempre hay que recorrer la lista `v2` con un `for`.**

**Promedio – reduce:**
```python
def reduce(k2, v2):
    acum = 0; n = 0
    for v in v2:              # todas las tuplas (suma, cantidad) de los maps
        acum = acum + v[0]
        n = n + v[1]
    return (k2, acum / n)
```

---

## Ejemplo: eventos POSITIVO, NEUTRO, NEGATIVO
Un dataset tiene en cada línea el resultado de un evento ("POSITIVO", "NEUTRO" o "NEGATIVO"). Se quiere saber **cuántos hay de cada tipo**.

**¿Qué pasa si se usa una única clave intermedia (`(1, v1)`)?** Todos los eventos irían **a un solo reduce**, que tendría que contar los tres tipos él solo: **se pierde el paralelismo**.

**Solución:** usar **el tipo de evento como clave intermedia**:
```python
def map(k1, v1):
    return (v1, 1)            # <POSITIVO, 1>, <NEGATIVO, 1>, ...

def reduce(k2, v2):
    n = 0
    for v in v2:
        n = n + 1
    return (k2, n)            # <POSITIVO, 11>
```
- Hay **3 claves**, así que pueden trabajar **3 reducers en paralelo**, uno por tipo de evento.
- El valor intermedio (el 1) no se usa realmente; es un valor arbitrario.

![](img/eventos-map-reduce.png)

---

## Desarrollo con el emulador MRE
En la cursada se usa un **emulador de MapReduce** provisto por la cátedra (`MRE.py`). Ejecuta jobs MapReduce, pero **no en un ambiente distribuido ni sobre un DFS**.
```python
from MRE import Job
```

### Lectura de archivos
Solo lee **archivos de texto plano**. **Cada línea** se convierte en una tupla para el map:
- **Si la línea tiene al menos un tabulador:** la **primera columna** es la clave (k1) y **el resto** es el valor (v1).
```
32893864	Ywjwg	10	3	1977	4174941     →  k1 = "32893864", v1 = "Ywjwg\t10\t3\t1977\t4174941"
```
- **Si no tiene tabuladores:** la clave es el **offset de la línea** dentro del archivo, y el valor es la **línea completa**.
```
0   FRAY BALTASAR
13  Fray Baltasar estaba perplejo ante su pupitre, ...
```

### WordCount
Cuenta cuántas veces aparece cada palabra de un texto.
```python
def fmap(key, value, context):
    words = value.split()
    for w in words:
        context.write(w, 1)

def fred(key, values, context):
    c = 0
    for v in values:
        c = c + 1
    context.write(key, c)

inputDir = root_path + "WordCount/input/"
outputDir = root_path + "WordCount/output/"
job = Job(inputDir, outputDir, fmap, fred)
success = job.waitForCompletion()
```
- `key` y `value` **siempre son strings**: hay que convertirlos para trabajar con números.
- Una invocación del map puede escribir **cero, una o más** tuplas, con **`context.write(k2, v2)`**.
- El reduce recibe una clave, la lista de sus valores y el context.
- **El directorio de salida lo vacía el propio emulador** al ejecutar el job.

---

## Preguntas para repasar
1. ¿Qué es Hadoop y para qué tipo de procesamiento está diseñado? ¿Qué significa "escribir una vez y leer muchas"?
2. ¿Por qué Hadoop lleva el procesamiento a donde están los datos?
3. ¿Cómo guarda los archivos HDFS? ¿Qué hacen el namenode y los datanodes?
4. ¿Qué rol cumplen el JobTracker y los TaskTrackers?
5. ¿Por qué MapReduce es también un cambio de paradigma? Explicalo con el promedio.
6. Describí las cuatro etapas de un job. ¿Cuáles programa el desarrollador?
7. ¿Qué reciben y qué producen el map y el reduce?
8. En el ejemplo de los eventos, ¿qué pasa si se usa una única clave intermedia?
9. ¿Cómo lee los archivos el emulador MRE?
