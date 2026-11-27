# Clase 11 – Spark Streaming

> Temas: micro-batch, DStreams, estructura de un programa de streaming, WordCount en streaming, persistencia entre ventanas con `updateStateByKey`, estructuras de control y entrenamiento on-line.

---

## Spark Streaming no es 100 % streaming
Por eficiencia y compatibilidad, Spark Streaming **corta el flujo en pequeños "chunks"** y procesa cada uno como un **pequeño proceso batch** (**micro-batch**).

```
flujo de datos ──▶ [Spark Streaming] ──▶ lotes de datos ──▶ [Spark Engine] ──▶ lotes procesados
```

**Fuentes de datos:** Apache Kafka, Apache Flume, Amazon Kinesis, Twitter, y sensores u otros dispositivos vía sockets TCP.

## DStream
En Spark, un stream se representa como un **stream discreto (DStream)**: **una secuencia de RDDs**.
- **Cada RDD es un snapshot** de todos los datos recolectados **durante un período de tiempo**, que después se procesa como un batch.
- El **intervalo de cada chunk** (micro-batch) es configurable. **El mínimo es de 500 ms.**
- **Cuanto más chico es el intervalo, más RDDs hay que crear**, lo que puede afectar el rendimiento del cluster.

![](img/dstream.png)

Spark Streaming **no trabaja directamente con la API de las RDDs**, sino con la de los **DStreams**. La mayoría de las transformaciones son las mismas (map, flatMap, filter, reduceByKey…), pero **se aplican a cada RDD del stream**, una vez por ventana.

---

## Estructura de un programa
```python
from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext

sc = SparkContext("local[2]", "My program")    # 1
ssc = StreamingContext(sc, 15)                 # 2
stream = ssc.textFileStream(PATH)              # 3

# transformaciones                             # 4

ssc.start()                                    # 5
ssc.awaitTermination()                         # 6
```
1. **SparkContext:** el contexto que representa al framework de Spark. `"local[2]"` es el modo de ejecución: **local y con 2 procesadores**. **Necesita al menos 2**: uno para **recibir** el stream y otro para **procesarlo**.
2. **StreamingContext:** se crea **a partir del SparkContext** y representa el procesamiento de streaming. El segundo parámetro es **la duración en segundos de la ventana** de recolección de datos (15 s).
3. **Conexión a la fuente:** en los ejercicios se leen **los archivos que se van creando en un directorio**. `stream` es un **DStream**.
4. **Procesamiento del flujo:** todas las transformaciones y salidas que **arman el DAG** a ejecutar.
5. **`ssc.start()`:** las transformaciones **no se ejecutan hasta dar la orden** al contexto del stream. `start` crea un **thread** que ejecuta el DAG **una y otra vez, indefinidamente**: una vez por cada ventana.
6. **`ssc.awaitTermination()`:** como el procesamiento corre en otro thread, el script principal **tiene que esperar** a que termine. Sin esta línea, **Python llegaría al final del script y terminaría**. El thread se detiene con Ctrl+C o con `kill`.

---

## Streaming WordCount
```python
counts = stream.flatMap(lambda line: line.split(" ")) \
               .map(lambda word: (word, 1)) \
               .reduceByKey(lambda a, b: a + b)
counts.pprint()
```
- Las transformaciones son **las mismas que en el WordCount batch**. La única diferencia es que se aplican a **las RDDs leídas del stream**.
- **`pprint()`** imprime el DStream resultante en consola. También se puede escribir en el HDFS o enviar a otra fuente de datos.

**Ejemplo:**
```
Chunk T1: "buen día vida, buen día mundo"     → buen 2, día 2, vida 1, mundo 1
Chunk T2: "un día en la vida del mundo"       → un 1, día 1, en 1, la 1, vida 1, del 1, mundo 1
```
Cada ventana se procesa **por separado**: el resultado de T2 **no incluye** lo contado en T1.

### Operaciones en DStreams
En un DStream, operaciones como `count()` o `reduce()` **no devuelven un valor al driver** como en las RDDs: devuelven **otro DStream**, que se calcula en cada ventana. Lo que hace que el DAG produzca un resultado visible son las **operaciones de salida**, como `pprint()` o `saveAsTextFiles()`.

---

## Persistencia entre ventanas
**Cada nuevo chunk sobrescribe el anterior.** Si queremos **acumular datos de una ventana a otra** (por ejemplo, un WordCount **total**), hay que **persistir** los DStreams necesarios. La persistencia se hace sobre **DStreams clave-valor**.

Hacen falta **dos cosas**:

**1. Crear un checkpoint:**
```python
ssc.checkpoint("buffer")
```
Crea en el HDFS un directorio (llamado "buffer" o cualquier nombre válido) donde Spark va guardando el estado de los DStreams persistidos.

**2. Actualizar el DStream con `updateStateByKey`:**
```python
def fUpdate(newValues, history):
    if history == None:
        history = 0
    if newValues == None:
        newValues = 0
    else:
        newValues = sum(newValues)
    return newValues + history

history = counts.updateStateByKey(fUpdate)
```
- `counts` es el DStream resultado del procesamiento (por ejemplo, el WordCount).
- **`fUpdate` se invoca por cada clave**, tanto las que llegaron en la última ventana como las que ya estaban persistidas:
	- **`newValues`:** una **lista** con los valores nuevos de esa clave en el último chunk. Puede ser nula o vacía, si la clave no apareció.
	- **`history`:** el **último valor persistido** para esa clave. Puede ser nulo, si la clave es nueva.
- Hay que hacer **todos los chequeos**, porque cualquiera de los dos puede no existir.
- **Lo que devuelve es el nuevo acumulado**: es lo que se persiste, y lo que llega como `history` en la próxima ventana.

**Ejemplo:**

*Chunk T1: "buen día vida, buen día mundo"*

| Key | newValues | history | return |
|---|---|---|---|
| buen | [2] | None | 2 |
| día | [2] | None | 2 |
| vida | [1] | None | 1 |
| mundo | [1] | None | 1 |

*Chunk T2: "que hermosa es la vida, que hermoso es el mundo"*

| Key | newValues | history | return |
|---|---|---|---|
| buen | None | 2 | 2 |
| día | None | 2 | 2 |
| vida | [1] | 1 | 2 |
| mundo | [1] | 1 | 2 |
| que | [2] | None | 2 |
| es | [2] | None | 2 |
| hermosa, la, hermoso, el | [1] | None | 1 |

![](img/updatestatebykey-ejemplo.png)

### ¿Conviene usar reduceByKey antes de updateStateByKey?
**Sí, conviene** (en un cluster; en una sola máquina da prácticamente lo mismo).
- **Con reduceByKey**, cada clave llega a `fUpdate` con **un solo valor ya sumado** (`que → [2]`). Esa suma se hizo **en paralelo**, reduciendo primero dentro de cada partición.
- **Sin reduceByKey**, llega con **la lista de todos los 1** (`que → [1, 1]`). El resultado es el mismo porque `fUpdate` hace `sum(newValues)`, pero **esa suma se hace dentro de `fUpdate`, de forma secuencial para cada clave**. Si la lista es muy grande, tarda mucho más y se pierde el paralelismo.

Si ya se aplicó reduceByKey, `newValues` tiene un solo elemento, y la función se puede simplificar con `newValues = newValues[0]`.

---

## Estructuras de control en Spark Streaming
El script principal **solo arma el DAG**, y el DAG se ejecuta **después de `ssc.start()`**, una vez por ventana. Por eso **no tienen sentido las estructuras de control** que dependen de los datos:

**if:**
```python
valor = stream.count()
if valor > 5:
    data = stream.map(lambda t: t * 2)
else:
    data = stream.map(lambda t: t / 2)
```
Genera **un nodo u otro** del DAG según una condición que **todavía no se evaluó**: `valor` es un DStream, no un número.

**for:**
```python
for i in range(100):
    stream = stream.map(lambda t: t * 2)
```
Genera **un DAG de 100 maps**, y en **cada ventana** se ejecutan los 100.

**while:**
```python
error = 1; tolerancia = 0.0001
while error > tolerancia:
    stream = stream.map(funcionMap)
    error = stream.reduce(funcReduc)
```
**Probablemente quede en un loop infinito**: el error no se conoce hasta que empieza la ejecución, y la ejecución empieza recién en `start()`, que nunca se alcanza.

---

## Entrenamiento on-line
Un modelo de machine learning que **aprende continuamente** del flujo:
- Con los **ejemplos etiquetados** que van llegando se **entrena y refina** el modelo.
- Con los **ejemplos no etiquetados** se hacen **predicciones**.

Se implementa con **dos scripts que se ejecutan por separado**:
1. **Entrenamiento:** obtiene y refina el modelo continuamente. Como el modelo se guarda en un DStream, **se puede persistir en el HDFS**.
2. **Predictor:** **lee el modelo del HDFS** y lo usa para hacer las predicciones.

---

## Resumen
- **No hay que usar estructuras de control** que dependan de los datos del stream.
- El script principal **solo debería armar el DAG**. El DAG se ejecuta permanentemente en un `while(True)` interno de Spark, después de invocar `start` del StreamingContext.
- **Toda información que se quiera guardar entre ventanas** tiene que persistirse con **`updateStateByKey`** (y un checkpoint).

---

## Preguntas para repasar
1. ¿Por qué se dice que Spark Streaming no es 100 % streaming?
2. ¿Qué es un DStream? ¿Qué pasa si el intervalo de la ventana es muy chico?
3. Explicá cada línea de la estructura de un programa de streaming. ¿Por qué `local[2]`? ¿Para qué sirve `awaitTermination`?
4. ¿Qué hace falta para acumular resultados entre ventanas?
5. ¿Qué reciben y qué devuelven los parámetros de la función de `updateStateByKey`?
6. ¿Conviene aplicar reduceByKey antes de updateStateByKey? ¿Por qué?
7. ¿Por qué no se pueden usar if, for o while que dependan de los datos del stream?
8. ¿Cómo se organiza un entrenamiento on-line?
