# Respuestas de repaso

## Clase 4 – Problemas iterativos y parametrización
Ver [Clase 4](clase-4.md).

### 1. ¿Por qué MapReduce necesita un job por iteración? ¿Quién controla el ciclo?
Un job MapReduce es un **único recorrido** de los datos: lee la entrada, hace map, shuffle y reduce, y **escribe la salida**. No tiene forma de "volver a empezar" con los resultados que acaba de producir. Un algoritmo iterativo necesita usar el resultado de un paso como entrada del siguiente, así que cada paso tiene que ser **un job distinto**.

El ciclo lo controla el **driver** (el programa principal): lanza un job, espera a que termine (`waitForCompletion`), **lee su salida**, evalúa la condición de fin y, si hay que seguir, lanza otro job con los nuevos valores.

**Desventaja:** cada iteración **escribe y vuelve a leer del disco** (HDFS), lo que es lento. Es una de las razones por las que surge Spark, que mantiene los datos en memoria entre iteraciones.

### 2. Explicá el método de Jacobi y su condición de fin.
Es un método iterativo para resolver **sistemas de ecuaciones lineales cuadrados**:
1. En cada ecuación se **despeja una incógnita distinta**.
2. Se arranca con **valores arbitrarios** para todas las incógnitas.
3. En cada iteración se calculan **todas** las incógnitas nuevas usando **solo los valores de la iteración anterior**.
4. **Condición de fin:** se detiene cuando la diferencia entre dos iteraciones consecutivas, (X_{i+1}-X_i)² + (Y_{i+1}-Y_i)² + …, es **menor a un error preestablecido**.

Ejemplo de clase: arrancando en (1, 2, 3), la primera iteración da (8,5; -3,6; 2,5), con diferencia 56,25 + 31,36 + 0,25 = **87,86**. Con error 0,01, converge en la iteración 39.

### 3. ¿Qué hacen el map y el reduce en la implementación de Jacobi? ¿Por qué el reduce es la identidad?
- **Map:** cada invocación recibe **una ecuación** (`<var_i, t_i, c_1 … c_N>`) y calcula el **nuevo valor de esa incógnita**: t_i + Σ c_j · x_j, con los valores x_j de la iteración anterior. Emite `<var_i, nuevo_valor>`. El truco es usar el vector `(1, x_1, …, x_N)` para multiplicarlo directamente por `(t_i, c_1, …, c_N)`.
- **Reduce:** como hay **exactamente una ecuación por incógnita**, a cada clave le llega **un solo valor**. No hay nada que combinar: solo lo **escribe**. Por eso es la identidad.

### 4. ¿Cuál es el problema al pasar de una iteración a la siguiente y cómo lo resuelve la parametrización?
Si los valores de las incógnitas están **escritos fijos en el código del map**, todos los jobs calcularían siempre la primera iteración. Hay que **hacerles llegar a los mappers los valores nuevos** en cada iteración, y garantizar que **todas** las ecuaciones de una iteración usen **los mismos** valores (los de la iteración anterior).

La **parametrización** lo resuelve: el driver lee la salida del job, arma el nuevo vector de valores y lo **envía como parámetro** al próximo job. Todos los TaskTrackers reciben **la misma copia**, así que todas las ecuaciones usan los mismos valores.

### 5. ¿Cómo se pasan y cómo se leen los parámetros en el emulador MRE?
- **Se pasan** en el driver, con `job.setParams(diccionario)`, antes de `waitForCompletion()`. Ej.: `job.setParams({"incognitas": [1, 1, 2, 3]})`.
- **Se leen** dentro del map o del reduce, accediendo al **context** como diccionario. Ej.: `context["incognitas"]` o `context["min_len"]`.

---

## Clase 5 – Operaciones clásicas con MapReduce
Ver [Clase 5](clase-5.md).

### 1. ¿Qué emite el map y qué hace el reduce en un group by, en un filtro y en una proyección?
| Operación | Map | Reduce |
|---|---|---|
| **Group by** (`SUM(Saldo) GROUP BY ID_Cliente`) | `<ID_Cliente, Saldo>`: **la clave es el campo de agrupamiento** | **Suma** (o cuenta, promedia…) los valores de cada clave |
| **Filtro** (`WHERE Cuotas = 36`) | **Solo emite las tuplas que cumplen la condición** | **Escribe** lo que recibe; el trabajo ya lo hizo el map |
| **Proyección** (`SELECT Apellido, Nombre`) | `<Apellido + Nombre, None>`: la clave son las columnas proyectadas | Escribe **una tupla por cada valor** de la lista (puede haber clientes con el mismo nombre) |

### 2. ¿Qué cambia en el reduce cuando la proyección tiene DISTINCT?
Escribe **una sola tupla por clave**, en lugar de una por cada valor. El agrupamiento por clave del shuffle ya junta todos los repetidos en una misma invocación de `reduce`, así que basta con escribir la clave una vez para eliminar los duplicados.

### 3. ¿Por qué hay que etiquetar los valores en un join? ¿Cuándo hace falta un map por tabla?
- **Etiquetar:** al reduce le llegan juntas las tuplas de las dos tablas con la misma clave, pero **MapReduce no garantiza el orden** de la lista: `values[0]` puede ser la caja o el préstamo. Si se concatenan sin saber cuál es cuál, las columnas quedan en distinto orden según la clave. Cada map agrega un identificador ("CA" o "P") para que el reduce sepa de qué tabla viene cada valor.
- **Un map por tabla:** cuando **mirando la tupla no se puede saber de qué tabla viene**. En ese caso, cada tabla se lee desde **un directorio distinto**, con **su propio map** (en MRE, `job.addInputPath(dir, fmap)`), y cada map sabe qué tabla procesa.

### 4. ¿Cómo se resuelve un join 0 a 1? ¿Y uno 1 a n?
- **0 a 1** (caja – préstamo): el reduce recorre los valores, separa la caja y el préstamo según la etiqueta, y **solo escribe si encontró un préstamo** (`if prestamo != None`). Así se respeta el INNER JOIN: las cajas sin préstamo no aparecen.
- **1 a n** (cliente – cajas): hay que escribir **una tupla por caja**, concatenada con el cliente, pero **no se sabe en qué posición llega el cliente**. Se resuelve personalizando el shuffle y el sort:
	- **clave compuesta** `("C" o "CA", ID_Cliente)`,
	- **comparador de shuffle** que compara **solo el ID**: el cliente y sus cajas van al mismo reducer,
	- **comparador de sort** que pone **"C" antes que "CA"**: el cliente llega **primero**.

	Así, el reduce toma `values[0]` como el cliente y recorre el resto escribiendo una tupla por caja.

### 5. ¿Qué hacen las etapas de shuffle y sort, y para qué se personalizan sus comparadores?
- **Shuffle:** **reparte las claves entre los reducers**, garantizando que **todas las tuplas de una misma clave vayan al mismo reducer**.
- **Sort:** **ordena por clave** las tuplas que recibe cada reducer.
- **Personalizar los comparadores** permite cambiar qué se considera "la misma clave" para el reparto, y en qué orden llegan los valores. En el join 1 a n se usa para que el cliente y sus cajas lleguen juntos (shuffle por ID) y **el cliente primero** (sort por etiqueta). Otros ejemplos: agrupar palabras por su primera letra u ordenarlas por longitud.

Los comparadores devuelven **0** si las claves son iguales, **-1** si la primera es menor y **1** si es mayor.

### 6. ¿Por qué no se puede resolver la consulta compleja en un único job?
Porque la consulta necesita **agrupar por claves distintas**: el join cajas–préstamos agrupa por **ID_Caja**, el join con clientes por **ID_Cliente** y el conteo por **año de nacimiento**. Un job tiene **una sola etapa de shuffle**, que agrupa por **una** clave, así que hacen falta al menos tantos jobs como agrupamientos distintos.

Lo que sí se puede es **fusionar operaciones** dentro de los jobs: los filtros se hacen en el map del join, y el HAVING (count > 50) en el reduce del group by.

---

## Clase 6 – Spark
Ver [Clase 6 - Spark](clase-6-spark.md).

### 1. ¿Por qué Spark es más rápido que Hadoop MapReduce?
Porque está **optimizado para trabajar en RAM**. MapReduce **escribe a disco** (HDFS) el resultado de cada job, y el siguiente vuelve a leerlo, lo que es muy costoso en algoritmos iterativos o con muchos pasos. Spark **mantiene los datos en memoria** entre operaciones y solo baja a disco cuando hace falta. Además, gracias a la **evaluación perezosa**, ve el DAG completo y lo **optimiza** antes de ejecutarlo. Según benchmarks, es hasta **100 veces más rápido**.

### 2. Nombrá los componentes de la arquitectura de Spark y qué hace cada uno.
- **Spark core:** el núcleo. Maneja las RDDs, las funciones básicas y el **scheduling** de tareas en el cluster.
- **Spark SQL:** trabajo con **datos estructurados** (con esquema), usando SQL. Soporta Hive, ODBC y JDBC.
- **Spark streaming:** procesamiento de **flujos de datos** (integración con Flume y Kafka).
- **MLlib:** **machine learning** (clasificación, regresión, clustering).
- **GraphX:** análisis de **grafos**.

Todo corre sobre un gestor de cluster: **local (PC), Hadoop YARN, Apache Mesos o Amazon EC2**.

### 3. ¿Qué es una RDD? ¿Por qué es "resiliente"? ¿Qué significa que sea inmutable?
Una **RDD (*Resilient Distributed Dataset*)** es un **conjunto de datos distribuido** en la **memoria** de los nodos del cluster, dividido en **particiones** que se procesan en paralelo.
- **Resiliente:** Spark **registra las operaciones** que generaron cada RDD (su *lineage*, el DAG). Si se pierde una partición porque falla un nodo, **la recalcula** repitiendo esas operaciones. Esa tolerancia a fallas se logra sin replicar todos los datos.
- **Inmutable:** una RDD **no se puede modificar**. Cada transformación **genera una RDD nueva**. Esto es lo que hace posible el lineage: como las RDDs de origen no cambian, siempre se puede reconstruir un resultado.

### 4. ¿Qué rol cumplen el driver, los workers y el SparkContext?
- **Driver:** el programa principal, que corre en el **master**. Arma el DAG y **envía las operaciones** a los nodos del cluster. Ahí se ejecuta el script de Python.
- **Workers:** los nodos esclavos. Cada uno tiene **executors** que **ejecutan las tareas** sobre las particiones que tiene ese nodo.
- **SparkContext:** el objeto que **conecta el driver con el cluster**. Es el que **crea y maneja las RDDs** (`sc.textFile`, `sc.parallelize`), los acumuladores y las variables broadcast.

### 5. Diferencia entre transformación y acción, con ejemplos.
- **Transformación:** crea **una RDD nueva** a partir de otra. **No se ejecuta en el momento**: solo agrega un paso al DAG. Ej.: `map`, `filter`, `flatMap`, `union`, `distinct`, `reduceByKey`, `join`.
- **Acción:** **calcula un resultado** y lo **devuelve al driver**, o **guarda la RDD**. **Dispara la ejecución del DAG.** Ej.: `count`, `first`, `take`, `top`, `collect`, `reduce`, `saveAsTextFile`.

### 6. ¿Qué significa que Spark sea "perezoso"? ¿Cuándo se ejecuta el DAG y quién lo convierte en un plan físico?
Significa que **las transformaciones no se ejecutan cuando se escriben**: Spark solo **va armando el DAG** (el lineage). El DAG **se ejecuta recién cuando se invoca una acción**. En ese momento, el SparkContext llama al **DAGScheduler**, que **transforma el DAG en un plan de ejecución físico** (stages y tareas) y lo **distribuye** entre los nodos. Al ver el DAG completo antes de ejecutar, Spark puede **optimizarlo**.

### 7. ¿Por qué hay que tener cuidado con `collect()`?
Porque **trae todo el contenido de la RDD al driver**. Con Big Data, la RDD puede ser enorme y **no entrar en la memoria del driver**: el programa se cae o se vuelve lentísimo. Además, se pierde el paralelismo, porque el driver procesa los datos de forma secuencial. Conviene usar `take`, `top`, `count` o `saveAsTextFile`, o reducir primero la RDD.

### 8. ¿Qué condiciones tiene que cumplir la función que se le pasa a `reduce`?
- Recibe **dos tuplas** y devuelve **una tupla del mismo tipo** (porque el resultado se vuelve a combinar con otras tuplas).
- Tiene que ser **asociativa y conmutativa**: Spark reduce cada partición en paralelo y después combina los resultados parciales **en cualquier orden**. Por ejemplo, la suma y el máximo sirven; la resta no.

---

## Clase 7 – Persistencia, aggregate, ByKey y particionado
Ver [Clase 7 - Spark](clase-7-spark.md).

### 1. ¿Por qué Spark no guarda las RDDs intermedias? ¿Cuándo conviene persistir una RDD?
Guardar todos los estados intermedios sería un **mal uso de la memoria**: la mayoría se usa una sola vez. El costo es que **cada acción recalcula el DAG desde el principio**.

Conviene **persistir** una RDD cuando **se va a usar en más de una acción** (y sobre todo si depende de muchas otras). Así se calcula una vez y las siguientes acciones la reutilizan. También en algoritmos iterativos, para que cada iteración no recalcule toda la cadena.

### 2. Compará las tres soluciones para calcular máximo, mínimo y promedio.
| Solución | Cómo | Ventaja | Desventaja |
|---|---|---|---|
| **1. Varios reduce** | 3 `reduce` + 1 `count` | Simple | **4 acciones**: recorre (y recalcula) la RDD 4 veces. Habría que persistirla |
| **2. map + reduce** | `map` a `(x, x, x, 1)` y un `reduce` | **Una sola acción**; no hace falta persistir | **Cuadruplica el volumen** de datos (4 campos por valor) |
| **3. aggregate** | Valor cero + función f + función g | Una sola acción **y sin agrandar la RDD** | Más difícil de escribir |

### 3. Explicá los tres parámetros de `aggregate` y qué debe cumplir el valor cero.
1. **Valor cero:** el **valor inicial del acumulador**, con el formato del resultado ("resumido"). Debe ser **neutro** para cada operación: un número muy chico para el máximo, uno muy grande para el mínimo (9999 en el ejemplo) y 0 para las sumas y cantidades. Se usa como punto de partida en **cada partición**, así que no puede alterar el resultado.
2. **Función f(t1, v) → t3:** combina un **resultado parcial** con **una tupla original** de la RDD. Se aplica **dentro de cada partición**.
3. **Función g(t1, t2) → t3:** combina **dos resultados parciales** (los de distintas particiones).

### 4. Diferencia entre `reduce` y `reduceByKey`. ¿Por qué se prefiere `reduceByKey` a `groupByKey`?
- **`reduce`** es una **acción**: reduce **toda la RDD** a **un único valor**, que vuelve al driver.
- **`reduceByKey`** es una **transformación**: reduce **los valores de cada clave por separado** y devuelve **una RDD** con una tupla por clave.

**reduceByKey vs. groupByKey:** `reduceByKey` **reduce primero dentro de cada partición** (como un combiner de MapReduce) y por la red viaja **un solo valor por clave y partición**. `groupByKey` envía **todos** los valores por la red para armar las listas, sin reducir nada. Por eso es **muy costoso**, y además puede generar listas que no entran en memoria.

### 5. ¿Qué devuelve un join si una clave aparece varias veces en ambas RDDs? ¿En qué se diferencia de cogroup?
- **join:** devuelve **todas las combinaciones**. Si una clave aparece 2 veces en una RDD y 2 en la otra, el resultado tiene **4 tuplas** `(clave, (valor1, valor2))`. Es un **inner join**: las claves que están en una sola RDD **no aparecen**.
- **cogroup:** devuelve **una sola tupla por clave**, con **dos listas**: todos los valores de la primera RDD y todos los de la segunda. **Incluye también las claves que están en una sola RDD** (con una lista vacía). Combina el join con un groupBy.

### 6. ¿Qué diferencia hay entre `map` y `flatMap`?
- **`map`:** **una tupla de entrada → exactamente una tupla de salida**. Si la función devuelve una lista, esa lista queda como **una sola tupla**.
- **`flatMap`:** la función devuelve **una lista**, y **cada elemento** se convierte en **una tupla** del resultado. Una tupla de entrada puede generar 0, 1 o muchas.
- **Ejemplo:** con `line.split()`, `map` da una RDD de **listas de palabras** (una por línea); `flatMap` da una RDD de **palabras sueltas**.

### 7. Explicá paso a paso el WordCount en Spark.
```python
sc.textFile("WordCount")                  # RDD: una tupla por línea
  .flatMap(lambda t: t.split())           # una tupla por palabra
  .map(lambda t: (t, 1))                  # (palabra, 1)
  .reduceByKey(lambda a, b: a + b)        # (palabra, cantidad): suma por clave
  .map(lambda t: (t[1], t[0]))            # (cantidad, palabra): para ordenar por cantidad
  .top(20)                                # acción: las 20 más usadas
```
Las primeras cinco operaciones son transformaciones y solo arman el DAG. `top` es la acción que lo ejecuta.

### 8. Transformaciones narrow vs. wide. ¿Cómo se relacionan con los stages?
- **Narrow (estrechas):** cada partición del resultado depende de **una sola** partición de origen, así que **no hay que mover datos entre nodos**. Ej.: map, filter.
- **Wide (amplias):** cada partición del resultado depende de **muchas** particiones de origen, así que **hay que redistribuir los datos (shuffle)**. Ej.: groupByKey, reduceByKey, join, distinct.
- **Stages:** el DAGScheduler **corta el DAG en una transformación wide**. Dentro de un stage, las transformaciones narrow se encadenan sobre la misma partición sin mover datos; entre stages hay un shuffle. Como el shuffle es lo más costoso, conviene **maximizar las narrow y minimizar las wide**.

### 9. ¿Para qué sirve co-particionar dos RDDs? Diferencia entre repartition y coalesce.
- **Co-particionar** (por ejemplo, con `partitionBy` usando el mismo particionador) hace que **las mismas claves de las dos RDDs queden en el mismo nodo**. Así, **el join se ejecuta como una transformación narrow**: cada nodo combina sus propias claves **sin shuffle**. Conviene **persistir** la RDD particionada para no rehacer el particionado en cada acción.
- **`repartition(n)`:** cambia la cantidad de particiones, **aumentándola o disminuyéndola**, con un shuffle completo.
- **`coalesce(n)`:** **solo puede disminuirla**, pero es **más eficiente**: junta particiones evitando el shuffle completo.

---

## Clase 8 – Acumuladores, broadcast y más transformaciones
Ver [Clase 8 - Spark](clase-8-spark.md).

### 1. ¿Por qué una variable global que se modifica dentro de un `map` no cambia su valor en el driver?
Porque la función del `map` **la ejecutan los workers**, no el driver. Spark **envía a cada executor una copia** de la función **y de las variables que usa**. Cada worker modifica **su propia copia** (uno puede llegar a 8 y otro a 5), pero **esos cambios no vuelven al driver**: la variable del driver queda en su valor inicial. Además, por la evaluación perezosa, el map ni siquiera se ejecuta hasta que haya una acción.

### 2. ¿Qué es un acumulador? ¿Quién puede sumar y quién puede leer su valor? ¿Por qué hay que forzar una acción?
Es una **variable especial de Spark** para llevar un **acumulado global** entre todos los nodos. Se crea desde el SparkContext: `errores = sc.accumulator(0)`.
- **Suman los workers:** cada nodo lleva su acumulado parcial, y **solo puede sumarle valores** con `+=`.
- **Lee el driver:** con `errores.value`, que hace el **merge** (la suma) de todos los parciales.
- **Forzar una acción:** los incrementos están dentro de una transformación (lazy). Hasta que no se ejecuta una acción (por ejemplo, `count()`), el map no corre y el acumulador sigue en 0.

Su uso principal es el **debugging** (por ejemplo, contar líneas con errores).

### 3. ¿Qué diferencia hay entre reasignar la misma RDD en un ciclo y usar otra variable?
- **Reasignar** (`data = data.map(...)`): cada iteración se aplica sobre **el resultado de la anterior**. El DAG queda como una **cadena** de 5 pasos encadenados. Es lo que se quiere en un algoritmo iterativo.
- **Otra variable** (`data2 = data.map(...)`): cada iteración parte **siempre de `data`** (la original). Se arman **ramas independientes** y no hay avance: el resultado final es como si se hubiera hecho **una sola** iteración.

### 4. ¿Por qué conviene persistir en un algoritmo iterativo que ejecuta una acción en cada vuelta?
Porque **cada acción ejecuta el DAG completo desde el principio**. Sin persistir, el `reduce` de la iteración *k* recalcula los *k* maps anteriores desde la lectura del archivo, y el costo **crece en cada vuelta**. Con `persist()`, el resultado de cada iteración **queda guardado**, y la siguiente solo calcula **un paso más**.

### 5. ¿Qué es una variable broadcast y en qué se diferencia de un acumulador?
Una **variable broadcast** es un valor que el driver **envía de forma eficiente a todos los nodos** (una vez por nodo, no una vez por tarea). Se crea con `bc = sc.broadcast(valor)` y se lee con `bc.value`. Puede ser cualquier estructura, y **Spark garantiza que todos los nodos acceden al mismo valor**.

| | Broadcast | Acumulador |
|---|---|---|
| Dirección | **Driver → workers** | **Workers → driver** |
| Workers | **Solo leen** | **Solo suman** |
| Driver | Lo crea con su valor | Lee el total con `.value` |
| Uso típico | Compartir datos de consulta (tablas, parámetros) | Contadores, debugging |

### 6. En la sumatoria de 1 a 5 con broadcast, ¿qué se imprime sin y con `persist(); count()`? ¿Cómo se soluciona?
- **Sin persist:** cada map suma el valor de su iteración y se obtiene **15** (0 → 1 → 3 → 6 → 10 → 15).
- **Con `rdd.persist(); rdd.count()` en cada vuelta:** según la cátedra, todos los maps terminan usando **el último broadcast (5)**, y se imprime **25** (0 → 5 → 10 → 15 → 20 → 25).
- **El problema de fondo:** la función lambda lee `bc`, una variable **del driver que cambia en cada iteración**. El valor que usa depende de **cuándo se ejecuta realmente** el DAG.
- **Solución:** que el valor **forme parte de los datos**. En cada iteración se crea una RDD con el valor (`sc.parallelize([i+1])`), se combina con `cartesian` y se suma con un `map`: `rdd = rdd.cartesian(rdd_temp).map(lambda v: v[0] + v[1])`. Así se obtiene **15**.

### 7. ¿Para qué sirve `mapPartitions`?
Para trabajar **con todas las tuplas de una partición a la vez**: la función recibe un **iterador** con las tuplas de la partición y devuelve una **lista** de tuplas. Es útil cuando hay que **acceder a recursos costosos** (bases de datos, servicios web): se abre **una conexión por partición** en lugar de una por tupla. También sirve para calcular **resúmenes por partición** (por ejemplo, la suma y la cantidad de cada una).

### 8. ¿Cuándo se puede usar `zip`? Diferencia entre `zipWithIndex` y `zipWithUniqueId`.
- **zip:** junta dos RDDs **tupla a tupla** (sin join) cuando tienen **el mismo número de particiones y la misma cantidad de tuplas en cada una**. Es seguro cuando ambas vienen **de la misma RDD** (por ejemplo, dos `map` distintos sobre `clientes`).
- **zipWithIndex:** agrega a cada tupla su **número de fila**, con **índices consecutivos** de 0 a n-1. Necesita saber cuántas tuplas tiene cada partición anterior (más costoso).
- **zipWithUniqueId:** agrega un **ID único**, pero **sin garantía de que sea consecutivo**. Es **más eficiente**, porque cada partición genera sus IDs sin depender de las demás.

---

## Clase 9 – Spark SQL, MLlib y GraphX
Ver [Clase 9 - Spark SQL](clase-9-spark-sql.md).

### 1. ¿Qué es Spark SQL y qué ventaja tiene sobre trabajar con RDDs?
Es la **interfaz de Spark para datos estructurados** (con esquema). Permite usar **SQL** para seleccionar, filtrar, agrupar y hacer joins, y cargar datos de JSON, Hive, Parquet, ODBC o JDBC. **Ventaja:** los campos **tienen nombre y tipo**, así que el código es mucho más legible que acceder por posición (`t[1][0][0]`). Además, se integra fácilmente con Python, Scala o Java, y las consultas se ejecutan **en paralelo** igual que las operaciones sobre RDDs.

### 2. ¿Qué es un DataFrame? ¿Por qué es distribuido?
Es una **RDD con esquema**: tuplas con **campos nombrados y tipados** (objetos `Row`). Es **distribuido** porque es **una abstracción de una RDD**: por debajo sigue particionado entre los nodos del cluster. Por eso también se le pueden aplicar las funciones de las RDDs (a través de `.rdd`).

### 3. ¿Cómo se crea un DataFrame a partir de una RDD? ¿Y desde un archivo JSON?
- **Desde una RDD:** se transforma cada tupla en un **`Row`** con los campos nombrados (`Row(id=..., nombre=...)`) y se llama a `sqlContext.createDataFrame(rdd)`.
- **Desde JSON:** `sqlContext.jsonFile("archivo")` devuelve **directamente** un DataFrame, porque el esquema ya está en los datos.

### 4. ¿Qué hay que hacer para poder usar un DataFrame en una consulta SQL? ¿Qué devuelve la consulta?
Hay que **registrarlo como tabla** con un nombre: `clienteDF.registerTempTable("Cliente")`. Después se consulta con `sqlContext.sql("SELECT … FROM Cliente …")`. La consulta **devuelve otro DataFrame**, que a su vez se puede registrar como tabla y usar en otras consultas.

### 5. ¿Qué diferencia hay entre una función window y un GROUP BY? Diferencia entre `rangeBetween` y `rowsBetween`.
- **GROUP BY** devuelve **una fila por grupo** (se pierden las filas individuales).
- **Window** agrega **una columna nueva a cada fila**, calculada sobre su grupo o ventana (por ejemplo, el mínimo de su país o su posición en el ranking), **conservando todas las filas**. También permite acceder a las filas anteriores o siguientes (`lag`, `lead`).
- **`rowsBetween(-2, 2)`:** la ventana se define **por posición**: 2 filas antes y 2 después.
- **`rangeBetween(0, 3)`:** la ventana se define **por valor** del campo de orden: las filas cuyo valor está entre el actual y el actual + 3.

### 6. ¿Qué es una UDF y cómo se registra para usarla en SQL?
Una **UDF (*User Defined Function*)** es una **función propia** (escrita en Python) que se usa dentro de una consulta SQL o de operaciones con DataFrames. Para usarla en SQL, se **registra en el SQLContext** con un nombre y **el tipo de retorno**: `sqlContext.udf.register("validarEnSQL", validar, BooleanType())`. Para usarla con DataFrames, se envuelve con `udf(funcion, BooleanType())`.

### 7. ¿Por qué los algoritmos de machine learning se benefician de Spark?
Porque son **iterativos**: dan **muchas pasadas sobre los mismos datos** hasta converger. En MapReduce, cada pasada sería un job que lee y escribe a disco. Spark **mantiene los datos en memoria** (y se pueden persistir), así que cada iteración es mucho más rápida. **MLlib** ofrece esos algoritmos ya implementados para ejecutarse de forma distribuida.

---

## Clase 11 – Spark Streaming
Ver [Clase 11](clase-11.md).

### 1. ¿Por qué se dice que Spark Streaming no es 100 % streaming?
Porque no procesa cada dato apenas llega: **corta el flujo en pequeños "chunks"** (ventanas de tiempo) y procesa cada uno como un **pequeño batch (micro-batch)**. Lo hace por **eficiencia** y por **compatibilidad**: así reutiliza todo el motor de RDDs de Spark.

### 2. ¿Qué es un DStream? ¿Qué pasa si el intervalo de la ventana es muy chico?
Un **DStream (stream discreto)** es **una secuencia de RDDs**, donde **cada RDD es un snapshot** de los datos recolectados durante una ventana de tiempo. El intervalo mínimo es de **500 ms**. **Cuanto más chico es el intervalo, más RDDs hay que crear y procesar**, lo que agrega overhead y puede **afectar el rendimiento** del cluster.

### 3. Explicá cada línea de la estructura de un programa de streaming. ¿Por qué `local[2]`? ¿Para qué sirve `awaitTermination`?
1. `sc = SparkContext("local[2]", ...)`: contexto de Spark, en modo local con **2 procesadores**. Hacen falta **al menos 2**: uno **recibe** el stream y otro lo **procesa**.
2. `ssc = StreamingContext(sc, 15)`: contexto de streaming, con ventanas de **15 segundos**.
3. `stream = ssc.textFileStream(PATH)`: conexión a la fuente (los archivos nuevos de un directorio). Devuelve un DStream.
4. Transformaciones: **arman el DAG** (no se ejecutan todavía).
5. `ssc.start()`: arranca un **thread** que ejecuta el DAG **indefinidamente**, una vez por ventana.
6. `ssc.awaitTermination()`: el script principal **espera** a ese thread. Sin esta línea, **Python llega al final del script y termina** el programa.

### 4. ¿Qué hace falta para acumular resultados entre ventanas?
Por defecto, **cada chunk sobrescribe al anterior**. Para acumular hacen falta **dos cosas**:
1. **Un checkpoint:** `ssc.checkpoint("buffer")`, un directorio en el HDFS donde Spark guarda el estado.
2. **`updateStateByKey(fUpdate)`** sobre un DStream **clave-valor**, con una función que combine los valores nuevos con el acumulado.

### 5. ¿Qué reciben y qué devuelven los parámetros de la función de `updateStateByKey`?
La función se invoca **por cada clave** (las nuevas y las que ya estaban persistidas):
- **`newValues`:** una **lista** con los valores nuevos de esa clave en la última ventana. Puede ser **nula o vacía** si la clave no apareció.
- **`history`:** el **último valor persistido** para esa clave. Puede ser **nulo** si la clave es nueva.
- **Devuelve** el **nuevo acumulado**, que se persiste y llega como `history` en la próxima ventana.

Hay que **chequear los dos parámetros**, porque cualquiera puede no existir.

### 6. ¿Conviene aplicar reduceByKey antes de updateStateByKey? ¿Por qué?
**Sí, conviene** (en un cluster; en una sola máquina da prácticamente lo mismo). Con `reduceByKey`, la suma de cada clave se hace **en paralelo** (reduciendo primero en cada partición), y `fUpdate` recibe **un solo valor** por clave. Sin `reduceByKey`, `fUpdate` recibe **la lista con todos los 1** y hace la suma **de forma secuencial** dentro de la función. Si la lista es muy grande, tarda mucho y se pierde el paralelismo. El resultado es el mismo; lo que cambia es el rendimiento.

### 7. ¿Por qué no se pueden usar if, for o while que dependan de los datos del stream?
Porque **el script solo arma el DAG**, que se ejecuta **después de `ssc.start()`**, una vez por ventana. Cuando se evalúa el `if` o el `while`, **los datos todavía no existen**: `stream.count()` es un DStream, no un número.
- Un **if** elige un nodo u otro del DAG según una condición que **aún no se evaluó**.
- Un **for** genera un DAG con **todos** los pasos repetidos (100 maps que se ejecutan en cada ventana).
- Un **while** que depende de un resultado **probablemente quede en un loop infinito**, porque el resultado no se conoce hasta que empieza la ejecución, y la ejecución empieza en `start()`, que nunca se alcanza.

### 8. ¿Cómo se organiza un entrenamiento on-line?
Con **dos scripts que se ejecutan por separado**:
1. **Entrenamiento:** recibe el flujo de **ejemplos etiquetados** y **refina el modelo continuamente**. El modelo se guarda en un DStream y **se persiste en el HDFS**.
2. **Predictor:** **lee el modelo del HDFS** y lo usa para hacer **predicciones** sobre los ejemplos **no etiquetados**.
