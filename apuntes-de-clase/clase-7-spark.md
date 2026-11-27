# Clase 7 – Spark: persistencia, aggregate, pares clave-valor y particionado

> Temas: persistencia, más transformaciones y acciones (aggregate, ByKey, join, cogroup, flatMap), WordCount, transformaciones narrow y wide, stages y optimización de particiones.

---

### Persistencia
Spark **no guarda las RDDs intermedias**: guardar todos los estados intermedios sería un mal uso de la memoria. Pero esto tiene una consecuencia: **cada vez que se ejecuta una acción, el DAG se recalcula desde el principio** (desde la lectura del archivo).

Cuando una RDD (que depende de muchas otras) se va a usar en **más de una operación** (más de una acción), conviene **persistirla**: así queda guardada después de calcularla la primera vez, y las acciones siguientes la reutilizan en lugar de recalcular todo el DAG.

Spark tiene distintos tipos de persistencia según la necesidad: **en memoria, en disco o en ambas**.

```python
rdd = rdd.persist()                              # por defecto, en memoria

cliens = cliens.map(lambda t: (t[1], t[2]))
cliens.persist(StorageLevel.MEMORY_ONLY)
print(cliens.count())                            # 1ª acción: calcula el DAG y guarda cliens
print(cliens.collect())                          # 2ª acción: usa cliens persistida
```
Niveles: `StorageLevel.MEMORY_ONLY`, `DISK_ONLY`, `MEMORY_AND_DISK`, y más. La clase es `StorageLevel(disk, memory, offheap, deserialized, replication)`.

---

### Problema: máximo, mínimo y promedio de una RDD
Dada la RDD `[5, 8, 2, 5, 1]`, ¿cómo se calculan el máximo, el mínimo y el promedio?

**Solución 1: varias acciones.**
```python
max  = rdd.reduce(lambda x, y: x if x > y else y)
min  = rdd.reduce(lambda x, y: x if x < y else y)
acum = rdd.reduce(lambda x, y: x + y)
prom = acum / rdd.count()
```
- **Desventaja:** son **4 acciones**, así que la RDD se recorre (y, si no está persistida, **se recalcula**) **4 veces**. Para que no sea tan costoso, habría que persistirla.

**Solución 2: map + un solo reduce.** Se transforma cada valor en una tupla `(max, min, suma, cantidad)` y se reduce todo junto:
```python
rddTmp = rdd.map(lambda x: (x, x, x, 1))
all = rddTmp.reduce(lambda x, y:
        (x[0] if x[0] > y[0] else y[0],
         x[1] if x[1] < y[1] else y[1],
         x[2] + y[2],
         x[3] + y[3]))
prom = all[2] / all[3]
```
- **Ventaja:** una sola acción y **no hace falta persistir nada**.
- **Desventaja:** **cuadruplica el volumen de información**: cada valor se convierte en una tupla de 4 campos.

**Solución 3: `aggregate`.** Una sola acción, sin agrandar la RDD.

### Acción aggregate
Reduce o resume una RDD, pero **cambiando la estructura** del resultado. La reducción también se hace por pares.

Recibe **tres parámetros**:
1. Un **valor "cero"**: el **valor inicial del acumulador** (el resultado "vacío"), con el formato resumido. Debe ser **neutro** para la operación. Ej.: para el máximo, un valor muy chico; para el mínimo, uno muy grande; para sumas y cantidades, 0.
2. Una función **f**, que combina un **resultado parcial** (formato resumido) con **una tupla original** de la RDD:
```
f(t1, v) → t3       t1 y t3 con formato resumido, v con formato original
```
3. Una función **g**, que combina **dos resultados parciales** (los de distintas particiones):
```
g(t1, t2) → t3      todas con formato resumido
```

```python
all = rdd.aggregate(
    (0, 9999, 0, 0),                                   # cero: (max, min, suma, cantidad)
    (lambda res, ori: (res[0] if res[0] > ori else ori,
                       res[1] if res[1] < ori else ori,
                       res[2] + ori,
                       res[3] + 1)),                    # f: parcial + tupla original
    (lambda r1, r2: (r1[0] if r1[0] > r2[0] else r2[0],
                     r1[1] if r1[1] < r2[1] else r2[1],
                     r1[2] + r2[2],
                     r1[3] + r2[3])))                   # g: parcial + parcial
prom = all[2] / all[3]
```

**Cómo avanza** (en una partición con 5, 8, 2, 5, 1):
```
(0, 9999, 0, 0) + 5 → (5, 5, 5, 1)
(5, 5, 5, 1)    + 8 → (8, 5, 13, 2)
(8, 5, 13, 2)   + 2 → (8, 2, 15, 3)
(8, 2, 15, 3)   + 5 → (8, 2, 20, 4)
(8, 2, 20, 4)   + 1 → (8, 1, 21, 5)
```
Cada partición hace esto en paralelo con **f**, y después **g** combina los resultados de las particiones. Ej.: (35, 12, 24, 8) + (22, 0, 18, 6) + (8, 1, 21, 5) → **(35, 0, 63, 19)**.

![](img/accion-aggregate.png)

> **reduce vs. aggregate:** en `reduce`, la entrada y la salida tienen **el mismo tipo**. En `aggregate`, el resultado puede tener **otra estructura** distinta de la tupla original.

---

### Trabajando con RDDs clave-valor (*Pair RDD*)
Un `map` puede generar tuplas de la forma **(clave, valor)**:
```python
kv = caja_de_ahorro.map(lambda t: (t[1], t[2]))             # (ID_Cliente, saldo)
kv = prestamos.map(lambda t: (t[0], (t[1], t[2])))         # (ID_Caja, (cuotas, monto))
```
El **valor puede tener varios datos**, pero la RDD **siempre tiene que tener exactamente dos campos**: clave y valor.

> Antes de operar conviene **limpiar y convertir los datos** (por ejemplo, `int(...)`): al leer de un archivo todo llega como string, y si no se convierte, Spark compara strings en vez de números (por ejemplo, "9" > "10").

### Transformaciones "ByKey"
Operan sobre RDDs clave-valor, **por clave**:
- **reduceByKey**
- **aggregateByKey**
- **groupByKey**
- **combineByKey**
- **sortByKey**
- …

#### Transformación reduceByKey
Reduce o resume una RDD **por clave**: **para cada clave distinta, reduce los valores asociados a esa clave**, de a pares. Recibe una función que toma **dos valores** de la misma clave y devuelve **un valor del mismo tipo**:
```
fReduceByKey(v1, v2) → v3
```
```python
# Por cada caja: (menor cantidad de cuotas, mayor monto)
minmax = prestamos.reduceByKey(lambda v1, v2:
            (v1[0] if v1[0] < v2[0] else v2[0],
             v1[1] if v1[1] > v2[1] else v2[1]))
```
```
54 (12, 500) + 54 (18, 900) → 54 (12, 900)
23 (24, 800) + 23 (12, 100) → 23 (12, 800)
29 (6, 200)                 → 29 (6, 200)    ← una sola tupla: queda igual
```

![](img/reducebykey.png)

> **`reduce` es una acción** (devuelve un valor al driver). **`reduceByKey` es una transformación** (devuelve una RDD con una tupla por clave).

#### Otras transformaciones y acciones ByKey
| Operación | Tipo | Qué hace |
|---|---|---|
| **aggregateByKey** | Transformación | Como `aggregate`, pero por clave: permite **cambiar la estructura** del resultado. Recibe el valor cero y dos funciones |
| **groupByKey** | Transformación | Devuelve, para cada clave, **la lista de valores** asociados. Es lo más parecido a la etapa de agrupamiento de MapReduce, pero **su ejecución es muy costosa**: mueve todos los valores por la red, sin reducir nada antes |
| **sortByKey** | Transformación | **Ordena por clave**, sin reducir. Es útil después de una reducción |
| **mapValues** | Transformación | Aplica una función **solo a los valores** de cada clave (la clave no cambia) |
| **countByKey** | **Acción** | Devuelve **la cantidad de tuplas** que tiene cada clave |

```python
rdd = clientes.groupByKey()
for key, values in rdd.collect():
    for v in values:
        print(key, v)
```

> **¿Por qué preferir reduceByKey a groupByKey?** `reduceByKey` **reduce primero dentro de cada partición** (como un combiner de MapReduce) y después envía por la red **un solo valor por clave y partición**. `groupByKey` envía **todos** los valores.

---

### Transformación join
Para hacer un join entre dos RDDs, **ambas tienen que tener la forma clave-valor**. Actúa como un **inner join**:
```
rdd1 = (key, (f1_1, f1_2, ...))
rdd2 = (key, (f2_1, f2_2, ...))
rdd3 = rdd1.join(rdd2)      →    (key, ((f1_1, f1_2, ...), (f2_1, f2_2, ...)))
```
```python
clientes = sc.textFile("Clientes").map(lambda line: line.split("\t"))
cajas = sc.textFile("Cajas de ahorro").map(lambda line: line.split("\t"))
cli_j = clientes.map(lambda t: (t[0], t[1:]))           # (ID_Cliente, resto)
caj_j = cajas.map(lambda t: (t[1], (t[0], t[2])))       # (ID_Cliente, (ID_Caja, saldo))
res = cli_j.join(caj_j)
```
Si una clave aparece **2 veces en una RDD y 2 en la otra**, el resultado tiene **4 tuplas** (todas las combinaciones). Las claves que están en una sola de las RDDs **no aparecen** en el resultado.

Otras transformaciones tipo join: **leftOuterJoin, rightOuterJoin, cartesian**, …

### Transformación cogroup
Similar al join, trabaja sobre dos RDDs clave-valor, pero actúa además como un **groupBy**: devuelve, **para cada clave, todos sus valores de cada RDD**, agrupados en dos listas.
```python
rdd3 = rdd1.cogroup(rdd2)
#  54 → ( [("AA",500), ("CC",200), ("GG",900)] , [(12,500), (10,200), (26,900)] )
#  16 → ( [] , [(45,500), (87,100)] )        ← aparecen también las claves de una sola RDD
```

### Transformación flatMap
Permite que **de cada tupla se generen una o más tuplas** en la RDD resultante.

**flatMap(RDD_n) ➔ RDD_m**, con m ≥ n (o menor, si la función devuelve listas vacías).

La función recibe una tupla y **devuelve una lista**; **cada elemento de la lista se convierte en una tupla** de la nueva RDD:
```python
res = rdd.flatMap(lambda t: list(range(t)))
# 5 → [0,1,2,3,4] ;  3 → [0,1,2]  ...  →  RDD: 0,1,2,3,4,0,1,2,...
```
> Con `map` en vez de `flatMap`, cada lista quedaría como **una sola tupla** (una RDD de listas).

### WordCount en Spark
```python
wordcount = sc.textFile("WordCount") \
    .flatMap(lambda t: t.split()) \
    .map(lambda t: (t, 1)) \
    .reduceByKey(lambda w1, w2: w1 + w2) \
    .map(lambda t: (t[1], t[0])) \
    .top(20)
```
1. `flatMap`: cada línea → **sus palabras** (una tupla por palabra).
2. `map`: cada palabra → `(palabra, 1)`.
3. `reduceByKey`: **suma los 1** de cada palabra → `(palabra, cantidad)`.
4. `map`: invierte a `(cantidad, palabra)`, para que `top` ordene **por cantidad**.
5. `top(20)`: **acción**: las 20 palabras más usadas.

---

### Transformaciones narrow y wide
- **Estrechas (*narrow*):** se ejecutan **sobre una partición sin transferir datos entre nodos**. Ej.: map, filter. Cada partición del resultado depende de **una sola** partición de origen.
- **Amplias (*wide*):** **necesitan transferir datos entre nodos** (*shuffle*). Ej.: groupByKey, reduceByKey, join, distinct. Una partición del resultado depende de **muchas** particiones de origen.

![](img/transformaciones-narrow.png)
![](img/transformaciones-wide.png)

### Stages (etapas)
Spark **trabaja en etapas**, y es él quien decide qué etapa se ejecuta en cada momento. El DAGScheduler **corta el DAG en stages en cada transformación wide**:
- Dentro de un stage, todas las transformaciones narrow se encadenan en la misma partición, sin mover datos.
- Entre stages hay un **shuffle**: los datos se redistribuyen entre los nodos.
- Los stages que no dependen entre sí pueden ejecutarse en paralelo.

### Particionado de datos
**El shuffle es la tarea más costosa de Spark.** El DAGScheduler optimiza, pero también se pueden diagramar las etapas para que el trabajo sea más rápido:
- **Maximizar** las transformaciones narrow.
- **Minimizar** las transformaciones wide.
- **Co-particionar las RDDs.**

El particionado de las RDDs clave-valor se puede hacer **en función de la clave**. No se le puede decir a Spark qué nodo procesa cada clave, pero sí **guardar juntos en un mismo nodo** subconjuntos de claves:
- Por **hash** (HashPartitioner).
- Por **intervalos** (RangePartitioner).
- **Personalizado** (CustomPartitioner).

**Para qué sirve:** si dos RDDs están **co-particionadas** (las mismas claves en el mismo nodo), **el join entre ellas se ejecuta como una transformación narrow**: cada nodo hace el join de sus propias claves sin mover datos por la red.

![](img/join-coparticionado.png)

#### Transformación partitionBy
Le indica a Spark **cómo guardar juntas en el mismo nodo** un subconjunto de claves. Recibe la **cantidad de particiones** y, opcionalmente, una **función** que dice cómo agrupar las claves:
```python
cli = clientes.partitionBy(3)
parts = cli.keys().glom().collect()      # glom: convierte cada partición en una lista
for p in parts:
    print(set(p))
# {'ARG','ITA','ESP','VEN'}  {'PER','BRA','BOL'}  {'COL','PAR','CHI','URU','ECU'}

def porZonas(k):
    if k in ["ESP", "ITA"]: return 1
    elif k in ["ARG", "URU", "CHI", "BRA", "PAR", "BOL"]: return 2
    else: return 3

cli = clientes.partitionBy(3, porZonas)
cli = cli.persist()                       # persistir: si no, el particionado se rehace en cada acción
```

- **repartition(n):** cambia el número de particiones de una RDD (más o menos). Hace un shuffle completo.
- **coalesce(n):** hace lo mismo pero de manera **más eficiente**, y **solo permite reducir** la cantidad de particiones (junta particiones en el mismo nodo, sin shuffle completo).

---

## Preguntas para repasar
1. ¿Por qué Spark no guarda las RDDs intermedias? ¿Cuándo conviene persistir una RDD?
2. Compará las tres soluciones para calcular máximo, mínimo y promedio.
3. Explicá los tres parámetros de `aggregate` y qué debe cumplir el valor cero.
4. Diferencia entre `reduce` y `reduceByKey`. ¿Por qué se prefiere `reduceByKey` a `groupByKey`?
5. ¿Qué devuelve un join si una clave aparece varias veces en ambas RDDs? ¿En qué se diferencia de cogroup?
6. ¿Qué diferencia hay entre `map` y `flatMap`?
7. Explicá paso a paso el WordCount en Spark.
8. Transformaciones narrow vs. wide. ¿Cómo se relacionan con los stages?
9. ¿Para qué sirve co-particionar dos RDDs? Diferencia entre repartition y coalesce.
