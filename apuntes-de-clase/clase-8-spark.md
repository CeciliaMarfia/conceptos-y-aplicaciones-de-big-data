# Clase 8 – Spark: acumuladores, variables broadcast, parallelize y más transformaciones

> Temas: variables globales en Spark, acumuladores, algoritmos iterativos, parallelize, variables broadcast, mapPartitions y zip.

---

## Variables globales en Spark

```python
errores = 0
lista_paises = ["ARG", "BOL", "BRA", "URU", ...]

def format(t):
    global lista_paises, errores
    campos = t.split("\t")
    if campos[5] in lista_paises:
        nac = campos[5]
    else:
        nac = "ERROR"
        errores = errores + 1
    return (int(campos[0]), campos[1] + " " + campos[2], int(campos[3]), campos[4], nac)

cli = sc.textFile("Clientes").map(format)
cli.count()
print(errores)        # imprime 0
```

**Dos problemas:**
1. **Lazy:** el incremento ocurre **dentro de `format`**, que se llama desde un `map`, y el map no se ejecuta hasta que haya una acción. Por eso hay que **forzar la ejecución del DAG** (con `cli.count()`) antes de mirar el resultado.
2. **Cada worker tiene su propia copia:** `format` **la ejecutan los workers**, no el driver. Spark **envía a cada executor una copia** de la función y de las variables que usa. Cada worker incrementa **su copia** (por ejemplo, uno llega a 8 y otro a 5), pero **la variable del driver sigue valiendo 0**. Los cambios nunca vuelven al driver.

![](img/variables-globales.png)

El uso de variables globales en Spark es crítico: **no funciona como uno esperaría**, sobre todo si la variable se usa para que todos los nodos la vayan modificando.

## Acumuladores
Son **variables especiales de Spark** que permiten llevar un **acumulado global** entre todos los nodos del cluster:
- **Cada nodo lleva su propio acumulado parcial.**
- Cuando el driver pide el valor, se hace el **merge** (la suma) de todos los parciales de todos los workers.
- Se crean **a partir del SparkContext**, con un valor inicial.
- **Solo se les puede sumar valores**, con el operador de incremento (`+=`). Los workers no pueden leer su valor.
- El valor se lee **en el driver**, con la propiedad **`value`**.
- Su propósito principal es el **debugging** (por ejemplo, contar líneas con errores), aunque se pueden usar en otros problemas.

```python
errores = sc.accumulator(0)

def format(t):
    global lista_paises, errores
    campos = t.split("\t")
    if campos[5] in lista_paises:
        nac = campos[5]
    else:
        nac = "ERROR"
        errores += 1
    return (...)

cli = sc.textFile("Clientes").map(format)
cli.count()               # hay que forzar una acción para que el map se ejecute
print(errores.value)      # cantidad de líneas con errores
```

---

## Algoritmos iterativos sobre Spark
Al iterar hay que **tener en cuenta cómo crece el DAG** y **cuántas veces se recalcula**.

**Caso 1: reasignar la misma variable.**
```python
data = sc.textFile(fileName)
for i in range(5):
    data = data.map(fMap)
    data = data.filter(fFilter)
result = data.collect()
```
El DAG queda como **una cadena**: textFile → map → filter → map → filter → … (**5 pares encadenados**). Cada iteración trabaja sobre el resultado de la anterior.

**Caso 2: usar otra variable.**
```python
data = sc.textFile(fileName)
for i in range(5):
    data2 = data.map(fMap)
    data2 = data2.filter(fFilter)
result = data2.collect()
```
Cada iteración parte **siempre de `data`** (la original): se arman **5 ramas independientes** y el `collect` solo ejecuta la última. Cuidado: **no es lo mismo** que el caso 1.

**Caso 3: iterar hasta converger, con persistencia.**
```python
data = sc.textFile(fileName)
error = 1
while error > 0.001:
    data = data.map(fMap)
    data.persist()
    error = data.reduce(fReduce)      # acción: ejecuta el DAG en cada vuelta
result = data.collect()
```
- Como hay una **acción en cada vuelta** (el `reduce`), se ejecuta el DAG en cada iteración.
- Sin `persist`, cada `reduce` **recalcularía la cadena entera desde el textFile** (y cada vez más larga). Con `persist`, cada iteración **parte del resultado guardado** de la anterior.

**Caso 4: siempre desde la original.**
```python
while error > 0.001:
    data2 = data.map(fMap)
    error = data2.reduce(fReduce)
```
Cada iteración aplica el map **siempre sobre `data`**, así que no avanza: si `fMap` no depende de algo que cambie entre iteraciones, el error es siempre el mismo y **el ciclo no termina**.

---

## parallelize
`SparkContext` tiene un método **`parallelize`** que genera **una RDD a partir de una colección** del programa (listas, tuplas, diccionarios, conjuntos). **Cada elemento** de la colección se convierte en **una tupla** de la nueva RDD.
```python
rdd = sc.parallelize([1, 2, 3, 4, 5])

values = [("ARG", "Buenos Aires"), ("URU", "Montevideo"), ("ECU", "Quito"),
          ("PAR", "Asunción"), ("PER", "Lima")]
rdd = sc.parallelize(values)
```

## Variables broadcast
### Ejemplo: cálculo de la mediana
```python
def fmediana(v):
    global mediana                 # variable del driver
    if v < mediana:
        return 1
    else:
        return 0 if v == mediana else -1

rdd = sc.parallelize([1, 5, 9, 14, 25, 29, 32, 38, 59])
mediana = 0; cuantos = 1
while cuantos != 0:
    mediana = mediana + 1
    rdd_temp = rdd.map(fmediana)
    cuantos = rdd_temp.reduce(lambda x, y: x + y)    # (# menores) - (# mayores)
print(mediana)
```
Se prueba con mediana = 1, 2, 3, … hasta que la cantidad de valores **menores** es igual a la de **mayores** (la suma da 0): ese valor es la mediana (25).

El problema es que `mediana` es una variable cuyo ámbito es **el driver**, y la función que la usa la ejecutan los workers. **Es más seguro usar variables broadcast**:
```python
def fmediana(v):
    global bc_mediana
    if v < bc_mediana.value:
        return 1
    else:
        return 0 if v == bc_mediana.value else -1

while cuantos != 0:
    mediana = mediana + 1
    bc_mediana = sc.broadcast(mediana)
    rdd_temp = rdd.map(fmediana)
    cuantos = rdd_temp.reduce(lambda x, y: x + y)
```

### Qué son
- Se crean **a partir del SparkContext**: `bc = sc.broadcast(variable)`.
- Se **envían de manera eficiente a todos los nodos** del cluster (una sola vez por nodo, no una vez por tarea).
- Pueden guardar **cualquier estructura**: entero, string, lista, diccionario, etc.
- Su valor se lee con la propiedad **`value`**: `rdd.map(lambda t: t + bc.value)`.
- **Spark garantiza que todos los nodos acceden al mismo valor.** Son de **solo lectura** para los workers.

> **Acumulador vs. broadcast:** el acumulador va de los **workers al driver** (los workers solo escriben, sumando). El broadcast va del **driver a los workers** (los workers solo leen).

### Problema: sumatoria de 1 a 5 (¿qué imprime?)
```python
rdd = sc.parallelize([0])
for i in range(5):
    bc = sc.broadcast(i + 1)
    rdd = rdd.map(lambda t: t + bc.value)
print(rdd.collect())
```
Así planteado, los 5 maps se encadenan y cada uno suma el valor de su iteración: 0 → 1 → 3 → 6 → 10 → **15**.

![](img/broadcast-esperado.png)

**El problema aparece al agregar `rdd.persist(); rdd.count()` en cada vuelta:**
```python
for i in range(5):
    bc = sc.broadcast(i + 1)
    rdd = rdd.map(lambda t: t + bc.value)
    rdd.persist(); rdd.count()
print(rdd.collect())
```
Según la cátedra, en este caso **todos los maps terminan usando el valor del último broadcast** (i = 5): 0 → 5 → 10 → 15 → 20 → **25**.

![](img/broadcast-real.png)

**La lección:** cuando una función lambda lee una variable que **vive en el driver y cambia en cada iteración** (como `bc`), el valor que usa depende de **cuándo se ejecuta** realmente el DAG, y no de cuándo se escribió la línea. Es una fuente de errores difícil de ver.

**Solución:** no depender de una variable externa al DAG. Se guarda cada valor **en una RDD** y se combina con `cartesian`, así el valor **forma parte de los datos** y no de una variable que cambia:
```python
rdd = sc.parallelize([0])
for i in range(5):
    rdd_temp = sc.parallelize([i + 1])
    rdd_temp = rdd.cartesian(rdd_temp)              # (0, 1)
    rdd = rdd_temp.map(lambda v: v[0] + v[1])       # 1
print(rdd.collect())                                # [15]
```

![](img/broadcast-solucion.png)

---

## Transformación mapPartitions
Permite trabajar **con todas las tuplas de una partición a la vez**.

**mapPartitions(RDD_n) ➔ RDD_m**, con n ≥ m

La función recibe un **iterador** con las tuplas de la partición y debe **devolver una lista** de tuplas (la partición de la RDD resultado):
```python
def fMapPartitions(ite):
    cont = 0; acum = 0
    for t in ite:
        cont += 1
        acum += t
    return [(acum, cont)]          # una tupla por partición

rdd = sc.parallelize(list(range(50)), 4)     # 4 particiones
res = rdd.mapPartitions(fMapPartitions)
print(res.collect())                          # 4 tuplas (suma, cantidad), una por partición
```
**Útil cuando hay que acceder a recursos costosos** (bases de datos, servicios web, etc.): se abre **una conexión por partición** en lugar de una por tupla.

## Transformación zip
Junta dos RDDs **sin hacer un join**, tupla a tupla, cuando tienen **el mismo número de particiones y la misma cantidad de tuplas en cada partición**:

**zip(RDD1_n, RDD2_n) ➔ RDD_n**, con tuplas `(t1, t2)`.

Es útil cuando se conoce el origen de ambas RDDs: por ejemplo, **resultados de distintos maps sobre la misma RDD**, o fuentes generadas con el mismo criterio.
```python
cli1 = clientes.map(lambda t: edad(t[4]))
cli2 = clientes.map(lambda t: t[2] + ", " + t[1])
res = clientes.zip(cli1).zip(cli2)       # ((cliente, edad), "Apellido, Nombre")
```

- **`zipWithIndex()`:** le agrega a cada tupla un **número de fila**. El primer elemento de la primera partición tiene índice 0 y el último de la última, n-1 (índices consecutivos).
- **`zipWithUniqueId()`:** le asigna a cada tupla un **número único**, pero sin garantía de que tuplas consecutivas tengan IDs consecutivos. Es **más eficiente** que zipWithIndex, porque no necesita saber cuántas tuplas tienen las particiones anteriores.

---

## Preguntas para repasar
1. ¿Por qué una variable global que se modifica dentro de un `map` no cambia su valor en el driver?
2. ¿Qué es un acumulador? ¿Quién puede sumar y quién puede leer su valor? ¿Por qué hay que forzar una acción?
3. ¿Qué diferencia hay entre reasignar la misma RDD en un ciclo y usar otra variable?
4. ¿Por qué conviene persistir en un algoritmo iterativo que ejecuta una acción en cada vuelta?
5. ¿Qué es una variable broadcast y en qué se diferencia de un acumulador?
6. En la sumatoria de 1 a 5 con broadcast, ¿qué se imprime sin y con `persist(); count()`? ¿Cómo se soluciona?
7. ¿Para qué sirve `mapPartitions`?
8. ¿Cuándo se puede usar `zip`? Diferencia entre `zipWithIndex` y `zipWithUniqueId`.
