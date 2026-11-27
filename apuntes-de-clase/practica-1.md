# Práctica 1 – Paradigma MapReduce

## Repaso: cómo contar mappers, reducers e invocaciones
- **Mappers:** hay **un mapper por cada split** (fragmento de los datos de entrada).
- **Invocaciones de `map`:** la función `map` se ejecuta **una vez por cada registro** (par clave-valor) del dataset.
- **Reducers:** salvo que se configure otra cosa, en los ejercicios hay **1 reducer**.
- **Invocaciones de `reduce`:** la función `reduce` se ejecuta **una vez por cada clave distinta (k2)** que emitieron los maps. Recibe esa clave y **la lista de todos los valores** asociados a ella.

> No hay que confundir **reducer** (el proceso o nodo que ejecuta la etapa reduce) con **invocación de `reduce`** (cada llamada a la función, una por clave). Un solo reducer puede invocar la función muchas veces.

---

1) Dado el siguiente dataset:

| **Split 1 <br>(Key / Value)** | **Split 2 <br>(Key / Value)** | **Split 3 <br>(Key / Value)** | **Split 4 <br>(Key / Value)** |
| ----------------------------- | ----------------------------- | ----------------------------- | ----------------------------- |
| 34 — 21                       | 23 — 45                       | 3 — 21                        | 30 — 91                       |
| 21 — 34                       | 12 — 12                       | 15 — 10                       | 31 — 32                       |
| 10 — 18                       | 36 — 18                       | 14 — 18                       | 32 — 53                       |
| 32 — 45                       | 4 — 97                        | 3 — 15                        | 19 — 35                       |

Responda para cada job: ¿Cuántas veces (invocaciones) se ejecuta la función map? ¿Cuántas veces (invocaciones) se ejecuta la función reduce? ¿Cuántos mappers se ejecutan? ¿Cuántos reducers se ejecutan? ¿Qué datos recibe cada función reduce? ¿Cuál es la salida de cada job?

En este dataset hay:
- **4 splits** → **4 mappers** en todos los jobs.
- **16 registros** (4 por split) → **16 invocaciones de `map`** en todos los jobs.
- **1 reducer** en todos los jobs.

Lo que cambia entre los jobs es **qué claves emite el map**, y por lo tanto **cuántas veces se invoca `reduce`** y qué recibe cada invocación.

###### a) Job A

```python
def map(k1, v1, context):
    context.write(1, v1)      # ignora la clave original: todas las tuplas salen con clave 1

def reduce(k2, v2, context):  # recibe (clave, lista de valores)
    n = 0
    for v in v2:
        n = n + 1             # cuenta los valores
    context.write(k2, n)
```

- **Invocaciones de `map`:** **16**.
- **Mappers:** **4**.
- **Invocaciones de `reduce`:** **1**, porque hay una única clave (1).
- **Reducers:** **1**.
- **Datos que recibe `reduce`:** clave `1` y como lista los 16 valores:
  `[21, 34, 18, 45, 45, 12, 18, 97, 21, 10, 18, 15, 91, 32, 53, 35]`.
- **Salida:** **`(1, 16)`**: cuenta la cantidad de registros del dataset.

###### b) Job B

```python
def map(k1, v1, context):
    context.write(1, v1)

def reduce(k2, v2, context):
    n = 0
    for v in v2:
        n = n + v             # ahora suma los valores, no los cuenta
    context.write(k2, n)
```

- **Invocaciones de `map`:** **16**.
- **Mappers:** **4**.
- **Invocaciones de `reduce`:** **1** (una única clave).
- **Reducers:** **1**.
- **Datos que recibe `reduce`:** igual que en el Job A: clave `1` y los 16 valores.
- **Salida:** **`(1, 565)`**: la suma de todos los valores.

###### c) Job C

```python
def map(k1, v1, context):
    if v1 < 30:
        context.write(1, k1)      # grupo 1: registros con valor < 30
    else:
        context.write(2, k1)      # grupo 2: registros con valor >= 30
    # compara el VALOR (v1), pero emite la CLAVE original (k1)

def reduce(k2, v2, context):
    max = -1
    for v in v2:
        if v > max:
            max = v
    context.write(k2, max)        # la mayor clave original de cada grupo
```

El map **clasifica** los registros en dos grupos según su valor y emite **la clave original** como nuevo valor.

- **Invocaciones de `map`:** **16**.
- **Mappers:** **4**.
- **Invocaciones de `reduce`:** **2**, porque hay dos claves distintas (1 y 2).
- **Reducers:** **1**.
- **Datos que recibe cada `reduce`:**
	- Clave `1` (valor < 30): `[34, 10, 12, 36, 3, 15, 14, 3]`.
	- Clave `2` (valor ≥ 30): `[21, 32, 23, 4, 30, 31, 32, 19]`.
- **Salida:** **`(1, 36)`** y **`(2, 32)`**: la mayor clave original de cada grupo.

###### d) Job D

```python
def map(k1, v1, context):
    for v in range(v1):
        context.write(k1, v1)     # emite el par (k1, v1) tantas veces como indica v1

def reduce(k2, v2, context):
    n = 0
    for v in v2:
        n = n + 1                 # cuenta cuántas veces se emitió la clave
    context.write(k2, n)
```

El map emite cada par **v1 veces**. El reduce cuenta cuántas veces llegó cada clave, así que el resultado es **la suma de los valores de cada clave**. Las claves **3** y **32** aparecen dos veces en el dataset: sus emisiones se juntan en la misma invocación de `reduce`.

- **Invocaciones de `map`:** **16**.
- **Mappers:** **4**.
- **Invocaciones de `reduce`:** **14**: hay 16 registros pero **14 claves distintas** (3 y 32 se repiten).
- **Reducers:** **1**.
- **Datos que recibe cada `reduce`:** la clave y una lista con **el mismo valor repetido** tantas veces como se emitió. Ej.: clave `15` → `[10, 10, …, 10]` (10 veces). Clave `3` → 21 veces el 21 y 15 veces el 15 (36 elementos).
- **Salida:**
  `(3, 36) (4, 97) (10, 18) (12, 12) (14, 18) (15, 10) (19, 35) (21, 34) (23, 45) (30, 91) (31, 32) (32, 98) (34, 21) (36, 18)`

###### e) Job E

```python
def map(k1, v1, context):
    context.write(v1, k1)         # intercambia clave y valor

def reduce(k2, v2, context):
    n = 0
    for v in v2:
        n = n + 1
    context.write(v, n)           # escribe v, NO k2
```

El map **invierte** clave y valor, así que los registros se agrupan **por su valor original**. El reduce cuenta cuántas claves originales tiene cada valor.

**El detalle importante:** el reduce escribe **`v`** y no `k2`. Después del `for`, `v` es **el último elemento de la lista**, o sea, **una de las claves originales** y no el valor por el que se agrupó. Y como MapReduce **no garantiza el orden** de los valores dentro de la lista, **cuál clave sale depende del orden en que lleguen**.

- **Invocaciones de `map`:** **16**.
- **Mappers:** **4**.
- **Invocaciones de `reduce`:** **12**: hay 12 valores distintos (18, 21 y 45 se repiten).
- **Reducers:** **1**.
- **Datos que recibe cada `reduce`:** como clave, un valor original, y como lista, las claves originales que tenían ese valor:

| k2 (valor original) | v2 (claves originales) |
|---|---|
| 10 | [15] |
| 12 | [12] |
| 15 | [3] |
| 18 | [10, 36, 14] |
| 21 | [34, 3] |
| 32 | [31] |
| 34 | [21] |
| 35 | [19] |
| 45 | [32, 23] |
| 53 | [32] |
| 91 | [30] |
| 97 | [4] |

- **Salida:** pares `(última clave original de la lista, cantidad)`. Con el orden de la tabla:
  `(15, 1) (12, 1) (3, 1) (14, 3) (3, 2) (31, 1) (21, 1) (19, 1) (23, 2) (32, 1) (30, 1) (4, 1)`.
  Si el orden de las listas fuera otro, por ejemplo para el valor 18, podría salir `(10, 3)` o `(36, 3)` en lugar de `(14, 3)`. **La salida no es determinística.**

---

2) El dataset Libros provisto por la cátedra almacena libros cada uno en un archivo separado. Dentro de cada archivo, la primera línea tiene el título del libro y luego en las líneas siguientes un párrafo por línea. Ejecute el proyecto WordCount dado por la cátedra para saber cuántas veces es utilizada cada palabra.
	Realizado en el [Colab](https://colab.research.google.com/drive/1FqLIsT3xGNBxv3RDyLll2LpEDntFP33F#scrollTo=t58neCLL7Ezz).

	En el emulador MRE, como las líneas de los libros **no tienen tabuladores**, la clave (k1) es el **offset de la línea dentro del archivo** y el valor (v1) es la línea completa.
	```python
	def fmap(key, value, context):
	    for w in value.split():
	        context.write(w, 1)

	def fred(key, values, context):
	    c = 0
	    for v in values:
	        c = c + 1
	    context.write(key, c)
	```

3) En el ejercicio anterior ¿Cómo haría para obtener el top 20 de las palabras más usadas?
	Hecho en el Colab. Se encadena **un segundo job** que toma la salida del WordCount:
	- **Map:** emite todas las tuplas con **una misma clave** (por ejemplo, `1`) y como valor `(palabra, cantidad)`, así **llegan todas al mismo reduce**.
	- **Reduce:** recorre la lista, **ordena por cantidad** (o mantiene solo las 20 mayores) y escribe las 20 primeras.
	- Para no mandar todas las palabras a un único reduce, se puede usar un **combiner** que calcule el **top 20 local** de cada mapper: el top 20 global siempre está entre los top 20 locales.

4) Modifique el proyecto WordCount para contar cuántas vocales, consonantes, dígitos, espacios y otros caracteres posee el data set Libros.
	Hecho en el Colab. El map recorre **cada carácter** de la línea, lo **clasifica** y emite `<categoría, 1>` (categorías: "vocal", "consonante", "dígito", "espacio", "otro"). El reduce **suma** por categoría, igual que el WordCount. Hay que tener en cuenta las vocales acentuadas y la ñ.

5) Indique si utilizando el dataset Libros es posible resolver los siguientes problemas:
	a. Obtener los títulos de todos los libros
		**SÍ.** La primera línea de cada archivo es el título, y en MRE su offset es `0`. El mapper filtra por `key == 0` y emite el título.

	b. Obtener la cantidad de palabras promedio por párrafo
		**SÍ.** El mapper cuenta las palabras de cada párrafo (`key != 0`) y emite `<1, (cant_palabras, 1)>`. El reducer suma el total de palabras y el total de párrafos, y los divide.

	c. Obtener la cantidad de párrafos promedio por libro
		**SÍ.** El mapper emite `<1, (1, 0)>` por cada título (offset `0`, que cuenta un libro) y `<1, (0, 1)>` por cada párrafo. El reducer suma ambos y calcula `total_párrafos / total_libros`.

	d. Obtener la cantidad de caracteres del párrafo más extenso
		**SÍ.** El mapper emite `<1, len(párrafo)>` y el reducer calcula el **máximo**.

	e. Cantidad total de párrafos con diálogos (se entiende por párrafo con diálogo aquel que empieza con un guión)
		**SÍ.** El mapper verifica si `value.startswith('-')` y, en ese caso, emite `<"Diálogo", 1>`. El reducer **suma** los 1.

	f. El diálogo más largo (se entiende por diálogo a una secuencia de párrafos con diálogo que aparecen de manera consecutiva)
		**NO** (no de forma natural en MapReduce). Cada invocación de `map` procesa **un párrafo de forma independiente** y no conserva estado entre registros, así que no puede saber si el párrafo anterior o el siguiente también es un diálogo. Además, párrafos consecutivos pueden caer en **splits distintos**, procesados por mappers distintos. Habría que reensamblar el libro completo en un único reducer, que es una solución secuencial.

	g. El top 20 de las palabras más usadas por cada libro
		**NO**, con el dataset tal como está. A diferencia del ejercicio 3, ahora hace falta **un top 20 por libro**, y para eso el map tendría que emitir `<(libro, palabra), 1>`. Pero cada párrafo llega al map **solo con su offset y su texto**: **nada indica a qué libro pertenece** (el título está únicamente en la primera línea del archivo). Para resolverlo habría que preprocesar el dataset y agregar a cada línea el identificador del libro.

6) Una empresa proveedora de internet realizó una encuesta para conocer el grado de satisfacción de sus clientes, en un formulario web los clientes debían completar un campo con los textos "Muy satisfecho", "Algo satisfecho", "Poco satisfecho", "Disconforme" o "Muy disconforme". Utilice el dataset Encuesta para saber cuántos clientes están en cada una de las cinco categorías.
	Hecho en el Colab. El map emite `<respuesta, 1>` y el reduce **suma** por respuesta. Antes conviene **normalizar** el texto (por ejemplo, pasarlo a minúsculas y sacar los espacios sobrantes), porque es un campo de texto libre de un formulario web.

7) El dataset Inversionistas posee los nombres, dni, fecha de nacimiento (día, mes y año como campos separados) e importe invertido por diferentes personas en la apertura de un nuevo negocio en la ciudad. Se desea saber:
	a. El nombre del inversionista más joven
	b. El total del importe invertido por todos los inversionistas
	c. El promedio de edad
	Implemente una solución en MapReduce.
		Hecho en el Colab.

	¿Se pueden resolver los tres problemas en un único job?
	**SÍ.** Los tres son **resúmenes globales** sobre todo el dataset, así que se pueden calcular juntos si el map emite **todo con una misma clave**:
	- **Map:** por cada inversionista emite `<1, (fecha_nacimiento, nombre, importe, edad)>`.
	- **Reduce:** recibe a todos los inversionistas en una sola invocación y, en una única pasada, calcula:
		- a) el nombre del que tiene la **fecha de nacimiento más reciente**,
		- b) la **suma** de los importes,
		- c) la **suma de edades y la cantidad**, y al final las divide.

	La desventaja es que, al haber una sola clave, **todo el trabajo del reduce lo hace un único nodo**. Para aliviarlo se puede usar un **combiner** que calcule resultados parciales en cada mapper: el más joven local, la suma parcial de importes y la suma y cantidad parciales de edades.

8) Si contáramos con un cluster donde podemos configurar 100 nodos para la tarea de reduce ¿De qué manera se podrían usar esos 100 nodos en el ejemplo de los eventos POSITIVO, NEGATIVO y NEUTRO visto en la teoría?
	Si la clave es simplemente la categoría (`POSITIVO`, `NEGATIVO`, `NEUTRO`), solo hay **3 claves distintas**, así que como mucho trabajan **3 reducers** y los otros 97 nodos quedan ociosos.

	Para aprovechar los 100 nodos se usa una **clave compuesta (*salting*)**:
	1. **Job 1:** por cada evento, el mapper genera una clave compuesta agregando un número aleatorio entre 0 y 32: `<(EVENTO, rand(0..32)), 1>`. Así, las 3 categorías se dividen en **99 subclaves distintas** (3 × 33), y el trabajo se reparte de forma pareja entre los reducers, que calculan **subtotales en paralelo**.
	2. **Job 2 (consolidación):** toma las salidas parciales del Job 1, **vuelve a mapear** cada clave compuesta a su categoría (`EVENTO`) y usa **3 reduces** para sumar los subtotales y obtener los 3 resultados finales. Este segundo job es liviano: recibe solo 99 tuplas.
