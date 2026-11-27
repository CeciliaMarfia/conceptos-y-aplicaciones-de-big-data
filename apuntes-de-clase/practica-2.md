# Práctica 2 – Hadoop MapReduce: problemas iterativos

1) El dataset Jacobi tiene los coeficientes de un sistema de 15 ecuaciones de 15 incógnitas. Las ecuaciones en el archivo ya están "despejadas" como lo requiere el método de Jacobi. Cada línea del archivo posee:

<var_N, term_ind, coef_var1, coef_var2, … , coef_ var15>

Por simplicidad, para cada variable N su correspondiente coeficiente es cero.
Implemente en MapReduce el cálculo del método de Jacobi para la solución del sistema de ecuaciones dado.

El **método de Jacobi** es un algoritmo iterativo para resolver sistemas de ecuaciones lineales cuadrados (con igual cantidad de ecuaciones que de incógnitas). Ver la [Clase 4](clase-4.md).

**¿Cómo se implementa en MapReduce?**

El método de Jacobi necesita evaluar los resultados y actualizar los valores en cada paso, así que en MapReduce se resuelve con un **proceso iterativo** controlado por el **driver** (el programa principal que coordina, configura y controla todo el flujo de ejecución de la aplicación):

- **Un job por iteración:** cada paso del cálculo numérico es la ejecución de **un job** dentro de un `while` del driver.
- **Parametrización (`job.setParams`):** el driver guarda los valores actuales de las incógnitas en un diccionario (por ejemplo, `{"incognitas": [1, x1, x2, …, x15]}`) y se los envía a las tareas del cluster por parámetro.
- **Fase map:** cada invocación lee **una ecuación** (la clave es `var_N` y el valor es el término independiente y los 15 coeficientes). Toma los valores actuales desde `context["incognitas"]`, calcula el nuevo valor de su incógnita y emite `<incógnita, nuevo_valor>`.
- **Fase reduce:** como hay una ecuación por incógnita, a cada clave le llega **un solo valor**. El reduce **solo lo escribe** en el directorio de salida.
- **Evaluación del fin:** al terminar cada job, el driver lee la salida, calcula **la diferencia con la iteración anterior** y, si todavía es mayor o igual al error tolerado, actualiza los parámetros y lanza el siguiente job.

```python
from MRE import Job

def fmap(key, value, context):
    vals = context["incognitas"]            # {"x1": ..., ..., "x15": ...}
    campos = value.split("\t")              # [term_ind, c1, ..., c15]
    res = float(campos[0])
    for i in range(1, len(campos)):
        res = res + float(campos[i]) * vals["x" + str(i)]
    context.write(key, res)

def fred(key, values, context):
    for v in values:
        context.write(key, v)

incog = {"x" + str(i): 0.0 for i in range(1, 16)}    # valor inicial arbitrario
error = 0.0001
dif = 1
while dif >= error:
    job = Job(inputDir, outputDir, fmap, fred)
    job.setParams({"incognitas": incog})
    job.waitForCompletion()
    nuevas = leer_salida(outputDir)          # lee las 15 líneas <var, valor> de la salida
    dif = sum((nuevas[k] - incog[k]) ** 2 for k in incog)
    incog = nuevas
```
> Ajustá los nombres de las claves (`x1`… `x15`) a como figuren las variables en el dataset.

2) Resuelva el problema del método de Jacobi con el dataset jacobi2. Este dataset tiene los datos almacenados de la siguiente forma:

<incognita_i, coef_i, valor>

Para cada incógnita, los términos de su ecuación aparecen **en tuplas distintas**, incluido el término independiente. `coef_i` es el nombre de la incógnita afectada por el coeficiente `valor`, o bien el string "TI", que indica que `valor` es el término independiente.
```
X  TI  1
X  Y   3
X  Z   0.5
Y  TI  -4
...
```
Los valores de las incógnitas se siguen enviando por parámetro.

**Planteo:** ahora **una ecuación está repartida en varias tuplas**, así que el map ya no puede calcular el nuevo valor completo: calcula **un término** y el **reduce los suma**.
- **Map:** por cada tupla `<incógnita, coef, valor>`:
	- si `coef == "TI"`, emite `<incógnita, valor>`;
	- si no, emite `<incógnita, valor * incognitas[coef]>` (el coeficiente por el valor actual de la incógnita que afecta).
- **Reduce:** **suma** todos los términos de la incógnita → su nuevo valor.
- **Driver:** igual que en el ejercicio 1.

```python
def fmap(key, value, context):
    coef, valor = value.split("\t")
    if coef == "TI":
        context.write(key, float(valor))
    else:
        context.write(key, float(valor) * context["incognitas"][coef])

def fred(key, values, context):
    context.write(key, sum(values))
```
> Como el reduce es una **suma** (asociativa y conmutativa), se puede usar como **combiner** para reducir los datos que viajan entre el map y el reduce.

3) ¿Cómo plantearía una solución MapReduce al algoritmo secuencial dado?

**Qué hace el algoritmo:** es **K-means** (clustering), con K = 5 grupos y M = 5 dimensiones:
1. Calcula el **promedio** de cada dimensión sobre todos los datos.
2. Arma **K centroides iniciales**: el promedio más un valor aleatorio.
3. Repite hasta que los centroides casi no cambien (`dif < error`):
	- **asigna cada punto al centroide más cercano** (distancia euclídea al cuadrado),
	- **recalcula cada centroide** como el promedio de los puntos que se le asignaron,
	- calcula `dif`: cuánto se movieron los centroides.

**Solución MapReduce:**
- **Job inicial (promedios):** el map emite `<1, (v_1, …, v_M, 1)>` y el reduce suma componente a componente y divide por la cantidad. El driver lee el resultado y genera los K centroides iniciales sumándoles un valor aleatorio.
- **Un job por iteración**, con los **centroides pasados por parámetro** (`setParams`):
	- **Map:** para cada punto, busca el **centroide más cercano** `Q` y emite `<Q, (v_1, …, v_M, 1)>`.
	- **Combiner (opcional):** suma los puntos de cada centroide dentro de cada mapper, para mover menos datos.
	- **Reduce:** para cada centroide `Q`, **suma** los puntos y la cantidad, y **divide** → el nuevo centroide.
- **Driver:** lee los nuevos centroides, calcula `dif` contra los anteriores, actualiza los centroides que recibieron puntos y, si `dif > error`, lanza otra iteración.

```python
def fmap(key, value, context):
    v = [float(x) for x in value.split("\t")]
    C = context["centroides"]
    Q = min(range(len(C)), key=lambda q: sum((C[q][m] - v[m]) ** 2 for m in range(len(v))))
    context.write(Q, v + [1])

def fred(key, values, context):
    suma = None
    for v in values:
        suma = v if suma is None else [a + b for a, b in zip(suma, v)]
    n = suma[-1]
    context.write(key, [s / n for s in suma[:-1]])
```
