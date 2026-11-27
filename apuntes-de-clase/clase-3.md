# Clase 3 – MapReduce: combiners y múltiples jobs

> Temas: repaso de las etapas map y reduce, función combiner, problemas que requieren varios jobs y su implementación en MRE.

---

## Repaso
### Etapa map
- Trabaja sobre **un split** de los datos.
- Es **fácilmente paralelizable**: se ejecutan **tantos mappers como splits** haya.
- Por cada par clave-valor puede escribir **de 0 a M** pares: `<k1, v1> → list(<k2, v2>)`.
- **Los datos se procesan "como vienen"**: no hay ningún orden, ni por clave ni por valor.

### Etapa reduce
- Trabaja sobre **todas las tuplas que tienen una misma clave**.
- Se **paraleliza por clave**.
- Por cada par clave–lista de valores puede escribir **de 0 a N** pares: `<k2, list(v2)> → list(<k3, v3>)`.
- La función se invoca **una vez por clave**:
	- **No hay forma de saber cuándo es la última invocación.**
	- La única garantía es que, en invocaciones sucesivas, **las claves llegan ordenadas**.
- La lista de valores **solo se puede recorrer una única vez**: **no** se puede acceder por índice, ni adelantar, ni rebobinar.

> Más allá de todos los problemas de un ambiente distribuido (paralelización, comunicación, sincronización), **el programador solo escribe dos pequeños códigos secuenciales: map y reduce**.

---

## Ejemplo: la compra más cara de cada sucursal
Un hipermercado tiene todas las compras del último bimestre de sus sucursales: `<id_sucursal, id_compra, monto>`. Se quiere la **compra de mayor monto** (por sucursal).

**¿Qué hace el map?** Si la clave es `id_sucursal` y el valor trae `(id_compra, monto)`, el map **solo puede pasar los datos** al reduce:
```python
def fmap(key, value, context):
    context.write(key, value)
```
**¿Qué hace el reduce?** Busca el máximo monto de cada sucursal:
```python
def fred(key, values, context):
    max = -1
    for v in values:
        if v[1] > max:
            max = v[1]
            id_c = v[0]
    context.write(key, (id_c, max))
```
**¿Con cuánta información trabaja el reduce?** Con **todo el dataset**: cada compra viaja por la red desde el map hasta el reduce de su sucursal.

Una solución "rebuscada" sería que cada map calcule su propio máximo, pero eso complica la función map, sobre todo si se quiere el máximo **por sucursal**. La solución más elegante, que respeta la filosofía del paradigma, es usar una **función combiner**.

---

## Función combiner
**El problema:** la gran desventaja de un job MapReduce es **la enorme cantidad de datos que se mueven por el cluster** al terminar la etapa map. En la mayoría de los problemas, los reducers reciben todos o gran parte de los datos.

**La solución:** la **función combiner** **minimiza la cantidad de datos que hay que mover** (y que hay que guardar en disco).
- Se ejecuta **con la salida de los mappers**.
- Se ejecuta **en el mismo nodo donde se ejecutó el map**, antes de escribir los datos a disco.
- **Solo trabaja con la salida de ese map** (es un "mini-reduce local").
- **Hadoop no garantiza cuántas veces se invoca**, ni siquiera si se invoca: es solo una **tarea de optimización**. Por eso el resultado del job tiene que ser **correcto con o sin combiner**.

**Interfaz:** su salida es la entrada del reduce, así que **recibe y devuelve pares del mismo tipo `<k2, v2>`**:
```
<k2, list(v2)> ➔ list(<k2, v2>)

<k1, v1> ──map──▶ <k2, v2> ──combiner──▶ <k2, v2> ──reduce──▶ <k3, v3>
```

![](img/map-combiner-reduce.png)

### Ejemplo con los eventos
Sin combiner, cada map envía **un 1 por cada evento**. Con combiner, cada map envía **un solo total por tipo**:
```
Map:       POSITIVO → (1,1,1,1,1,…)   NEGATIVO → (1,1,1)   NEUTRO → (1,1,1,1,…)
Combiner:  POSITIVO → (34)            NEGATIVO → (3)       NEUTRO → (421)
```

![](img/combiner-eventos.png)

El combiner puede ejecutarse **más de una vez** (por ejemplo, sobre resultados de combiners anteriores), y solo cuando el planificador estima que no va a liberar más espacio en RAM se escriben las tuplas intermedias. Por eso, **ni el combiner ni el reduce pueden suponer que los valores son todos 1**: hay que **sumarlos**, no contarlos:
```python
def fcom(key, values, context):
    c = 0
    for v in values:
        c = c + v              # puede recibir (34, 1, 1, ...)
    context.write(key, c)
```
> **El combiner trabaja con la misma filosofía que el reduce.** En la mayoría de los problemas se puede usar **la misma función** como combiner y como reduce, siempre que la operación sea **asociativa y conmutativa** (suma, máximo, mínimo) y que la entrada y la salida tengan **el mismo formato**.

### Variantes del hipermercado
- **Máximo:** el reduce sirve tal cual como combiner, si **escribe en el mismo formato que recibe** (`(id_compra, monto)`). Cada combiner deja solo la compra más cara de su map.
- **Máximo y mínimo:** el map emite `(id_compra, monto, id_compra, monto)`, y el combiner y el reduce mantienen **el máximo y el mínimo** a la vez.
- **Promedio:** **no se puede promediar promedios**. El map emite `(monto, 1)`; el combiner y el reduce **suman montos y cantidades**, y **solo el reduce divide** al final.
- **Desvío estándar:** necesita el promedio. Se puede resolver con **dos jobs** (ver abajo) o en uno solo, acumulando **suma, suma de cuadrados y cantidad**, ya que σ² = Σx²/n − (Σx/n)².

### Combiner en MRE
```python
job = Job(inputDir, outputDir, fMap, fRed)
job.setCombiner(fComb)       # o job.setCombiner(fRed), si sirve la misma función
success = job.waitForCompletion()
```
El combiner recibe una clave y **los valores generados hasta el momento** para esa clave.

---

## Problemas que requieren varios jobs
Muchas veces, resolver un problema complejo requiere **varios jobs, uno detrás de otro**:
```
Job1 ➔ Job2 ➔ Job3 ➔ Job4
```
- **La salida del Job i es la entrada del Job i+1.** La salida del último es el resultado final.
- A cada job se le configura su **mapper** y su **reducer** (y opcionalmente un combiner). Dos jobs pueden usar la misma implementación.
- En general forman un **DAG**: puede haber jobs que leen de distintas fuentes y otros que combinan sus resultados.

### Ejemplo: desvío estándar

$$\sigma = \sqrt{\frac{\sum (x_i - \bar{x})^2}{n}}$$

1. **Job 1 (promedio):** calcula x̄.
2. **Job 2 (desvío):** **recibe el promedio como parámetro** y calcula Σ(x − x̄)² y n.

![](img/dag-desvio-estandar.png)

### Ejemplo: la página más visitada por cada usuario
Un sitio web tiene el log `<id_user, id_page, time>`. Se quiere, **para cada usuario**, la página en la que **más tiempo acumulado** estuvo.
```
id_user  id_page  time
1        3        10
1        5        45
1        3        23
2        2        12
2        3        20
2        2        13
2        4        15
```
**¿Qué clave usa el map del primer job?**
- **Solución 1 – clave `id_user`:** el reduce recibe todas las visitas del usuario, pero tiene que llevar **un acumulado por página** (un diccionario en memoria) y después buscar el máximo. Si un usuario visitó muchas páginas, se complica.
- **Solución 2 – clave `id_page`:** el reduce recibe todos los usuarios de una página, pero **no puede determinar la más visitada de cada usuario**.
- **Solución 3 – clave compuesta `(id_user, id_page)`:** el reduce **suma el tiempo total de cada usuario en cada página**. Es la correcta, pero **resuelve solo la mitad**: hace falta un segundo job.

**Job 1** (tiempo total por usuario y página):
```python
def fmap1(key, value, context):
    id_page, time = value.split("\t")
    context.write((key, id_page), int(time))

def fred1(key, values, context):
    total = 0
    for v in values:
        total += v
    context.write(key, total)
# Salida: (1,3) 33 · (1,5) 45 · (2,2) 25 · (2,3) 20 · (2,4) 15
```
**Job 2** (página con más tiempo, por usuario):
```python
def fmap2(key, value, context):
    id_page, time_acum = value.split("\t")
    context.write(key, (id_page, int(time_acum)))     # clave: id_user

def fred2(key, values, context):
    maxTime = -1
    for v in values:
        if v[1] > maxTime:
            maxTime = v[1]
            maxPage = v[0]
    context.write(key, (maxPage, maxTime))
# Salida: 1 → (5, 45) · 2 → (2, 25)
```
**Driver** (en MRE):
```python
job1 = Job(inputDir, tmpDir, fmap1, fred1)
success = job1.waitForCompletion()
job2 = Job(tmpDir, outputDir, fmap2, fred2)     # lee la salida del job 1
success = job2.waitForCompletion()
```
El segundo job se ejecuta **cuando termina el primero**, y lee **el directorio de salida del primero** (`tmpDir`).

---

## Preguntas para repasar
1. ¿Qué garantías tiene (y cuáles no) la función reduce sobre las claves y la lista de valores?
2. ¿Qué problema resuelve el combiner? ¿Dónde se ejecuta y sobre qué datos?
3. ¿Por qué el resultado de un job tiene que ser correcto con o sin combiner?
4. ¿Por qué el combiner y el reduce del conteo de eventos tienen que sumar en lugar de contar?
5. ¿Cuándo se puede usar la misma función como combiner y como reduce? ¿Qué pasa con el promedio?
6. ¿Cómo se calcula el desvío estándar con MapReduce?
7. En el ejemplo de la página más visitada, ¿por qué la clave compuesta es la mejor opción? ¿Por qué hacen falta dos jobs?
