# Clase 5 – Operaciones clásicas con MapReduce

> Temas: cómo expresar en MapReduce las operaciones de una base de datos relacional: filtros, resúmenes (group by), proyecciones y joins. Comparadores de claves y varios maps como entrada de un job.

---

## El problema: una base de datos de un banco "en términos de Big Data"

![](img/modelo-banco.png)

- **Cliente** (ID_Cliente, Nombre, Apellido, DNI, Nacionalidad, FechaNacimiento).
- **CajaDeAhorro** (ID_Caja, ID_Cliente, Saldo). Un cliente tiene **1 a n** cajas.
- **Prestamo** (ID_Caja, Cuotas, Monto). Una caja tiene **0 o 1** préstamo.

La idea es resolver con jobs MapReduce las consultas que en SQL serían triviales.

> **Regla de oro:** lo que el **map emite como clave** decide **cómo se agrupan los datos** y **cuántos reducers pueden trabajar en paralelo**. Si se usa una **sola clave**, todo el trabajo cae en **un único nodo**, que es como tener una solución secuencial: justo lo que queremos evitar.

---

## Resumen (group by)
```sql
SELECT Sum(Saldo) FROM CajaDeAhorro GROUP BY ID_Cliente
```
- **Map:** emite `<ID_Cliente, Saldo>`. **La clave es el campo del GROUP BY.**
- **Reduce:** recibe todos los saldos de un cliente y los suma.
```python
map(key, value):
    write(value["ID_Cliente"], value["Saldo"])

reduce(key, values):
    acum = 0
    for v in values:
        acum = acum + v
    write(key, acum)
```

## Filtro (where)
```sql
SELECT * FROM Prestamo WHERE Cuotas = 36
```
- **Map:** **filtra**: solo emite los préstamos que tienen 36 cuotas.
- **Reduce:** no tiene que hacer nada más; **solo escribe** lo que recibe.
```python
map(key, value):
    if value["Cuotas"] == 36:
        write(value["ID_Caja"], value["Cuotas"] + value["Monto"])

reduce(key, values):
    write(key, values[0])
```
> Todo el trabajo del filtro lo hace el map, que es la etapa que más se paraleliza (un mapper por split).

## Proyección (select de columnas)
```sql
SELECT Apellido, Nombre FROM Cliente
```
- **Map:** emite `<Apellido + Nombre, None>`. El valor no importa.
- **Reduce:** puede haber **varios clientes con el mismo apellido y nombre**, que llegan juntos como una lista de valores. Para respetar el SELECT (sin DISTINCT), escribe **una tupla por cada valor**:
```python
reduce(key, values):
    for v in values:
        write(key, None)
```

### Con DISTINCT
```sql
SELECT DISTINCT Apellido, Nombre FROM Cliente
```
El mismo map, pero el reduce escribe **una sola tupla por clave**, porque el agrupamiento por clave ya elimina los repetidos:
```python
reduce(key, values):
    write(key, None)
```

---

## Join
```sql
SELECT * FROM CajaDeAhorro AS CA INNER JOIN Prestamo AS P ON CA.ID_Caja = P.ID_Caja
```
**Idea:** el map usa como **clave el campo del join** (ID_Caja). Así, la caja y su préstamo llegan **al mismo reduce**, que los **concatena**.

Hay que contemplar varias situaciones:

**Fuente de los datos:**
1. **Un único map:** sirve si, mirando la tupla, **se puede saber de qué tabla viene** (`if value is CajaDeAhorro`).
2. **Más de un map:** si no se puede distinguir, hay **un map por tabla**, y a cada uno se le asigna como entrada una tabla distinta (un directorio distinto del HDFS).

**Tipo de join:**
1. **1 a 1** (o 0 a 1).
2. **1 a n.**

### Primer problema: ¿cuál es cuál?
MapReduce **no garantiza el orden** de los valores que llegan al reduce: `values[0]` puede ser la caja o el préstamo. Por eso `values[0] + values[1]` puede dar columnas en distinto orden según la clave.

**Solución:** cada map **etiqueta** el valor con su tabla de origen:
```python
mapCA(key, value):
    write(value["ID_Caja"], ("CA", value))

mapP(key, value):
    write(value["ID_Caja"], ("P", value))

reduce(key, values):
    prestamo = None
    for v in values:
        if v[0] == "CA":
            caja_de_ahorro = v[1]
        else:
            prestamo = v[1]
    if prestamo != None:                   # relación 0 a 1: no todas las cajas tienen préstamo
        write(key, caja_de_ahorro + prestamo)
```
El `if prestamo != None` resuelve el caso **0 a 1**: el INNER JOIN solo escribe las cajas que **sí** tienen préstamo.

### Segundo problema: join 1 a n
```sql
SELECT * FROM CajaDeAhorro AS CA INNER JOIN Cliente AS C ON CA.ID_Cliente = C.ID_Cliente
```
Ahora, por cada cliente llegan **varias cajas**, y hay que escribir **una tupla de salida por caja**, cada una concatenada con los datos del cliente. Pero **no sabemos en qué posición de la lista va a llegar el cliente**: si llega último, ya pasamos por las cajas sin tener sus datos.

**Solución: "meter mano" en las etapas intermedias de shuffle y sort.**
- **Shuffle:** decide **a qué reducer va cada clave** (todas las tuplas de una misma clave van al mismo reducer).
- **Sort:** **ordena por clave** las tuplas que recibe un mismo reducer.

![](img/etapa-shuffle.png)

Queremos **agrupar por ID de cliente** pero **ordenar de modo que el cliente llegue primero**:
1. **Clave compuesta:** `("C", ID_Cliente)` para el cliente y `("CA", ID_Cliente)` para las cajas.
2. **Comparador de shuffle:** compara **solo el ID del cliente** (`key[1]`), así el cliente y sus cajas van **al mismo reducer**.
3. **Comparador de sort:** compara **la etiqueta** (`key[0]`), y "C" va antes que "CA", así **el cliente es el primer valor**.

```python
mapCA(key, value):
    write(("CA", value["ID_Cliente"]), value)

mapC(key, value):
    write(("C", value["ID_Cliente"]), value)

reduce(key, values):
    cliente = values[0]                  # garantizado por el comparador de sort
    for caja_de_ahorro in values[1:]:
        write(key, cliente + caja_de_ahorro)

def cmpShuffle(key1, key2):              # 0 → iguales; -1 → key1 < key2; 1 → key1 > key2
    if key1[1] == key2[1]: return 0
    elif key1[1] < key2[1]: return -1
    else: return 1

def cmpSort(key1, key2):
    if key1[0] == key2[0]: return 0
    elif key1[0] == "C": return -1
    else: return 1
```

---

## En el emulador MRE

**Varios maps como entrada de un job:**
```python
job = Job(inputDir1, outputDir, fMap1, fRed)
job.addInputPath(inputDir2, fMap2)
job.addInputPath(inputDir3, fMap3)
success = job.waitForCompletion()
```

**Comparadores personalizados:** reciben dos claves intermedias (k2) y devuelven **0** si son iguales, **-1** si la primera es menor y **1** si es mayor.
```python
job.setShuffleCmp(fShuffleCmp)
job.setSortCmp(fSortCmp)
```
- Ej. de shuffle: comparar palabras **por su primera letra** → todas las palabras que empiezan con la misma letra van al mismo reducer.
- Ej. de sort: comparar palabras **por su longitud** → cada reducer recibe sus palabras ordenadas de más cortas a más largas.

---

## Consulta compleja: encadenar jobs
```sql
SELECT count(Año(Nacimiento))
FROM Cliente AS C INNER JOIN CajaDeAhorro AS CA ON C.ID_Cliente = CA.ID_Cliente
WHERE Nacionalidad = "ARG" AND Saldo < 0
  AND CA.ID_Caja IN (SELECT ID_Caja FROM Prestamo AS P INNER JOIN CajaDeAhorro AS CA
                     ON P.ID_Caja = CA.ID_Caja WHERE Cuotas > 36)
GROUP BY Año(Nacimiento)
HAVING Count(Año(Nacimiento)) > 50
```
Se descompone en un **DAG de jobs**, uno por operación:

![](img/planteo-consulta-compleja.png)

1. **Filtros:** clientes con nacionalidad "ARG", cajas con saldo < 0 y préstamos con más de 36 cuotas.
2. **Join** cajas (filtradas) – préstamos (filtrados).
3. **Join** clientes (filtrados) – resultado anterior.
4. **Group by** año de nacimiento (contar).
5. **Filtro** count > 50 (HAVING).

**Optimización:** varios pasos se pueden **fusionar**. Los filtros se pueden hacer **dentro del map de un join** (el map del join directamente no emite las tuplas que no pasan el filtro), y el HAVING se puede hacer **en el reduce del group by** (solo escribe si `c > 50`). Así se reduce la cantidad de jobs, y cada job evitado es una lectura y escritura menos en el disco.

**¿Se puede hacer todo en un único job? No.** Las operaciones necesitan **agrupar por claves distintas**: el join cajas–préstamos agrupa por **ID_Caja**, el join con clientes por **ID_Cliente** y el conteo por **año de nacimiento**. Un job tiene **una sola etapa de agrupamiento** (shuffle) por una clave, así que hacen falta al menos tantos jobs como agrupamientos distintos.

---

## Preguntas para repasar
1. ¿Qué emite el map y qué hace el reduce en un group by, en un filtro y en una proyección?
2. ¿Qué cambia en el reduce cuando la proyección tiene DISTINCT?
3. ¿Por qué hay que etiquetar los valores en un join? ¿Cuándo hace falta un map por tabla?
4. ¿Cómo se resuelve un join 0 a 1? ¿Y uno 1 a n?
5. ¿Qué hacen las etapas de shuffle y sort, y para qué se personalizan sus comparadores?
6. ¿Por qué no se puede resolver la consulta compleja en un único job?
