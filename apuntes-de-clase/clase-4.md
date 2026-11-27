# Clase 4 – MapReduce: problemas iterativos y parametrización

> Temas: problemas que requieren varios jobs, método de Jacobi, parametrización de tasks y desarrollo con el emulador MRE.

---

### Algoritmos Iterativos
Muchos problemas necesitan **iterar varias veces sobre el mismo conjunto de datos**:
- cálculo de índices,
- clustering,
- árboles de clasificación,
- redes neuronales,
- algoritmos evolutivos,
- metaheurísticas de optimización,
- simulación, etc.

MapReduce **no tiene iteración propia**: un job lee los datos, los procesa y escribe el resultado. Para iterar, el **driver** (el programa principal) **ejecuta un job por iteración** dentro de un ciclo, y usa los **resultados parciales** de cada job para decidir si sigue.

![DAG de un proceso iterativo](img/dag-proceso-iterativo.png)

---

#### Método de Jacobi
El método de Jacobi es un método iterativo usado para resolver **sistemas de ecuaciones lineales cuadrados** (igual cantidad de ecuaciones que de incógnitas):
```
X - 3 Y - 1/2 Z = 1 
-1/10 X + Y - 1/10 Z = -4 
-1/2 X – 1/2 Y + Z = 1
```

**Paso 1 – Despejar:** en cada ecuación se despeja **una incógnita distinta**:
```
X(i+1) =  1 +    3 Y(i)  + 1/2 Z(i)
Y(i+1) = -4 + 1/10 X(i)  + 1/10 Z(i)
Z(i+1) =  1 +  1/2 X(i)  + 1/2 Y(i)
```

**Paso 2 – Valor inicial:** se arranca con un **valor arbitrario** para cada incógnita. Ej.: X0 = 1, Y0 = 2, Z0 = 3.

**Paso 3 – Iterar:** con los valores de la iteración *i* se calculan **todas** las incógnitas de la iteración *i+1*:
```
X1 = 1 + 3·2 + 1/2·3     =  8.5
Y1 = -4 + 1/10·1 + 1/10·3 = -3.6
Z1 = 1 + 1/2·1 + 1/2·2    =  2.5
```
Iteración 2: (X2 = -8,55; Y2 = -2,9; Z2 = 3,45), y así sucesivamente.

**Paso 4 – Condición de fin:** el método termina cuando la **diferencia entre los valores de dos iteraciones consecutivas** es **menor a un error preestablecido**:

$$dif = (X_{i+1}-X_i)^2 + (Y_{i+1}-Y_i)^2 + (Z_{i+1}-Z_i)^2 < error$$

```python
error = 0.01
dif = 1
incog = {"X": 1, "Y": 2, "Z": 3}
while dif >= error:
    nuevas = calcular(incog)          # ← esto es un Job
    dif = suma de (nueva - vieja)^2
    incog = nuevas
```

Con error = 0,01, el ejemplo converge en la **iteración 39** (X ≈ -49,32; Y ≈ -11,87; Z ≈ -29,55).

![](img/jacobi-iteraciones.png)

---

### Método de Jacobi en MapReduce

**Formato del dataset:** una línea por ecuación, ya despejada:
```
<var_i, t_i, c_1, c_2, ..., c_N>
```
- `var_i` → qué incógnita se calcula con esa ecuación (en el emulador MRE es la **clave**, porque es la primera columna antes del tabulador).
- `t_i` → el **término independiente** de esa ecuación.
- `c_1 ... c_N` → los **coeficientes** de cada incógnita en esa ecuación (el coeficiente de la propia incógnita es 0).

Ejemplo:
```
X   1    0     3     1/2
Y  -4   1/10   0     1/10
Z   1   1/2   1/2    0
```

#### ¿Cómo se implementan el map y el reduce?
- **Map:** cada invocación recibe **una ecuación** y calcula el **nuevo valor de esa incógnita** (el de la iteración i+1) usando los valores de la iteración i. Emite `<incógnita, nuevo_valor>`.
	- Truco: se arma el vector de valores como `(1, X, Y, Z)`. Así, al multiplicar por `(t_i, c_1, c_2, c_3)` y sumar, el término independiente queda multiplicado por 1.
- **Reduce:** cada incógnita llega **una sola vez** (hay una ecuación por incógnita), así que el reduce **solo escribe el valor recibido** (función identidad).

```python
def fmap(key, value, context):
    vars = context["incognitas"]          # [1, X_i, Y_i, Z_i]  (llega por parámetro)
    coefs = value.split("\t")             # [t_i, c_1, c_2, c_3]
    res = 0
    for i in range(len(coefs)):
        res = res + vars[i] * float(coefs[i])
    context.write(key, res)               # <X, X_{i+1}>

def fred(key, values, context):
    for v in values:
        res = v
    context.write(key, res)
```

#### ¿Cuál es el problema al cambiar de iteración?
Si los valores de las incógnitas están **escritos fijos en el código del map** (`vars = (1, 1, 2, 3)`), todos los jobs usarían siempre los valores iniciales. En cada iteración hay que **reemplazarlos por los nuevos** (por ejemplo, `(1, 8.5, -3.6, 2.5)` en la segunda).

Además, hay que garantizar que **todas las ecuaciones de la nueva iteración usen los valores de la misma iteración anterior**. Esto es lo que distingue a Jacobi: no se mezclan valores viejos con nuevos dentro de una misma iteración.

La solución es la **parametrización de jobs**.

---

### Parametrización
A veces es útil **pasarles parámetros a los jobs**. Los valores **se setean en el driver** y **se envían a los TaskTrackers** que ejecutan los mappers y los reducers.

En el emulador MRE se hace con **`job.setParams(diccionario)`**, y desde el map o el reduce se leen con **`context["clave"]`**:

```python
job = Job(inputDir, outputDir, fmap, fred)
job.setParams({"param1": 3, "param2": 5})
success = job.waitForCompletion()

def fmap(key, value, context):
    words = value.split()
    for w in words:
        if len(w) > context["param1"]:
            context.write(w, 1)
```

**Ejemplo – WordCount extendido:** cuenta las palabras de **más de 5 caracteres** y devuelve solo las que aparecen **más de 10 veces**:
```python
def fmap(key, value, context):
    for w in value.split():
        if len(w) > context["min_len"]:
            context.write(w, 1)

def fred(key, values, context):
    c = 0
    for v in values:
        c = c + 1
    if c > context["min_ocur"]:
        context.write(key, c)

job = Job(inputDir, outputDir, fmap, fred)
job.setParams({"min_len": 5, "min_ocur": 10})
success = job.waitForCompletion()
```

### Método de Jacobi en MapReduce: el driver
1. Inicialmente el driver **envía un valor arbitrario para cada incógnita** (por parámetro).
2. Esos valores llegan a **todos los TaskTrackers**.
3. Terminado el job, el driver **lee los resultados** del directorio de salida y los usa para:
	- **calcular el error** y chequear la condición de fin,
	- **enviarlos de nuevo** a los TaskTrackers en una nueva iteración, si hay que seguir.

```python
incog = [1, 1, 2, 3]                    # [1, X0, Y0, Z0]
dif = 1
while dif >= 0.01:
    job = Job(inputDir, outputDir, fmap, fred)
    job.setParams({"incognitas": incog})
    job.waitForCompletion()
    nuevas = leer_salida(outputDir)      # [1, X1, Y1, Z1]
    dif = sum((n - v) ** 2 for n, v in zip(nuevas, incog))
    incog = nuevas
```

> **Esquema general de un proceso iterativo en MRE:** `while continuar: job = Job(...); job.waitForCompletion(); continuar = evaluarFin()`. `evaluarFin` lee el resultado del job (en `outputDir`) para decidir si hay que seguir.

---

## Preguntas para repasar
1. ¿Por qué MapReduce necesita un job por iteración para resolver problemas iterativos? ¿Quién controla el ciclo?
2. Explicá el método de Jacobi y su condición de fin.
3. ¿Qué hacen el map y el reduce en la implementación de Jacobi? ¿Por qué el reduce es la identidad?
4. ¿Cuál es el problema al pasar de una iteración a la siguiente y cómo lo resuelve la parametrización?
5. ¿Cómo se pasan y cómo se leen los parámetros en el emulador MRE?
