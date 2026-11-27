# Clase 10 – Procesamiento de flujos de datos (*stream processing*)

> Temas: qué es un flujo de datos, estrategias y ventanas de tiempo, entrenamiento off-line y on-line, requisitos de un algoritmo de streaming, ejemplos (promedio y recomendador) y ALS.

---

## ¿Qué es un flujo de datos?
- El flujo de datos es **continuo**; la frecuencia con que llegan los datos depende del problema.
- Los datos se **recolectan en tiempo real**.
- **No se almacenan** (no se guardan todos para después entrenar un modelo).

**Ejemplos:**
- Redes sociales: Twitter, Facebook, Instagram.
- Transacciones bancarias o de criptomonedas (Bitcoin).
- Monitoreo de redes: detección de intrusiones, logs de servidores.
- Sensores en tiempo real e **Internet de las Cosas (IoT)**.
- Análisis climático.
- Información de dispositivos *wearable*.

> **Batch vs. stream:** en batch, los datos **ya están guardados** y se procesan todos juntos, como en MapReduce. En stream, los datos **llegan de a uno, sin fin**, y hay que procesarlos a medida que llegan.

---

## Estrategias para tratar el flujo
1. **El dato se recibe, se usa y se descarta.**
2. **Ventana temporal:** se guardan **los últimos n datos** (o los de un período) recibidos.

### Ventanas de tiempo
| Ventana | Qué datos considera |
|---|---|
| **Landmark window** | **Todos los datos desde un momento de inicio fijo** (el *landmark*) hasta el tiempo actual. La ventana **crece** con el tiempo |
| **Sliding window** | **Solo los datos de una ventana de tamaño fijo w** que **se desliza** con el tiempo: entran los nuevos y salen los más viejos |
| **Fading window (*damped*)** | Todos los datos desde el inicio, pero **con pesos que decrecen** con la antigüedad (por ejemplo 1; 0,99; 0,98; 0,97…): **los datos recientes pesan más** |
| **Tilted-time window** | Guarda los datos con **distinta granularidad según su antigüedad**: lo reciente con mucho detalle (por ejemplo, cada 15 minutos) y lo viejo resumido (por hora, por día…) |

![](img/ventanas-landmark-sliding.png)
![](img/ventanas-fading-tilted.png)

---

## Algoritmos de streaming como modelos predictores
Por lo general se usan como **modelos predictores**:
- **El modelo se entrena de antemano** (off-line) y se usa sobre el stream.
- **El modelo se entrena con el propio stream** (on-line). Esta variante puede **seguir entrenando y predecir al mismo tiempo**.

### Entrenamiento off-line
Se entrena **una vez** con un dataset guardado (con **MapReduce o Spark**). El modelo resultante se usa para **predecir** sobre el flujo de ejemplos no etiquetados.

![](img/entrenamiento-offline.png)

### Entrenamiento on-line
El modelo **se actualiza continuamente**:
- Con el **flujo de ejemplos etiquetados** se **prueba** el modelo (test) y se lo **sigue entrenando** (aprendizaje).
- Con los **ejemplos no etiquetados**, el modelo hace **predicciones**.

![](img/entrenamiento-online.png)

---

## Requisitos de un algoritmo de streaming
Tiene que cuidar **tres aspectos**:
- **Velocidad:** procesar cada dato nuevo **en el menor tiempo posible** (los datos no esperan).
- **Memoria:** ocupar **la menor cantidad de RAM posible** (no se puede guardar todo el flujo).
- **Eficacia:** clasificar o predecir los datos nuevos **con la mayor eficacia posible**.

Para diseñar un algoritmo de streaming hay que responder **tres preguntas**:
1. **¿Cuál es el modelo?** (qué se guarda en memoria)
2. **¿Cómo se actualiza?** (qué se hace con cada dato nuevo)
3. **¿Cómo se responde?** (cómo se obtiene el resultado en cualquier momento)

---

## Ejemplo: cálculo del promedio
Se quiere el **promedio de los valores** que llegan por un stream, y **en todo momento** tiene que poder devolverse el promedio actual.

1. **Modelo:** solo dos números (no se guardan los datos):
```python
n = 0
acumulado = 0
```
2. **Actualización** con cada dato:
```python
def newExample(value):
    n = n + 1
    acumulado = acumulado + value
```
3. **Respuesta:**
```python
def getResponse():
    return acumulado / n
```
Cumple los tres requisitos: **actualiza en tiempo constante**, usa **memoria constante** (dos números) y da el **promedio exacto**.

---

## Ejemplo: recomendador
Un sitio de ventas quiere **recomendar tres productos relacionados** cuando un usuario mira un producto. El flujo tiene tuplas `<user, page, time>`.

**Idea:** el **tiempo que un usuario pasa** en la página de un producto representa **su interés** en ese producto.

1. **Modelo:** una **matriz usuarios × productos** con el tiempo acumulado, inicializada en 0:
```python
for i in 1..cantUsuarios:
    for j in 1..cantProductos:
        visitas[i][j] = 0
```
2. **Actualización:**
```python
def newExample(user, page, time):
    visitas[user][page] += time
```
3. **Respuesta (recomendación):** `getResponse(user, page)` busca **productos relacionados**. Por ejemplo, los que más tiempo acumularon **otros usuarios interesados en ese mismo producto**.

**El problema:** la matriz es **enorme y casi vacía** (cada usuario ve muy pocos productos), y no sabemos el interés de un usuario en los productos que **todavía no vio**. Para estimarlo se usa **ALS**.

### ALS (*Alternating Least Squares*)
Es un **algoritmo de recomendación** (está implementado en MLlib) que **completa los valores faltantes** de la matriz **R** (usuarios × productos).

- **Factoriza** R como el producto de dos matrices mucho más chicas: **U** (usuarios × k) y **T** (k × productos), donde **k** es una cantidad chica de "factores latentes" (características ocultas que explican los gustos):

$$R \approx U \times T$$

- **U y T se calculan de forma iterativa, alternando:** se fija T y se calcula U por mínimos cuadrados; después se fija U y se calcula T; y así sucesivamente hasta converger. De ahí el nombre: *alternating least squares*. El parámetro λ regulariza (evita el sobreajuste).
- **Recomendación:** el valor estimado del usuario *j* para el producto *i* es **el producto de la fila de *j* en U por la columna de *i* en T**. Así se obtiene una estimación incluso para los productos que el usuario nunca vio, y se recomiendan los de mayor valor estimado.

![](img/als-recomendacion.png)

---

## Problemas típicos de stream processing
- Clustering.
- Clasificación.
- Minado de patrones frecuentes.
- Detección de cambios.
- Reducción de dimensionalidad.
- Predicción.
- Consultas.
- Join de streams.

---

## Preguntas para repasar
1. ¿Qué caracteriza a un flujo de datos? Dá ejemplos.
2. ¿Qué estrategias hay para tratar un flujo? Explicá los cuatro tipos de ventanas de tiempo.
3. Diferencia entre entrenamiento off-line y on-line.
4. ¿Qué tres aspectos tiene que cuidar un algoritmo de streaming?
5. ¿Cuáles son las tres preguntas para diseñar un algoritmo de streaming? Aplicalas al promedio.
6. ¿Cómo funciona el recomendador y qué problema resuelve ALS?
