# TP2: Spark

Trabajo práctico presencial sobre Spark (RDD), resuelto en grupo con Fede ([@fededobal](https://github.com/fededobal)) y Nicky ([@YanellaNicoleLoyola](https://github.com/YanellaNicoleLoyola)). El material original está en el repositorio del grupo: [fededobal/bigdata](https://github.com/fededobal/bigdata).

## Contenido

- `enunciado-tp2.pdf`: enunciado del TP.
- `punto1.py` a `punto4.py`: resolución de cada punto con PySpark.
- `dataset.txt`: dataset del TP.
- `salidas/`: resultado de los puntos 1, 3 y 4 (el punto 2 imprime su resultado por consola).

## Cómo ejecutarlo

Hace falta tener PySpark instalado. Desde esta carpeta (los scripts usan rutas relativas):

```bash
python3 punto1.py
```

Spark no sobrescribe una carpeta de salida que ya existe, así que antes de volver a correr un punto hay que borrar su carpeta en `salidas/`.
