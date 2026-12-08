# TP3: Spark Streaming

Trabajo práctico presencial sobre Spark Streaming, resuelto en grupo con Fede ([@fededobal](https://github.com/fededobal)) y Nicky ([@YanellaNicoleLoyola](https://github.com/YanellaNicoleLoyola)). El material original está en el repositorio del grupo: [fededobal/bigdata](https://github.com/fededobal/bigdata).

## Contenido

- `enunciado-tp3.pdf`: enunciado del TP.
- `punto1.py` a `punto3.py`: resolución de cada punto con Spark Streaming (DStreams).
- `dataset/`: archivos `stream1.csv` a `stream10.csv` para simular el stream.

## Cómo ejecutarlo

Hace falta tener PySpark instalado. Desde esta carpeta:

```bash
mkdir -p stream
python3 punto1.py
```

El programa lee los archivos nuevos que aparecen en `stream/` cada 15 segundos. Mientras corre, copiá de a uno los archivos de `dataset/` a `stream/` para simular la llegada de datos. La carpeta `buffer/` se crea sola para el checkpoint. `stream/` y `buffer/` no se suben al repo.
