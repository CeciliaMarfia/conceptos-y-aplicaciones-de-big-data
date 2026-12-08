# TP1: Hadoop MapReduce

Trabajo práctico presencial sobre Hadoop MapReduce, resuelto en grupo con Fede ([@fededobal](https://github.com/fededobal)) y Nicky ([@YanellaNicoleLoyola](https://github.com/YanellaNicoleLoyola)). El material original está en el repositorio del grupo: [fededobal/bigdata](https://github.com/fededobal/bigdata).

## Contenido

- `enunciado-tp1.pdf`: enunciado del TP.
- `MRE.py`: emulador de MapReduce usado por la cátedra.
- `punto1.py` a `punto4.py`: resolución de cada punto.
- `datos/`: datasets de apuestas (`estandar/`, `premium/`, `platinium/`).
- `salidas/`: resultado de cada punto.

## Cómo ejecutarlo

Desde esta carpeta:

```bash
python3 punto1.py
```

Cada script lee de `datos/` y escribe su resultado en `salidas/puntoN/output.txt`.
