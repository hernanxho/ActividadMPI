from mpi4py import MPI
import os
import time
from collections import Counter

comm = MPI.COMM_WORLD
rank = comm.Get_rank()
size = comm.Get_size()

DATASET_DIR = "dataset"

if rank == 0:
    t_total_inicio = time.perf_counter()

    consulta_path = os.path.join(DATASET_DIR, "consulta.txt")
    with open(consulta_path, "r", encoding="utf-8") as f:
        palabras_consulta = [l.strip().lower() for l in f if l.strip()]

    todos_los_archivos = sorted([
        os.path.join(DATASET_DIR, f)
        for f in os.listdir(DATASET_DIR)
        if f.startswith("file_") and f.endswith(".txt")
    ])
else:
    palabras_consulta = None
    todos_los_archivos = None
    
palabras_consulta = comm.bcast(palabras_consulta, root=0)
palabras_set = set(palabras_consulta)

todos_los_archivos = comm.bcast(todos_los_archivos, root=0)

mis_archivos = todos_los_archivos[rank::size]

t_local_inicio = time.perf_counter()

conteo_local = Counter()
for archivo in mis_archivos:
    with open(archivo, "r", encoding="utf-8") as f:
        for linea in f:
            for palabra in linea.split():
                if palabra.lower() in palabras_set:
                    conteo_local[palabra.lower()] += 1

t_local_fin = time.perf_counter()
t_local = t_local_fin - t_local_inicio

print(f"[Rank {rank}] archivos asignados: {len(mis_archivos)} | "
      f"tiempo local: {t_local:.4f}s")

todos_los_conteos = comm.gather(conteo_local, root=0)

if rank == 0:
    elapsed = time.perf_counter() - t_total_inicio
    
    # Sumar todos los conteos parciales
    freq_global = Counter()
    for conteo in todos_los_conteos:
        freq_global.update(conteo)

    top10 = freq_global.most_common(10)
    
    print(f"\nTop 10 palabras:")
    for palabra, cuenta in top10:
        print(f"  {palabra}: {cuenta}")
    
    print(f"\nEXECUTION_TIME={elapsed:.6f}")