from mpi4py import MPI
import os
import time
from collections import Counter

comm = MPI.COMM_WORLD
rank = comm.Get_rank()
size = comm.Get_size()

DATASET_DIR = "dataset"

# Etiquetas para los mensajes entre procesos
TAG_TRABAJO = 1    # "aquí tienes un archivo para procesar"
TAG_RESULTADO = 2  # "aquí está mi conteo parcial"
TAG_FIN = 3        # "ya no hay más trabajo, termina"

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

if rank == 0:
    # Caso especial: si solo hay 1 proceso, procesar todo directamente
    if size == 1:
        conteo_local = Counter()
        for archivo in todos_los_archivos:
            with open(archivo, "r", encoding="utf-8") as f:
                for linea in f:
                    for palabra in linea.split():
                        if palabra.lower() in palabras_set:
                            conteo_local[palabra.lower()] += 1
        freq_global = conteo_local
    else:
        cola = list(todos_los_archivos)
        workers_activos = size - 1
        
        for worker in range(1, size):
            if cola:
                archivo = cola.pop(0)
                comm.send(archivo, dest=worker, tag=TAG_TRABAJO)
            else:
                comm.send(None, dest=worker, tag=TAG_FIN)
                workers_activos -= 1
        
        freq_global = Counter()
        
        while workers_activos > 0:
            status = MPI.Status()
            conteo_parcial = comm.recv(source=MPI.ANY_SOURCE, 
                                       tag=TAG_RESULTADO, 
                                       status=status)
            worker = status.Get_source()
            freq_global.update(conteo_parcial)
            
            if cola:
                archivo = cola.pop(0)
                comm.send(archivo, dest=worker, tag=TAG_TRABAJO)
            else:
                comm.send(None, dest=worker, tag=TAG_FIN)
                workers_activos -= 1
else:  # rank != 0
    t_local_inicio = time.perf_counter()
    archivos_procesados = 0
    conteo_local = Counter()
    
    while True:
        status = MPI.Status()
        mensaje = comm.recv(source=0, tag=MPI.ANY_TAG, status=status)
        
        if status.Get_tag() == TAG_FIN:
            break
        
        archivo = mensaje
        archivos_procesados += 1
        
        # Conteo SOLO de este archivo
        conteo_archivo = Counter()
        with open(archivo, "r", encoding="utf-8") as f:
            for linea in f:
                for palabra in linea.split():
                    if palabra.lower() in palabras_set:
                        conteo_archivo[palabra.lower()] += 1
        
        # Mandar solo el conteo de este archivo
        comm.send(conteo_archivo, dest=0, tag=TAG_RESULTADO)

    t_local = time.perf_counter() - t_local_inicio
    print(f"[Rank {rank}] archivos procesados: {archivos_procesados} | "
        f"tiempo local: {t_local:.4f}s")
    
if rank == 0:
    elapsed = time.perf_counter() - t_total_inicio
    print(f"[Rank 0] rol: despachador | tiempo total: {elapsed:.4f}s")
    
    top10 = freq_global.most_common(10)
    
    print(f"\nTop 10 palabras:")
    for palabra, cuenta in top10:
        print(f"  {palabra}: {cuenta}")
    
    print(f"\nEXECUTION_TIME={elapsed:.6f}")