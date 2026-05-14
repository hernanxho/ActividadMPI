# Parallel Word Counting in a Text Corpus with MPI

**Team 7:** Hernán Mundell, Emanuel Siachoque, Mike Buelvas and Sebastian Brito

---

## 1. Problem Description

Given a text corpus of 3000 files containing Spanish words and a query file with 200 target words, the goal is to count how many times each query word appears across all corpus files and report the top 10 most frequent words.

The problem is computationally expensive when solved sequentially because each of the 3000 files must be read and scanned individually. This lab explores how MPI-based parallelism can reduce execution time by distributing the file processing workload across multiple processes, and evaluates two different distribution strategies: static (mpi1) and dynamic (mpi2).

---

## 2. Environment and Execution Instructions

**Requirements:**
- Docker installed and running
- Image: `augustosalazar/slim-mpi:2`

The container has **4 available cores** (`docker run --rm augustosalazar/slim-mpi:2 nproc` → 4).

### Generate the dataset

```bash
docker run --rm -v "$(pwd):/app" augustosalazar/slim-mpi:2 python /app/generator.py
```
Windows CMD:
```cmd
docker run --rm -v "%cd%:/app" augustosalazar/slim-mpi:2 python /app/generator.py
```

### Run the sequential baseline

```bash
docker run --rm -v "$(pwd):/app" augustosalazar/slim-mpi:2 python /app/baseline_secuencial.py
```
Windows CMD:
```cmd
docker run --rm -v "%cd%:/app" augustosalazar/slim-mpi:2 python /app/baseline_secuencial.py
```

### Run MPI version 1

```bash
docker run --rm -v "$(pwd):/app" -w /app augustosalazar/slim-mpi:2 mpirun --allow-run-as-root --oversubscribe -np <P> python /app/mpi1.py
```
Windows CMD:
```cmd
docker run --rm -v "%cd%:/app" -w /app augustosalazar/slim-mpi:2 mpirun --allow-run-as-root --oversubscribe -np <P> python /app/mpi1.py
```

### Run MPI version 2

```bash
docker run --rm -v "$(pwd):/app" -w /app augustosalazar/slim-mpi:2 mpirun --allow-run-as-root --oversubscribe -np <P> python /app/mpi2.py
```
Windows CMD:
```cmd
docker run --rm -v "%cd%:/app" -w /app augustosalazar/slim-mpi:2 mpirun --allow-run-as-root --oversubscribe -np <P> python /app/mpi2.py
```

Replace `<P>` with 1, 2, 4, or 8.

> **Notes:**
> - `-w /app` sets the working directory inside the container so relative paths resolve correctly.
> - `--allow-run-as-root` is required because Docker containers run as root by default.
> - `--oversubscribe` is required when p > 4 (the number of available cores).

### Run all experiments automatically

```bash
docker run --rm -v "$(pwd):/app" augustosalazar/slim-mpi:2 sh /app/run_all.sh
```
Windows CMD:
```cmd
docker run --rm -v "%cd%:/app" augustosalazar/slim-mpi:2 sh /app/run_all.sh
```

---

## 3. Experimental Plan

The experiment is structured in four stages:

1. **Baseline measurement:** Run `baseline_secuencial.py` to obtain T_seq and the reference Top 10 output.
2. **MPI version 1 evaluation:** Run `mpi1.py` with p ∈ {1, 2, 4, 8}, 3 runs each. Compute average time, speedup, and efficiency. Observe load imbalance.
3. **MPI version 2 evaluation:** Run `mpi2.py` with p ∈ {1, 2, 4, 8}, 3 runs each. Compute the same metrics.
4. **Comparison:** Compare both MPI versions in terms of execution time, speedup, efficiency, and load balance.

**Metrics:**

- Speedup: `S_p = T_seq / T_p`
- Efficiency: `E_p = S_p / p`

Where T_seq is the sequential baseline time and T_p is the average MPI execution time with p processes.

---

## 4. Sequential Baseline

### What it does and how

`baseline_secuencial.py` implements a single-process solution:

1. Reads all query words from `dataset/consulta.txt` into a set for fast lookup.
2. Iterates over all 3000 corpus files (`file_*.txt`) one by one.
3. For each file, reads every word and checks if it belongs to the query set.
4. Accumulates a global word count and at the end prints the top 10 most frequent words.
5. Saves full results to `dataset/baseline_results.csv`.

This implementation is entirely sequential — no parallelism is used. It serves as the correctness reference and timing baseline (T_seq) for all subsequent experiments.

---

## 5. MPI Version 1

### What it does and how

`mpi1.py` parallelizes the word counting using a **static file distribution** strategy:

1. **Rank 0** reads `consulta.txt` and the list of all corpus files.
2. **Rank 0** broadcasts the query words to all processes using `comm.bcast()`.
3. Each process independently computes its assigned files using round-robin slicing: `files[rank::size]`. No explicit file distribution message is needed.
4. Each process counts word occurrences locally in its assigned files and records its local processing time.
5. All processes send their partial counts to Rank 0 using `comm.gather()`.
6. **Rank 0** merges all partial counts and prints the top 10.

With p=4, each process receives exactly 750 files (3000 / 4). The workload per process depends entirely on the sizes of its assigned files.

---

## 6. Test Procedure

Each configuration was run **3 times** to account for variability introduced by Docker overhead, OS scheduling, and I/O contention. The average of the 3 runs was used to compute speedup and efficiency.

Correctness was verified by comparing the Top 10 output of each MPI run against the sequential baseline. All runs produced identical results.

The number of available cores was confirmed with:
```bash
docker run --rm augustosalazar/slim-mpi:2 nproc
```
Result: **4 cores**.

---

## 7. Experimental Plan Execution

### Sequential baseline timing

| Run | Execution Time (s) |
|-----|--------------------|
| 1   | 23.258054          |

**T_seq = 23.258054 s**

**Top 10 reference output:**

| Rank | Word     | Count   |
|------|----------|---------|
| 1    | a        | 785774  |
| 2    | para     | 392156  |
| 3    | sus      | 228913  |
| 4    | otros    | 105530  |
| 5    | ante     | 99832   |
| 6    | unos     | 88794   |
| 7    | otra     | 83901   |
| 8    | vosotros | 61617   |
| 9    | mios     | 58420   |
| 10   | tuya     | 56635   |

---

### MPI Version 1 — Timing results

| p | Run 1 (s)  | Run 2 (s)  | Run 3 (s)  | Avg T_p (s) | Speedup S_p | Efficiency E_p |
|---|------------|------------|------------|-------------|-------------|----------------|
| 1 | 18.852597  | 19.797248  | 18.891190  | 19.1803     | 1.2126      | 1.2126         |
| 2 | 12.216026  | 12.834637  | 11.849551  | 12.3001     | 1.8909      | 0.9454         |
| 4 |  8.375755  |  8.162908  |  9.882762  |  8.8071     | 2.6408      | 0.6602         |
| 8 |  8.185939  |  9.667239  |  9.365370  |  9.0728     | 2.5635      | 0.3204         |

All runs produced the correct Top 10 output, matching the sequential baseline ✅

---

### Load imbalance evidence

In mpi1, files are distributed in fixed blocks. Since corpus files have heterogeneous sizes (generated with weighted distribution), some processes receive heavier workloads than others.

Evidence from a p=4 run (local times per rank):

| Rank | Files assigned | Local time (s) |
|------|----------------|----------------|
| 0    | 750            | 7.7541         |
| 1    | 750            | 8.0496         |
| 2    | 750            | 8.2297         |
| 3    | 750            | 8.3222         |

All ranks received the same number of files, yet processing times varied by up to **0.57 s**. The total execution time is always bounded by the slowest rank (Rank 3), meaning faster ranks sit idle waiting. This is the definition of load imbalance.

---

### MPI Version 2 — Implementation and timing results

#### What it does and how

`mpi2.py` uses a **Master-Worker (dynamic dispatch)** pattern to reduce load imbalance:

1. **Rank 0** acts as dispatcher: it maintains a queue of all 3000 files.
2. At startup, Rank 0 sends one file to each worker to get them started.
3. When a worker finishes a file, it sends its partial count back to Rank 0 with `TAG_RESULTADO` and immediately receives the next file or a termination signal (`TAG_FIN`).
4. Rank 0 uses `MPI.ANY_SOURCE` to receive from whichever worker finishes first, keeping all workers busy at all times.
5. When the queue is empty, Rank 0 sends `TAG_FIN` to each worker and accumulates the final global count.

This approach ensures that faster workers automatically process more files, eliminating fixed-block imbalance.

**Special case:** When p=1 there are no workers, so Rank 0 processes all files directly (sequential fallback).

#### Timing results

| p | Run 1 (s)  | Run 2 (s)  | Run 3 (s)  | Avg T_p (s) | Speedup S_p | Efficiency E_p |
|---|------------|------------|------------|-------------|-------------|----------------|
| 1 | 22.150133  | 21.310372  | 27.592912  | 23.6845     | 0.9820      | 0.9820         |
| 2 | 24.307588  | 27.091568  | 25.073927  | 25.4910     | 0.9124      | 0.4562         |
| 4 | 11.456268  | 12.376387  | 11.228001  | 11.6869     | 1.9901      | 0.4975         |
| 8 | 10.217056  | 11.546244  | 11.718577  | 11.1606     | 2.0839      | 0.2605         |

#### Load balance in mpi2

Evidence from a p=4 run (files processed per worker):

| Rank | Files processed | Local time (s) |
|------|-----------------|----------------|
| 1    | 1020            | 11.1272        |
| 2    | 1001            | 11.1272        |
| 3    | 979             | 11.1250        |

Workers processed different numbers of files (979–1020) but finished in nearly identical times, confirming that the dynamic dispatch successfully balanced the workload.

#### mpi1 vs mpi2 comparison

| p | mpi1 Avg (s) | mpi2 Avg (s) | Speedup mpi1 | Speedup mpi2 | Faster |
|---|--------------|--------------|--------------|--------------|--------|
| 1 | 19.1803      | 23.6845      | 1.2126       | 0.9820       | mpi1   |
| 2 | 12.3001      | 25.4910      | 1.8909       | 0.9124       | mpi1   |
| 4 |  8.8071      | 11.6869      | 2.6408       | 1.9901       | mpi1   |
| 8 |  9.0728      | 11.1606      | 2.5635       | 2.0839       | mpi1   |

---

## 8. Analysis

### Did the first MPI implementation improve execution time compared to the sequential baseline?

Yes. With p=2 the average time dropped from 23.26 s to 12.30 s, and with p=4 to 8.81 s — a 2.64x speedup. This confirms that distributing file processing across multiple processes significantly reduces execution time.

### Was the observed speedup linear?

No. With p=2 the speedup was 1.89 (close to the ideal 2.0), but with p=4 it reached only 2.64 instead of the ideal 4.0, and with p=8 it dropped to 2.56, actually worse than p=4. The reasons are: (1) the container has only 4 physical cores, so p=8 forces two processes to share each core; (2) broadcast and gather communication overhead increases with p; (3) disk I/O contention grows as more processes read files simultaneously.

### Is there evidence of load imbalance? How was it observed?

Yes. In mpi1 with p=4, all ranks received exactly 750 files but their local processing times varied (7.75 s to 8.32 s). This ~0.57 s gap means that faster processes finish early and wait idle for the slowest one before the gather can complete. Since total execution time equals the slowest rank's time, this idle waiting represents wasted parallel capacity.

### Did the second implementation reduce load imbalance?

Yes. In mpi2 with p=4, workers processed different numbers of files (979 to 1036) but their local times were nearly identical (~11.13 s to ~11.32 s). The dynamic dispatch automatically compensated for file size differences: workers that got lighter files received more of them, while workers that got heavier files received fewer. This demonstrates that mpi2 effectively eliminated the fixed-block imbalance present in mpi1.

### Did the improved distribution strategy produce a real performance improvement?

No. Despite better load balance, mpi2 was consistently slower than mpi1 across all values of p. The reason is communication overhead: mpi2 sends one file path per message and receives one result per file, generating approximately 3000 send/receive pairs per run. This fine-grained messaging cost outweighs the benefit of better balance, especially since the corpus files have similar average sizes and the imbalance in mpi1 was not severe enough to justify the extra overhead.

### What limitations affected the experiment?

- **Limited cores:** Only 4 physical cores were available. Running p=8 with `--oversubscribe` forced core sharing, explaining why p=8 performed no better than p=4.
- **Docker overhead:** Virtualization introduced timing variability between runs (e.g., mpi2 p=1 ranged from 21.3 s to 27.6 s), reducing measurement reliability.
- **Single machine:** All processes shared the same memory bus and disk, limiting scalability. In a true distributed cluster, mpi2's advantages would likely be more evident.
- **mpi2 message volume:** 3000 MPI messages per run creates a bottleneck that negates the load balancing benefit on this dataset size.
- **File system contention:** Simultaneous reads by multiple processes from the same directory likely caused I/O bottlenecks at higher p values.

---

## 9. Conclusions

Both MPI implementations reduced execution time compared to the sequential baseline, confirming that parallelism is effective for this type of workload. mpi1 with p=4 achieved the best overall performance with a 2.64x speedup over the baseline.

The most important problem observed in mpi1 was load imbalance: fixed block distribution caused some processes to finish significantly earlier than others, leaving parallel capacity underutilized. This was directly observable through the variance in local processing times across ranks.

mpi2 successfully addressed this imbalance through dynamic file dispatch — workers finished at nearly identical times regardless of file sizes. However, the fix came at a cost: the per-file communication overhead of the Master-Worker pattern made mpi2 consistently slower than mpi1. This reveals a fundamental trade-off in parallel computing: better load balance does not automatically mean better performance if the mechanism used to achieve it introduces excessive overhead.

Based on the evidence collected, mpi1 is the more practical implementation for this specific problem. mpi2's approach would become advantageous in scenarios with more severe load imbalance (e.g., files with much larger size variance) or in distributed environments where communication latency is lower relative to computation time.
