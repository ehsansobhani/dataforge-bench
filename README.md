# DataForge Bench

**Real-time data format benchmarking tool for ML pipelines.**

Compare JSON, CSV, Parquet, Protobuf, and Avro across serialization speed, file size, streaming throughput, feature engineering, and ML training — using your own dataset.

![DataForge Bench](https://img.shields.io/badge/React-18-blue) ![Vite](https://img.shields.io/badge/Vite-5-purple) ![Python](https://img.shields.io/badge/Python-3.10+-green) ![License](https://img.shields.io/badge/license-MIT-gray)

---

## Features

| Feature | Description |
|---|---|
| **Upload any dataset** | Drag-drop CSV or JSON files — data never leaves your browser |
| **5 format comparison** | JSON, CSV, Parquet (columnar), Protobuf (binary wire), Avro (schema-embedded) |
| **6 benchmark metrics** | Serialize, Deserialize, File Size, Streaming Throughput, Feature Extraction, ML Train+Inference |
| **Configurable feature engineering** | Z-score, Min-Max, Log, Polynomial, Quantile Binning, Label/One-Hot Encoding, Feature Interactions |
| **6 ML algorithms** | Linear Regression, KNN, Decision Tree, Logistic Regression, K-Means, Naive Bayes |
| **Live progress tracking** | Watch each format pipeline stage complete in real-time |
| **100% client-side** | No server, no API calls — everything runs in the browser |

---

## Quick Start (Frontend)

```bash
# Clone the repo
git clone https://github.com/YOUR_USERNAME/dataforge-bench.git
cd dataforge-bench

# Install dependencies
npm install

# Start dev server
npm run dev
```

Opens at `http://localhost:5173`. Upload a CSV or JSON, configure your pipeline, and hit **Start Benchmark**.

### Build for production

```bash
npm run build
npm run preview
```

---

## Python Backend Benchmark (Optional)

For server-side benchmarking with real `pyarrow`, `fastavro`, and `protobuf` libraries:

```bash
# Install Python dependencies
pip install pyarrow fastavro protobuf cramjam numpy pandas

# Run benchmark (default: 10k records, 3 runs)
python benchmark.py

# Custom options
python benchmark.py --records 100000 --runs 5 --output results.json
```

### CLI Options

| Flag | Default | Description |
|---|---|---|
| `--records` | 10000 | Number of synthetic records to generate |
| `--runs` | 3 | Number of benchmark iterations (results are averaged) |
| `--output` | benchmark_results.json | Output file path |
| `--seed` | 42 | Random seed for reproducibility |

### Sample Output

```
==============================================================================
  DataForge Bench — Real Benchmark Results
  Records: 100,000  |  Runs: 3
==============================================================================

Metric                         JSON          CSV      Parquet     Protobuf         Avro
───────────────────────────────────────────────────────────────────────────────────────
Serialize (ms)               2393          997          412 ★        753          725
Deserialize (ms)              469 ★        734         1046          816          692
File Size (KB)              25.3k         9786         4828 ★       8729         5788
Throughput (MB/s)            41.8 ★       14.7         35.3         12.5          9.2
ML Load (ms)                 1265          284         31.0 ★       1173          991
Feature Extract (ms)          809          305         84.6 ★       1176          979
```

---

## Project Structure

```
dataforge-bench/
├── index.html              # HTML entry point
├── package.json            # Node dependencies
├── vite.config.js          # Vite configuration
├── benchmark.py            # Python CLI benchmark (optional)
├── src/
│   ├── main.jsx            # React entry point
│   └── App.jsx             # Main application (all-in-one)
└── README.md
```

---

## How It Works

### Frontend Pipeline (per format)

```
Upload Dataset ──→ Serialize to Format ──→ Measure File Size
                         │
                         ▼
                   Deserialize Back ──→ Chunked Stream Read
                         │
                         ▼
                  Feature Engineering ──→ ML Train + Inference
                         │
                         ▼
                   Report Metrics
```

### Format Implementations

| Format | Frontend | Python Backend |
|---|---|---|
| JSON | `JSON.stringify/parse` | `json` stdlib |
| CSV | PapaParse | `csv` stdlib |
| Parquet | Columnar storage (PAR1 magic) | `pyarrow.parquet` (Snappy) |
| Protobuf | Binary length-delimited frames | `struct` (varint-style) |
| Avro | Schema-embedded binary (Obj\x01 magic) | `fastavro` (Snappy) |

### ML Algorithms

| Algorithm | Type | Implementation |
|---|---|---|
| Linear Regression | Regression | Normal equation (closed-form) |
| KNN (k=5) | Classification | Brute-force distance |
| Decision Tree | Classification | Single-split stump |
| Logistic Regression | Classification | Gradient descent (100 iter) |
| K-Means (k=3) | Clustering | Lloyd's algorithm (20 iter) |
| Naive Bayes | Classification | Gaussian NB (per-class μ,σ) |

---

## Key Findings

From real Python benchmarks (100k records, 12 mixed-type fields):

- **Parquet dominates ML workloads** — 41× faster data loading than JSON
- **Parquet smallest on disk** — 5.2× compression vs JSON (Snappy + columnar)
- **JSON deserializes fastest** — CPython's C-based parser is heavily optimized
- **Protobuf is compact but not ideal for analytics** — row-oriented decode makes DataFrame conversion expensive

---

## Tech Stack

**Frontend:** React 18, Vite 5, PapaParse, CSS-in-JS  
**Python:** pyarrow, fastavro, numpy, pandas  
**Design:** IBM Plex Mono, Outfit, Syne

---

## License

MIT
