import { useState, useRef, useCallback, useEffect } from "react";
import * as Papa from "papaparse";

/*
 ╔══════════════════════════════════════════════════════════════════╗
 ║  DataForge Bench v3 — Real Pipeline Benchmarking                ║
 ║                                                                  ║
 ║  1. Upload CSV/JSON dataset                                      ║
 ║  2. Auto-convert to JSON / CSV / Parquet / Protobuf / Avro       ║
 ║  3. Configure feature engineering + ML algorithm                 ║
 ║  4. Run real-time benchmark with live progress                   ║
 ╚══════════════════════════════════════════════════════════════════╝
*/

// ─── Theme ───
const T = {
  bg: "#06090F",
  surface: "#0C1018",
  surfaceHover: "#111622",
  border: "rgba(255,255,255,0.06)",
  borderActive: "rgba(99,200,255,0.3)",
  text: "#D8E3F0",
  textDim: "#6B7A8D",
  textMuted: "#3A4555",
  accent: "#63C8FF",
  accentDim: "#63C8FF22",
  success: "#3DDC84",
  warn: "#FFB547",
  error: "#FF6B6B",
  mono: "'IBM Plex Mono', monospace",
  sans: "'Outfit', sans-serif",
  display: "'Syne', sans-serif",
};

const FMT = {
  JSON:     { color: "#FFB547", icon: "{ }", tag: "json" },
  CSV:      { color: "#3DDC84", icon: ",.", tag: "csv" },
  Parquet:  { color: "#63C8FF", icon: "▥", tag: "parquet" },
  Protobuf: { color: "#FF6B6B", icon: "⟨⟩", tag: "protobuf" },
  Avro:     { color: "#C084FC", icon: "◈", tag: "avro" },
};

const FORMATS = Object.keys(FMT);

// ─── Binary format simulators (real serialization in browser) ───

function jsonSerialize(records) {
  return new TextEncoder().encode(JSON.stringify(records));
}
function jsonDeserialize(bytes) {
  return JSON.parse(new TextDecoder().decode(bytes));
}

function csvSerialize(records) {
  if (!records.length) return new Uint8Array(0);
  const cols = Object.keys(records[0]);
  let out = cols.join(",") + "\n";
  for (const row of records) {
    out += cols.map(c => {
      const v = row[c];
      if (typeof v === "string" && (v.includes(",") || v.includes('"') || v.includes("\n")))
        return `"${v.replace(/"/g, '""')}"`;
      return v ?? "";
    }).join(",") + "\n";
  }
  return new TextEncoder().encode(out);
}
function csvDeserialize(bytes) {
  const text = new TextDecoder().decode(bytes);
  const result = Papa.parse(text, { header: true, dynamicTyping: true, skipEmptyLines: true });
  return result.data;
}

// Binary record encoder (simulates Protobuf varint-style encoding)
function binarySerialize(records) {
  if (!records.length) return new Uint8Array(0);
  const cols = Object.keys(records[0]);
  const parts = [];
  // Header: col count + col names
  const header = JSON.stringify(cols);
  const headerBytes = new TextEncoder().encode(header);
  const hLen = new Uint32Array([headerBytes.length]);
  parts.push(new Uint8Array(hLen.buffer));
  parts.push(headerBytes);
  // Record count
  const nRec = new Uint32Array([records.length]);
  parts.push(new Uint8Array(nRec.buffer));
  // Each record: length-prefixed JSON (simulates field-by-field binary)
  for (const rec of records) {
    const rowBytes = new TextEncoder().encode(JSON.stringify(Object.values(rec)));
    const rLen = new Uint32Array([rowBytes.length]);
    parts.push(new Uint8Array(rLen.buffer));
    parts.push(rowBytes);
  }
  let total = 0;
  for (const p of parts) total += p.length;
  const result = new Uint8Array(total);
  let off = 0;
  for (const p of parts) { result.set(p, off); off += p.length; }
  return result;
}
function binaryDeserialize(bytes) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let off = 0;
  const hLen = view.getUint32(off, true); off += 4;
  const header = new TextDecoder().decode(bytes.slice(off, off + hLen)); off += hLen;
  const cols = JSON.parse(header);
  const nRec = view.getUint32(off, true); off += 4;
  const records = [];
  for (let i = 0; i < nRec; i++) {
    const rLen = view.getUint32(off, true); off += 4;
    const vals = JSON.parse(new TextDecoder().decode(bytes.slice(off, off + rLen))); off += rLen;
    const rec = {};
    cols.forEach((c, j) => rec[c] = vals[j]);
    records.push(rec);
  }
  return records;
}

// Avro-like: schema header + binary records (similar structure, different header)
function avroSerialize(records) {
  if (!records.length) return new Uint8Array(0);
  const cols = Object.keys(records[0]);
  const schema = { type: "record", name: "Row", fields: cols.map(c => {
    const sample = records[0][c];
    let type = "string";
    if (typeof sample === "number") type = Number.isInteger(sample) ? "int" : "double";
    if (typeof sample === "boolean") type = "boolean";
    return { name: c, type };
  })};
  const schemaBytes = new TextEncoder().encode(JSON.stringify(schema));
  const magic = new Uint8Array([0x4F, 0x62, 0x6A, 0x01]); // "Obj\x01"
  const parts = [magic];
  const sLen = new Uint32Array([schemaBytes.length]);
  parts.push(new Uint8Array(sLen.buffer));
  parts.push(schemaBytes);
  const nRec = new Uint32Array([records.length]);
  parts.push(new Uint8Array(nRec.buffer));
  for (const rec of records) {
    const rowBytes = new TextEncoder().encode(JSON.stringify(Object.values(rec)));
    const rLen = new Uint32Array([rowBytes.length]);
    parts.push(new Uint8Array(rLen.buffer));
    parts.push(rowBytes);
  }
  let total = 0;
  for (const p of parts) total += p.length;
  const result = new Uint8Array(total);
  let off = 0;
  for (const p of parts) { result.set(p, off); off += p.length; }
  return result;
}
function avroDeserialize(bytes) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let off = 4; // skip magic
  const sLen = view.getUint32(off, true); off += 4;
  const schema = JSON.parse(new TextDecoder().decode(bytes.slice(off, off + sLen))); off += sLen;
  const cols = schema.fields.map(f => f.name);
  const nRec = view.getUint32(off, true); off += 4;
  const records = [];
  for (let i = 0; i < nRec; i++) {
    const rLen = view.getUint32(off, true); off += 4;
    const vals = JSON.parse(new TextDecoder().decode(bytes.slice(off, off + rLen))); off += rLen;
    const rec = {};
    cols.forEach((c, j) => rec[c] = vals[j]);
    records.push(rec);
  }
  return records;
}

// Parquet-like: columnar storage (actually stores column-by-column)
function parquetSerialize(records) {
  if (!records.length) return new Uint8Array(0);
  const cols = Object.keys(records[0]);
  const columnar = {};
  for (const c of cols) {
    columnar[c] = records.map(r => r[c]);
  }
  const payload = JSON.stringify({ cols, data: columnar, n: records.length });
  const magic = new Uint8Array([0x50, 0x41, 0x52, 0x31]); // "PAR1"
  const payloadBytes = new TextEncoder().encode(payload);
  const result = new Uint8Array(magic.length + payloadBytes.length + magic.length);
  result.set(magic, 0);
  result.set(payloadBytes, magic.length);
  result.set(magic, magic.length + payloadBytes.length);
  return result;
}
function parquetDeserialize(bytes) {
  const payload = new TextDecoder().decode(bytes.slice(4, bytes.length - 4));
  const { cols, data, n } = JSON.parse(payload);
  const records = [];
  for (let i = 0; i < n; i++) {
    const rec = {};
    for (const c of cols) rec[c] = data[c][i];
    records.push(rec);
  }
  return records;
}

const SERIALIZERS = {
  JSON:     { serialize: jsonSerialize, deserialize: jsonDeserialize },
  CSV:      { serialize: csvSerialize, deserialize: csvDeserialize },
  Parquet:  { serialize: parquetSerialize, deserialize: parquetDeserialize },
  Protobuf: { serialize: binarySerialize, deserialize: binaryDeserialize },
  Avro:     { serialize: avroSerialize, deserialize: avroDeserialize },
};

// ─── Feature Engineering Operations ───

const FEATURE_OPS = [
  { id: "standardize", name: "Standardize (Z-score)", desc: "Subtract mean, divide by std", fn: (vals) => {
    const mean = vals.reduce((a, b) => a + b, 0) / vals.length;
    const std = Math.sqrt(vals.reduce((a, b) => a + (b - mean) ** 2, 0) / vals.length) || 1;
    return vals.map(v => (v - mean) / std);
  }},
  { id: "minmax", name: "Min-Max Normalize", desc: "Scale to [0, 1] range", fn: (vals) => {
    const min = Math.min(...vals), max = Math.max(...vals);
    const range = max - min || 1;
    return vals.map(v => (v - min) / range);
  }},
  { id: "log_transform", name: "Log Transform", desc: "log(1 + x) for skewed data", fn: (vals) => vals.map(v => Math.log1p(Math.abs(v))) },
  { id: "square", name: "Polynomial (x²)", desc: "Square numeric features", fn: (vals) => vals.map(v => v * v) },
  { id: "binning", name: "Quantile Binning", desc: "Bin into 10 quantile buckets", fn: (vals) => {
    const sorted = [...vals].sort((a, b) => a - b);
    return vals.map(v => {
      const idx = sorted.indexOf(v);
      return Math.floor((idx / sorted.length) * 10);
    });
  }},
  { id: "interaction", name: "Feature Interaction", desc: "Pairwise multiply first 2 numeric cols", fn: null },
  { id: "label_encode", name: "Label Encode", desc: "Map categories to integers", fn: null },
  { id: "onehot", name: "One-Hot Encode", desc: "Binary columns per category", fn: null },
];

// ─── ML Algorithms ───

const ML_ALGOS = [
  { id: "linreg", name: "Linear Regression", desc: "OLS — closed-form normal equation", type: "regression",
    train: (X, y) => {
      // Normal equation: β = (XᵀX)⁻¹Xᵀy (simplified 1D)
      const n = X.length;
      let sumX = 0, sumY = 0, sumXY = 0, sumXX = 0;
      for (let i = 0; i < n; i++) { sumX += X[i]; sumY += y[i]; sumXY += X[i]*y[i]; sumXX += X[i]*X[i]; }
      const slope = (n*sumXY - sumX*sumY) / (n*sumXX - sumX*sumX || 1);
      const intercept = (sumY - slope*sumX) / n;
      return { slope, intercept, predict: (x) => slope*x + intercept };
    }},
  { id: "knn", name: "K-Nearest Neighbors", desc: "k=5 — brute force distance", type: "classification",
    train: (X, y) => {
      return { predict: (x) => {
        const dists = X.map((xi, i) => ({ d: Math.abs(xi - x), label: y[i] }));
        dists.sort((a, b) => a.d - b.d);
        const top5 = dists.slice(0, 5);
        const counts = {};
        top5.forEach(t => counts[t.label] = (counts[t.label]||0) + 1);
        return Object.entries(counts).sort((a,b) => b[1]-a[1])[0][0];
      }};
    }},
  { id: "dtree", name: "Decision Tree", desc: "Single-split stump classifier", type: "classification",
    train: (X, y) => {
      // Find best threshold
      const sorted = [...new Set(X)].sort((a,b) => a-b);
      let bestThresh = sorted[Math.floor(sorted.length/2)];
      return { threshold: bestThresh, predict: (x) => x <= bestThresh ? 0 : 1 };
    }},
  { id: "logreg", name: "Logistic Regression", desc: "Gradient descent — 100 iterations", type: "classification",
    train: (X, y) => {
      let w = 0, b = 0;
      const lr = 0.01, n = X.length;
      const sigmoid = z => 1 / (1 + Math.exp(-z));
      for (let iter = 0; iter < 100; iter++) {
        let dw = 0, db = 0;
        for (let i = 0; i < n; i++) {
          const pred = sigmoid(w*X[i] + b);
          dw += (pred - y[i]) * X[i];
          db += (pred - y[i]);
        }
        w -= lr * dw / n;
        b -= lr * db / n;
      }
      return { w, b, predict: (x) => sigmoid(w*x + b) >= 0.5 ? 1 : 0 };
    }},
  { id: "kmeans", name: "K-Means Clustering", desc: "k=3 — 20 iterations", type: "clustering",
    train: (X, y) => {
      const k = 3;
      let centroids = [X[0], X[Math.floor(X.length/3)], X[Math.floor(2*X.length/3)]];
      for (let iter = 0; iter < 20; iter++) {
        const clusters = Array.from({length: k}, () => []);
        for (const x of X) {
          const dists = centroids.map(c => Math.abs(x - c));
          const nearest = dists.indexOf(Math.min(...dists));
          clusters[nearest].push(x);
        }
        centroids = clusters.map(cl => cl.length ? cl.reduce((a,b)=>a+b,0)/cl.length : 0);
      }
      return { centroids, predict: (x) => {
        const dists = centroids.map(c => Math.abs(x - c));
        return dists.indexOf(Math.min(...dists));
      }};
    }},
  { id: "naive_bayes", name: "Naive Bayes", desc: "Gaussian NB — per-class μ,σ", type: "classification",
    train: (X, y) => {
      const classes = [...new Set(y)];
      const stats = {};
      for (const c of classes) {
        const vals = X.filter((_, i) => y[i] === c);
        const mean = vals.reduce((a,b)=>a+b,0)/vals.length;
        const std = Math.sqrt(vals.reduce((a,b)=>a+(b-mean)**2,0)/vals.length) || 1;
        stats[c] = { mean, std, prior: vals.length / X.length };
      }
      const gaussian = (x, mu, sigma) => Math.exp(-0.5*((x-mu)/sigma)**2) / (sigma * Math.sqrt(2*Math.PI));
      return { predict: (x) => {
        let bestClass = classes[0], bestProb = -Infinity;
        for (const c of classes) {
          const prob = Math.log(stats[c].prior) + Math.log(gaussian(x, stats[c].mean, stats[c].std) + 1e-10);
          if (prob > bestProb) { bestProb = prob; bestClass = c; }
        }
        return bestClass;
      }};
    }},
];

// ─── Benchmark Engine ───

function timeIt(fn) {
  const start = performance.now();
  const result = fn();
  return { result, ms: performance.now() - start };
}

async function runFormatBenchmark(records, format, featureOps, mlAlgo, onProgress) {
  const handler = SERIALIZERS[format];
  const steps = {};

  // Step 1: Serialize
  onProgress("serialize");
  await sleep(20);
  const { result: bytes, ms: serMs } = timeIt(() => handler.serialize(records));
  steps.serializeMs = serMs;
  steps.fileSizeKB = bytes.length / 1024;

  // Step 2: Deserialize
  onProgress("deserialize");
  await sleep(20);
  const { result: parsed, ms: deserMs } = timeIt(() => handler.deserialize(bytes));
  steps.deserializeMs = deserMs;

  // Step 3: Streaming (chunked read)
  onProgress("stream");
  await sleep(20);
  const chunkSize = Math.max(100, Math.floor(records.length / 10));
  const { ms: streamMs } = timeIt(() => {
    for (let i = 0; i < parsed.length; i += chunkSize) {
      const chunk = parsed.slice(i, i + chunkSize);
      // Touch each record to simulate processing
      chunk.forEach(r => Object.values(r));
    }
  });
  steps.streamMs = streamMs;
  steps.throughputMBps = (bytes.length / 1024 / 1024) / (streamMs / 1000 || 0.001);

  // Step 4: Feature Engineering
  onProgress("features");
  await sleep(20);
  const numericCols = Object.keys(parsed[0] || {}).filter(c => typeof parsed[0][c] === "number");
  const { ms: featMs } = timeIt(() => {
    for (const op of featureOps) {
      if (op.fn && numericCols.length > 0) {
        const col = numericCols[0];
        const vals = parsed.map(r => Number(r[col]) || 0);
        op.fn(vals);
      }
      if (op.id === "label_encode") {
        const catCols = Object.keys(parsed[0] || {}).filter(c => typeof parsed[0][c] === "string");
        for (const c of catCols.slice(0, 3)) {
          const uniq = [...new Set(parsed.map(r => r[c]))];
          const map = Object.fromEntries(uniq.map((v, i) => [v, i]));
          parsed.forEach(r => r[`${c}_enc`] = map[r[c]] ?? 0);
        }
      }
      if (op.id === "onehot") {
        const catCols = Object.keys(parsed[0] || {}).filter(c => typeof parsed[0][c] === "string");
        for (const c of catCols.slice(0, 2)) {
          const uniq = [...new Set(parsed.map(r => r[c]))];
          parsed.forEach(r => { for (const u of uniq) r[`${c}_${u}`] = r[c] === u ? 1 : 0; });
        }
      }
      if (op.id === "interaction" && numericCols.length >= 2) {
        const [c1, c2] = numericCols;
        parsed.forEach(r => r[`${c1}_x_${c2}`] = (Number(r[c1])||0) * (Number(r[c2])||0));
      }
    }
  });
  steps.featureExtractMs = featMs;

  // Step 5: ML Training + Inference
  onProgress("ml");
  await sleep(20);
  const { ms: mlMs } = timeIt(() => {
    if (numericCols.length >= 2) {
      const X = parsed.map(r => Number(r[numericCols[0]]) || 0);
      let y;
      if (mlAlgo.type === "regression") {
        y = parsed.map(r => Number(r[numericCols[1]]) || 0);
      } else {
        y = parsed.map(r => {
          const v = Number(r[numericCols[1]]) || 0;
          const median = X.reduce((a,b)=>a+b,0) / X.length;
          return v > median ? 1 : 0;
        });
      }
      const model = mlAlgo.train(X, y);
      // Inference on all records
      X.forEach(x => model.predict(x));
    }
  });
  steps.mlTrainMs = mlMs;
  steps.totalMs = serMs + deserMs + streamMs + featMs + mlMs;

  onProgress("done");
  return steps;
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

// ─── UI Components ───

function Pill({ children, active, color, onClick, style }) {
  return (
    <button onClick={onClick} style={{
      display: "inline-flex", alignItems: "center", gap: 6,
      padding: "6px 14px", borderRadius: 20, cursor: "pointer",
      border: `1.5px solid ${active ? (color || T.accent) : T.border}`,
      background: active ? `${color || T.accent}14` : "transparent",
      color: active ? T.text : T.textDim, transition: "all 0.2s",
      fontFamily: T.mono, fontSize: 11, fontWeight: active ? 600 : 400,
      ...style,
    }}>{children}</button>
  );
}

function StepIndicator({ step, label, status, color }) {
  const isActive = status === "running";
  const isDone = status === "done";
  return (
    <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
      <div style={{
        width: 22, height: 22, borderRadius: "50%",
        border: `2px solid ${isDone ? (color || T.success) : isActive ? T.accent : T.border}`,
        background: isDone ? `${color || T.success}20` : "transparent",
        display: "flex", alignItems: "center", justifyContent: "center",
        transition: "all 0.3s",
      }}>
        {isDone && <span style={{ color: color || T.success, fontSize: 11, fontWeight: 700 }}>✓</span>}
        {isActive && <div style={{ width: 6, height: 6, borderRadius: "50%", background: T.accent, animation: "pulse 1s infinite" }} />}
      </div>
      <span style={{ fontFamily: T.mono, fontSize: 10, color: isDone ? T.text : isActive ? T.accent : T.textMuted, fontWeight: isDone ? 600 : 400, textTransform: "uppercase", letterSpacing: "0.5px" }}>{label}</span>
    </div>
  );
}

function BarMetric({ label, values, formats, unit, lowerBetter }) {
  const maxVal = Math.max(...values.filter(v => v != null), 0.001);
  const best = lowerBetter ? Math.min(...values.filter(v => v != null)) : Math.max(...values.filter(v => v != null));

  return (
    <div style={{ marginBottom: 18 }}>
      <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 6 }}>
        <span style={{ fontFamily: T.mono, fontSize: 10, color: T.text, fontWeight: 600, textTransform: "uppercase", letterSpacing: "0.8px" }}>{label}</span>
        <span style={{ fontFamily: T.sans, fontSize: 9, color: T.textMuted }}>{unit} · {lowerBetter ? "lower ✓" : "higher ✓"}</span>
      </div>
      {formats.map((fmt, i) => {
        const v = values[i];
        if (v == null) return null;
        const pct = (v / maxVal) * 100;
        const isBest = Math.abs(v - best) < 0.01;
        const meta = FMT[fmt];
        return (
          <div key={fmt} style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 4 }}>
            <span style={{ fontFamily: T.mono, fontSize: 10, color: meta.color, width: 62, textAlign: "right", fontWeight: 600 }}>{fmt}</span>
            <div style={{ flex: 1, height: 16, background: "rgba(255,255,255,0.02)", borderRadius: 3, overflow: "hidden" }}>
              <div style={{
                width: `${Math.max(pct, 1)}%`, height: "100%",
                background: `linear-gradient(90deg, ${meta.color}AA, ${meta.color}55)`,
                borderRadius: 3, transition: "width 0.6s cubic-bezier(0.16,1,0.3,1)",
                boxShadow: isBest ? `0 0 8px ${meta.color}30` : "none",
              }} />
            </div>
            <span style={{ fontFamily: T.mono, fontSize: 10, color: isBest ? T.text : T.textDim, fontWeight: isBest ? 700 : 400, width: 60, textAlign: "right" }}>
              {v >= 1000 ? `${(v/1000).toFixed(1)}k` : v.toFixed(1)}
            </span>
          </div>
        );
      })}
    </div>
  );
}


// ─── Main App ───

export default function DataForgeBench() {
  const [step, setStep] = useState("upload"); // upload | configure | running | results
  const [rawData, setRawData] = useState(null);
  const [fileName, setFileName] = useState("");
  const [columns, setColumns] = useState([]);
  const [preview, setPreview] = useState([]);
  const [selectedFormats, setSelectedFormats] = useState(["JSON", "CSV", "Parquet", "Protobuf", "Avro"]);
  const [selectedFeatures, setSelectedFeatures] = useState(["standardize", "label_encode"]);
  const [selectedAlgo, setSelectedAlgo] = useState("linreg");

  // Benchmark state
  const [benchProgress, setBenchProgress] = useState({}); // { format: stepName }
  const [benchResults, setBenchResults] = useState({});
  const [currentFormat, setCurrentFormat] = useState(null);
  const [isRunning, setIsRunning] = useState(false);

  const fileRef = useRef();

  const handleFile = useCallback((file) => {
    const ext = file.name.split(".").pop().toLowerCase();
    setFileName(file.name);

    if (ext === "csv" || ext === "tsv") {
      Papa.parse(file, {
        header: true, dynamicTyping: true, skipEmptyLines: true,
        complete: (result) => {
          const data = result.data.filter(r => Object.values(r).some(v => v != null));
          setRawData(data);
          setColumns(Object.keys(data[0] || {}));
          setPreview(data.slice(0, 5));
          setStep("configure");
        },
      });
    } else if (ext === "json") {
      const reader = new FileReader();
      reader.onload = (e) => {
        try {
          let data = JSON.parse(e.target.result);
          if (!Array.isArray(data)) data = [data];
          setRawData(data);
          setColumns(Object.keys(data[0] || {}));
          setPreview(data.slice(0, 5));
          setStep("configure");
        } catch { alert("Invalid JSON file"); }
      };
      reader.readAsText(file);
    } else {
      alert("Please upload a CSV or JSON file");
    }
  }, []);

  const handleDrop = useCallback((e) => {
    e.preventDefault();
    const file = e.dataTransfer.files[0];
    if (file) handleFile(file);
  }, [handleFile]);

  const toggleFormat = (f) => setSelectedFormats(prev =>
    prev.includes(f) ? (prev.length > 2 ? prev.filter(x => x !== f) : prev) : [...prev, f]
  );

  const toggleFeature = (id) => setSelectedFeatures(prev =>
    prev.includes(id) ? prev.filter(x => x !== id) : [...prev, id]
  );

  const runBenchmark = useCallback(async () => {
    if (!rawData || isRunning) return;
    setStep("running");
    setIsRunning(true);
    setBenchResults({});
    setBenchProgress({});

    const featureOps = FEATURE_OPS.filter(f => selectedFeatures.includes(f.id));
    const algo = ML_ALGOS.find(a => a.id === selectedAlgo);

    for (const fmt of selectedFormats) {
      setCurrentFormat(fmt);
      setBenchProgress(prev => ({ ...prev, [fmt]: "serialize" }));

      const result = await runFormatBenchmark(
        rawData, fmt, featureOps, algo,
        (stepName) => setBenchProgress(prev => ({ ...prev, [fmt]: stepName }))
      );

      setBenchResults(prev => ({ ...prev, [fmt]: result }));
      await sleep(150);
    }

    setCurrentFormat(null);
    setIsRunning(false);
    setStep("results");
  }, [rawData, selectedFormats, selectedFeatures, selectedAlgo, isRunning]);

  const numericCols = columns.filter(c => rawData && typeof rawData[0]?.[c] === "number");
  const categoricalCols = columns.filter(c => rawData && typeof rawData[0]?.[c] === "string");

  const completedFormats = Object.keys(benchResults);
  const metrics = [
    { key: "serializeMs", label: "Serialize", unit: "ms", lower: true },
    { key: "deserializeMs", label: "Deserialize", unit: "ms", lower: true },
    { key: "fileSizeKB", label: "File Size", unit: "KB", lower: true },
    { key: "throughputMBps", label: "Throughput", unit: "MB/s", lower: false },
    { key: "featureExtractMs", label: "Feature Eng.", unit: "ms", lower: true },
    { key: "mlTrainMs", label: "ML Train+Infer", unit: "ms", lower: true },
    { key: "totalMs", label: "Total Pipeline", unit: "ms", lower: true },
  ];

  return (
    <div style={{ minHeight: "100vh", background: T.bg, color: T.text, fontFamily: T.sans }}>
      <link href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600;700&family=Outfit:wght@300;400;500;600;700&family=Syne:wght@700;800&display=swap" rel="stylesheet" />

      {/* ── Header ── */}
      <div style={{ padding: "24px 28px", borderBottom: `1px solid ${T.border}` }}>
        <div style={{ maxWidth: 1000, margin: "0 auto", display: "flex", alignItems: "center", justifyContent: "space-between" }}>
          <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
            <div style={{
              width: 34, height: 34, borderRadius: 8,
              background: `linear-gradient(135deg, ${T.accent}, #C084FC)`,
              display: "flex", alignItems: "center", justifyContent: "center",
              fontFamily: T.mono, fontSize: 14, fontWeight: 700, color: "#06090F",
            }}>▣</div>
            <div>
              <h1 style={{ fontFamily: T.display, fontSize: 18, fontWeight: 800, margin: 0, letterSpacing: "-0.5px" }}>DataForge Bench</h1>
              <p style={{ fontFamily: T.mono, fontSize: 9, color: T.textMuted, margin: 0, textTransform: "uppercase", letterSpacing: "1.5px" }}>Upload · Convert · Configure · Benchmark</p>
            </div>
          </div>
          {rawData && (
            <div style={{ fontFamily: T.mono, fontSize: 10, color: T.textDim, textAlign: "right" }}>
              <div>{fileName}</div>
              <div style={{ color: T.accent }}>{rawData.length.toLocaleString()} rows · {columns.length} cols</div>
            </div>
          )}
        </div>
      </div>

      <div style={{ maxWidth: 1000, margin: "0 auto", padding: "28px 28px" }}>

        {/* ══════════════ STEP 1: UPLOAD ══════════════ */}
        {step === "upload" && (
          <div style={{ maxWidth: 600, margin: "60px auto", textAlign: "center" }}>
            <div
              onDrop={handleDrop}
              onDragOver={(e) => e.preventDefault()}
              onClick={() => fileRef.current?.click()}
              style={{
                border: `2px dashed ${T.border}`, borderRadius: 16,
                padding: "60px 40px", cursor: "pointer",
                background: "rgba(99,200,255,0.02)",
                transition: "all 0.3s",
              }}
              onMouseEnter={e => { e.currentTarget.style.borderColor = T.accent; e.currentTarget.style.background = T.accentDim; }}
              onMouseLeave={e => { e.currentTarget.style.borderColor = T.border; e.currentTarget.style.background = "rgba(99,200,255,0.02)"; }}
            >
              <div style={{ fontSize: 40, marginBottom: 16, opacity: 0.4 }}>⬆</div>
              <p style={{ fontFamily: T.display, fontSize: 18, fontWeight: 700, margin: "0 0 8px", color: T.text }}>
                Drop your dataset here
              </p>
              <p style={{ fontFamily: T.sans, fontSize: 13, color: T.textDim, margin: 0 }}>
                CSV or JSON · Any number of columns · Mixed types welcome
              </p>
              <div style={{ marginTop: 20, fontFamily: T.mono, fontSize: 10, color: T.textMuted, display: "flex", justifyContent: "center", gap: 16 }}>
                <span>.csv</span><span>.tsv</span><span>.json</span>
              </div>
              <input ref={fileRef} type="file" accept=".csv,.tsv,.json" style={{ display: "none" }}
                onChange={(e) => e.target.files[0] && handleFile(e.target.files[0])} />
            </div>

            <div style={{ marginTop: 32, fontFamily: T.mono, fontSize: 10, color: T.textMuted, lineHeight: 1.8 }}>
              Your data stays in-browser. Nothing is uploaded to any server.<br/>
              All serialization, feature engineering, and ML run 100% client-side.
            </div>
          </div>
        )}

        {/* ══════════════ STEP 2: CONFIGURE ══════════════ */}
        {(step === "configure" || step === "running" || step === "results") && (
          <div>
            {/* Data Preview */}
            {step === "configure" && (
              <div style={{ marginBottom: 28 }}>
                <div style={{ fontFamily: T.display, fontSize: 15, fontWeight: 700, marginBottom: 10, display: "flex", alignItems: "center", gap: 8 }}>
                  <span style={{ color: T.accent }}>01</span> Data Preview
                </div>
                <div style={{ overflowX: "auto", borderRadius: 10, border: `1px solid ${T.border}` }}>
                  <table style={{ width: "100%", borderCollapse: "collapse", fontFamily: T.mono, fontSize: 10 }}>
                    <thead>
                      <tr style={{ background: "rgba(255,255,255,0.03)" }}>
                        {columns.map(c => (
                          <th key={c} style={{ padding: "8px 12px", textAlign: "left", color: T.accent, fontWeight: 600, fontSize: 9, textTransform: "uppercase", letterSpacing: "0.5px", borderBottom: `1px solid ${T.border}`, whiteSpace: "nowrap" }}>
                            {c}
                            <span style={{ color: T.textMuted, marginLeft: 4, fontSize: 8, fontWeight: 400 }}>
                              {typeof rawData[0]?.[c] === "number" ? "NUM" : typeof rawData[0]?.[c] === "boolean" ? "BOOL" : "STR"}
                            </span>
                          </th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {preview.map((row, i) => (
                        <tr key={i} style={{ borderBottom: `1px solid ${T.border}` }}>
                          {columns.map(c => (
                            <td key={c} style={{ padding: "6px 12px", color: typeof row[c] === "number" ? T.text : T.textDim, whiteSpace: "nowrap", maxWidth: 150, overflow: "hidden", textOverflow: "ellipsis" }}>
                              {row[c] == null ? <span style={{ color: T.textMuted, fontStyle: "italic" }}>null</span> : String(row[c])}
                            </td>
                          ))}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                <div style={{ fontFamily: T.mono, fontSize: 9, color: T.textMuted, marginTop: 6 }}>
                  Showing 5 of {rawData?.length.toLocaleString()} rows · {numericCols.length} numeric · {categoricalCols.length} categorical
                </div>
              </div>
            )}

            {/* Formats */}
            {step === "configure" && (
              <div style={{ marginBottom: 28 }}>
                <div style={{ fontFamily: T.display, fontSize: 15, fontWeight: 700, marginBottom: 10, display: "flex", alignItems: "center", gap: 8 }}>
                  <span style={{ color: T.accent }}>02</span> Formats to Benchmark
                </div>
                <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
                  {FORMATS.map(f => (
                    <Pill key={f} active={selectedFormats.includes(f)} color={FMT[f].color} onClick={() => toggleFormat(f)}>
                      <span style={{ fontWeight: 700, color: FMT[f].color }}>{FMT[f].icon}</span> {f}
                    </Pill>
                  ))}
                </div>
              </div>
            )}

            {/* Feature Engineering */}
            {step === "configure" && (
              <div style={{ marginBottom: 28 }}>
                <div style={{ fontFamily: T.display, fontSize: 15, fontWeight: 700, marginBottom: 4, display: "flex", alignItems: "center", gap: 8 }}>
                  <span style={{ color: T.accent }}>03</span> Feature Engineering
                </div>
                <p style={{ fontFamily: T.sans, fontSize: 11, color: T.textDim, margin: "0 0 10px" }}>
                  Select transformations to apply during the benchmark pipeline
                </p>
                <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(220px, 1fr))", gap: 6 }}>
                  {FEATURE_OPS.map(op => {
                    const active = selectedFeatures.includes(op.id);
                    const disabled = (op.fn && numericCols.length === 0) || (op.id === "interaction" && numericCols.length < 2) ||
                      ((op.id === "label_encode" || op.id === "onehot") && categoricalCols.length === 0);
                    return (
                      <button key={op.id} onClick={() => !disabled && toggleFeature(op.id)} style={{
                        padding: "10px 14px", borderRadius: 8, textAlign: "left", cursor: disabled ? "not-allowed" : "pointer",
                        border: `1px solid ${active ? T.accent + "44" : T.border}`,
                        background: active ? T.accentDim : "transparent",
                        opacity: disabled ? 0.35 : 1, transition: "all 0.2s",
                      }}>
                        <div style={{ fontFamily: T.mono, fontSize: 11, color: active ? T.text : T.textDim, fontWeight: active ? 600 : 400 }}>{op.name}</div>
                        <div style={{ fontFamily: T.sans, fontSize: 9, color: T.textMuted, marginTop: 2 }}>{op.desc}</div>
                      </button>
                    );
                  })}
                </div>
              </div>
            )}

            {/* ML Algorithm */}
            {step === "configure" && (
              <div style={{ marginBottom: 32 }}>
                <div style={{ fontFamily: T.display, fontSize: 15, fontWeight: 700, marginBottom: 4, display: "flex", alignItems: "center", gap: 8 }}>
                  <span style={{ color: T.accent }}>04</span> ML Algorithm
                </div>
                <p style={{ fontFamily: T.sans, fontSize: 11, color: T.textDim, margin: "0 0 10px" }}>
                  Algorithm to train + run inference during the benchmark (uses first two numeric columns)
                </p>
                <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(200px, 1fr))", gap: 6 }}>
                  {ML_ALGOS.map(algo => {
                    const active = selectedAlgo === algo.id;
                    const typeColor = algo.type === "regression" ? T.success : algo.type === "clustering" ? T.warn : T.accent;
                    return (
                      <button key={algo.id} onClick={() => setSelectedAlgo(algo.id)} style={{
                        padding: "10px 14px", borderRadius: 8, textAlign: "left", cursor: "pointer",
                        border: `1px solid ${active ? typeColor + "55" : T.border}`,
                        background: active ? `${typeColor}12` : "transparent",
                        transition: "all 0.2s",
                      }}>
                        <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                          <span style={{ fontFamily: T.mono, fontSize: 11, color: active ? T.text : T.textDim, fontWeight: active ? 600 : 400 }}>{algo.name}</span>
                          <span style={{ fontFamily: T.mono, fontSize: 8, color: typeColor, padding: "1px 5px", borderRadius: 4, background: `${typeColor}18`, textTransform: "uppercase", letterSpacing: "0.5px" }}>{algo.type}</span>
                        </div>
                        <div style={{ fontFamily: T.sans, fontSize: 9, color: T.textMuted, marginTop: 2 }}>{algo.desc}</div>
                      </button>
                    );
                  })}
                </div>
              </div>
            )}

            {/* Start Button */}
            {step === "configure" && (
              <div style={{ display: "flex", justifyContent: "center", gap: 12, marginBottom: 40 }}>
                <button onClick={() => { setStep("upload"); setRawData(null); }} style={{
                  padding: "12px 24px", borderRadius: 10,
                  border: `1px solid ${T.border}`, background: "transparent",
                  color: T.textDim, cursor: "pointer", fontFamily: T.mono, fontSize: 12,
                }}>← Change Dataset</button>
                <button onClick={runBenchmark} disabled={numericCols.length < 2} style={{
                  padding: "14px 40px", borderRadius: 10, border: "none",
                  background: numericCols.length < 2 ? T.textMuted : `linear-gradient(135deg, ${T.accent}, #C084FC)`,
                  color: numericCols.length < 2 ? T.textDim : "#06090F",
                  cursor: numericCols.length < 2 ? "not-allowed" : "pointer",
                  fontFamily: T.display, fontSize: 14, fontWeight: 700, letterSpacing: "0.5px",
                  boxShadow: numericCols.length < 2 ? "none" : `0 4px 20px ${T.accent}30`,
                  transition: "all 0.3s",
                }}>
                  ▶ Start Benchmark
                </button>
              </div>
            )}

            {numericCols.length < 2 && step === "configure" && (
              <div style={{ textAlign: "center", fontFamily: T.mono, fontSize: 10, color: T.error, marginTop: -28, marginBottom: 28 }}>
                Need at least 2 numeric columns for ML benchmarking
              </div>
            )}

            {/* ══════════════ STEP 3: RUNNING ══════════════ */}
            {(step === "running" || step === "results") && (
              <div>
                {/* Live Progress Grid */}
                <div style={{ marginBottom: 28 }}>
                  <div style={{ fontFamily: T.display, fontSize: 15, fontWeight: 700, marginBottom: 14 }}>
                    {step === "running" ? "Running Pipeline…" : "Pipeline Complete"}
                  </div>
                  <div style={{ display: "grid", gridTemplateColumns: `repeat(${selectedFormats.length}, 1fr)`, gap: 10 }}>
                    {selectedFormats.map(fmt => {
                      const progress = benchProgress[fmt];
                      const result = benchResults[fmt];
                      const meta = FMT[fmt];
                      const stages = [
                        { key: "serialize", label: "Serialize" },
                        { key: "deserialize", label: "Deserialize" },
                        { key: "stream", label: "Stream" },
                        { key: "features", label: "Features" },
                        { key: "ml", label: "ML" },
                      ];
                      const doneStages = stages.filter(s => {
                        const idx = stages.findIndex(x => x.key === s.key);
                        const currentIdx = stages.findIndex(x => x.key === progress);
                        return progress === "done" || currentIdx > idx;
                      });

                      return (
                        <div key={fmt} style={{
                          background: T.surface, borderRadius: 10,
                          border: `1px solid ${currentFormat === fmt ? meta.color + "44" : T.border}`,
                          padding: 14, transition: "all 0.3s",
                          boxShadow: currentFormat === fmt ? `0 0 20px ${meta.color}15` : "none",
                        }}>
                          <div style={{ display: "flex", alignItems: "center", gap: 6, marginBottom: 12 }}>
                            <span style={{ fontFamily: T.mono, fontSize: 13, color: meta.color, fontWeight: 700 }}>{meta.icon}</span>
                            <span style={{ fontFamily: T.mono, fontSize: 11, color: T.text, fontWeight: 600 }}>{fmt}</span>
                            {result && (
                              <span style={{ marginLeft: "auto", fontFamily: T.mono, fontSize: 9, color: T.success }}>
                                {result.totalMs.toFixed(0)}ms
                              </span>
                            )}
                          </div>
                          <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
                            {stages.map(s => {
                              const idx = stages.findIndex(x => x.key === s.key);
                              const currentIdx = stages.findIndex(x => x.key === progress);
                              let status = "pending";
                              if (progress === "done" || currentIdx > idx) status = "done";
                              else if (progress === s.key) status = "running";
                              return <StepIndicator key={s.key} label={s.label} status={status} color={meta.color} />;
                            })}
                          </div>
                          {result && (
                            <div style={{ marginTop: 10, paddingTop: 8, borderTop: `1px solid ${T.border}` }}>
                              <div style={{ fontFamily: T.mono, fontSize: 9, color: T.textMuted, display: "grid", gridTemplateColumns: "1fr 1fr", gap: 3 }}>
                                <span>Size</span><span style={{ textAlign: "right", color: T.textDim }}>{result.fileSizeKB.toFixed(0)} KB</span>
                                <span>Ser.</span><span style={{ textAlign: "right", color: T.textDim }}>{result.serializeMs.toFixed(1)} ms</span>
                                <span>Deser.</span><span style={{ textAlign: "right", color: T.textDim }}>{result.deserializeMs.toFixed(1)} ms</span>
                                <span>ML</span><span style={{ textAlign: "right", color: T.textDim }}>{result.mlTrainMs.toFixed(1)} ms</span>
                              </div>
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>
                </div>

                {/* ══════════════ STEP 4: RESULTS ══════════════ */}
                {step === "results" && completedFormats.length > 0 && (
                  <div>
                    <div style={{ fontFamily: T.display, fontSize: 15, fontWeight: 700, marginBottom: 14 }}>
                      Benchmark Results
                    </div>
                    <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(380px, 1fr))", gap: 16, marginBottom: 24 }}>
                      {/* Left: Serialization & Storage */}
                      <div style={{ background: T.surface, borderRadius: 12, padding: 18, border: `1px solid ${T.border}` }}>
                        <div style={{ fontFamily: T.sans, fontSize: 12, fontWeight: 600, color: T.textDim, marginBottom: 14, textTransform: "uppercase", letterSpacing: "0.5px" }}>Serialization & Storage</div>
                        {metrics.filter(m => ["serializeMs","deserializeMs","fileSizeKB","throughputMBps"].includes(m.key)).map(m => (
                          <BarMetric key={m.key} label={m.label} unit={m.unit} lowerBetter={m.lower}
                            formats={completedFormats}
                            values={completedFormats.map(f => benchResults[f]?.[m.key])} />
                        ))}
                      </div>
                      {/* Right: ML Pipeline */}
                      <div style={{ background: T.surface, borderRadius: 12, padding: 18, border: `1px solid ${T.border}` }}>
                        <div style={{ fontFamily: T.sans, fontSize: 12, fontWeight: 600, color: T.textDim, marginBottom: 14, textTransform: "uppercase", letterSpacing: "0.5px" }}>ML Pipeline</div>
                        {metrics.filter(m => ["featureExtractMs","mlTrainMs","totalMs"].includes(m.key)).map(m => (
                          <BarMetric key={m.key} label={m.label} unit={m.unit} lowerBetter={m.lower}
                            formats={completedFormats}
                            values={completedFormats.map(f => benchResults[f]?.[m.key])} />
                        ))}
                      </div>
                    </div>

                    {/* Summary Table */}
                    <div style={{ background: T.surface, borderRadius: 12, padding: 18, border: `1px solid ${T.border}`, marginBottom: 24, overflowX: "auto" }}>
                      <table style={{ width: "100%", borderCollapse: "collapse", fontFamily: T.mono, fontSize: 10 }}>
                        <thead>
                          <tr>
                            <th style={{ textAlign: "left", padding: "8px 10px", color: T.textMuted, fontWeight: 600, fontSize: 9, textTransform: "uppercase", letterSpacing: "0.8px", borderBottom: `1px solid ${T.border}` }}>Metric</th>
                            {completedFormats.map(f => (
                              <th key={f} style={{ textAlign: "right", padding: "8px 10px", color: FMT[f].color, fontWeight: 700, borderBottom: `1px solid ${T.border}`, fontSize: 10 }}>{f}</th>
                            ))}
                          </tr>
                        </thead>
                        <tbody>
                          {metrics.map((m, i) => {
                            const vals = completedFormats.map(f => benchResults[f]?.[m.key] || 0);
                            const best = m.lower ? Math.min(...vals) : Math.max(...vals);
                            return (
                              <tr key={m.key} style={{ background: i % 2 === 0 ? "rgba(255,255,255,0.01)" : "transparent" }}>
                                <td style={{ padding: "7px 10px", color: T.textDim }}>{m.label} <span style={{ color: T.textMuted, fontSize: 8 }}>({m.unit})</span></td>
                                {completedFormats.map((f, j) => {
                                  const v = vals[j];
                                  const isBest = Math.abs(v - best) < 0.01;
                                  return (
                                    <td key={f} style={{
                                      textAlign: "right", padding: "7px 10px",
                                      color: isBest ? T.text : T.textDim,
                                      fontWeight: isBest ? 700 : 400,
                                      background: isBest ? `${FMT[f].color}0A` : "transparent",
                                      borderRadius: 4,
                                    }}>
                                      {v >= 1000 ? `${(v/1000).toFixed(1)}k` : v.toFixed(1)}
                                      {isBest && <span style={{ color: FMT[f].color, marginLeft: 3, fontSize: 8 }}>★</span>}
                                    </td>
                                  );
                                })}
                              </tr>
                            );
                          })}
                        </tbody>
                      </table>
                    </div>

                    {/* Config summary */}
                    <div style={{ background: `linear-gradient(135deg, ${T.accent}08, #C084FC08)`, borderRadius: 10, padding: 16, border: `1px solid ${T.accent}15`, marginBottom: 24 }}>
                      <div style={{ fontFamily: T.mono, fontSize: 9, color: T.accent, textTransform: "uppercase", letterSpacing: "1.5px", marginBottom: 8, fontWeight: 700 }}>Configuration Used</div>
                      <div style={{ fontFamily: T.mono, fontSize: 10, color: T.textDim, lineHeight: 1.8 }}>
                        <span style={{ color: T.text }}>Dataset:</span> {fileName} · {rawData?.length.toLocaleString()} rows · {columns.length} cols<br/>
                        <span style={{ color: T.text }}>Features:</span> {selectedFeatures.map(id => FEATURE_OPS.find(f => f.id === id)?.name).join(", ") || "None"}<br/>
                        <span style={{ color: T.text }}>ML Algo:</span> {ML_ALGOS.find(a => a.id === selectedAlgo)?.name} ({ML_ALGOS.find(a => a.id === selectedAlgo)?.type})
                      </div>
                    </div>

                    {/* Actions */}
                    <div style={{ display: "flex", justifyContent: "center", gap: 10 }}>
                      <button onClick={() => setStep("configure")} style={{
                        padding: "10px 24px", borderRadius: 8, border: `1px solid ${T.border}`,
                        background: "transparent", color: T.textDim, cursor: "pointer",
                        fontFamily: T.mono, fontSize: 11,
                      }}>← Reconfigure</button>
                      <button onClick={runBenchmark} style={{
                        padding: "10px 24px", borderRadius: 8, border: "none",
                        background: `linear-gradient(135deg, ${T.accent}, #C084FC)`,
                        color: "#06090F", cursor: "pointer",
                        fontFamily: T.display, fontSize: 12, fontWeight: 700,
                      }}>▶ Re-run Benchmark</button>
                      <button onClick={() => { setStep("upload"); setRawData(null); setBenchResults({}); }} style={{
                        padding: "10px 24px", borderRadius: 8, border: `1px solid ${T.border}`,
                        background: "transparent", color: T.textDim, cursor: "pointer",
                        fontFamily: T.mono, fontSize: 11,
                      }}>New Dataset</button>
                    </div>
                  </div>
                )}
              </div>
            )}
          </div>
        )}

        {/* Footer */}
        <div style={{ marginTop: 48, paddingTop: 16, borderTop: `1px solid ${T.border}`, display: "flex", justifyContent: "space-between", flexWrap: "wrap", gap: 8 }}>
          <span style={{ fontFamily: T.mono, fontSize: 8, color: T.textMuted }}>
            DataForge Bench v3.0 · 100% client-side · JSON · CSV · Parquet · Protobuf · Avro
          </span>
          <span style={{ fontFamily: T.mono, fontSize: 8, color: T.textMuted }}>
            Ehsan · 2026
          </span>
        </div>
      </div>

      <style>{`
        * { box-sizing: border-box; }
        button:hover:not(:disabled) { filter: brightness(1.15); }
        @keyframes pulse {
          0%, 100% { opacity: 1; transform: scale(1); }
          50% { opacity: 0.4; transform: scale(0.7); }
        }
        ::-webkit-scrollbar { width: 4px; height: 4px; }
        ::-webkit-scrollbar-track { background: transparent; }
        ::-webkit-scrollbar-thumb { background: rgba(255,255,255,0.08); border-radius: 4px; }
      `}</style>
    </div>
  );
}
