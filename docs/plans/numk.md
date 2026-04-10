# $numK Aggregation Pipeline Stage: Implementation Plan

## Table of Contents

1. [What This Stage Does](#what-this-stage-does)
2. [User-Facing Specification](#user-facing-specification)
3. [Architecture Overview](#architecture-overview)
4. [MongoDB Pipeline Stage Concepts You Need to Know](#mongodb-pipeline-stage-concepts-you-need-to-know)
5. [Vector Types and the BinData Format](#vector-types-and-the-bindata-format)
6. [The numkong (simsimd) Library](#the-numkong-simsimd-library)
7. [Performance Design: Batched Packed API](#performance-design-batched-packed-api)
8. [Performance Design: Dynamic Batch Sizing](#performance-design-dynamic-batch-sizing)
9. [Priority Queue Design](#priority-queue-design)
10. [Files to Create and Modify](#files-to-create-and-modify)
11. [File 1: document_source_num_k.h](#file-1-document_source_num_kh)
12. [File 2: document_source_num_k.cpp](#file-2-document_source_num_kcpp)
13. [File 3: num_k_stage.h](#file-3-num_k_stageh)
14. [File 4: num_k_stage.cpp](#file-4-num_k_stagecpp)
15. [File 5: BUILD.bazel Changes](#file-5-buildbazel-changes)
16. [Error Handling](#error-handling)
17. [Hardware Platform Support](#hardware-platform-support)
18. [Testing Strategy](#testing-strategy)
19. [Appendix: numkong Function Reference](#appendix-numkong-function-reference)

---

## What This Stage Does

`$numK` is a brute-force vector similarity search stage. Given a query vector, it scans
all incoming documents, computes a similarity score between the query vector and a vector
field in each document, and returns the K most similar documents with their scores.

Think of it as: "find the K nearest neighbors to this query vector, using raw math on
every document" -- no index required.

---

## User-Facing Specification

```javascript
db.collection.aggregate([
  { $numK: {
      queryVector: [1.0, 2.0, 3.0],   // the vector to compare against
      path: "embedding",               // field in each doc containing a vector
      k: 10,                           // how many results to return
      metric: "cosine",                // similarity metric
      scoreField: "score"              // field name for the computed score
  }}
])
```

### Parameters

| Parameter     | Type                  | Required | Default   | Description |
|---------------|-----------------------|----------|-----------|-------------|
| `queryVector` | array, BinData, or expression | Yes | -- | The query vector. Can be a literal array of numbers, a BinData value, or a variable reference like `"$$myVec"`. |
| `path`        | string                | Yes      | --        | Dot-path to the vector field in each document (e.g. `"embedding"` or `"nested.vec"`). |
| `k`           | positive integer      | Yes      | --        | Number of top results to return. Must be in [1, 10000]. |
| `metric`      | string enum           | Yes      | --        | One of `"cosine"`, `"dotProduct"`, `"euclidean"`. |
| `scoreField`  | string                | No       | `"score"` | Name of the field added to each output document containing the similarity score. |

### Output

The stage outputs exactly `min(k, inputDocCount)` documents, ordered by descending
similarity score. Each output document is the original document with one additional field
(named by `scoreField`) containing the computed score as a double.

### Similarity Score Conventions

The score is always oriented so that **higher = more similar**:

- **cosine**: `1.0 - angularDistance`. Range [0, 1] for normalized vectors (1 = identical).
  Angular distance is 0 when vectors point in the same direction, 1 when orthogonal.
- **dotProduct**: The raw dot product value. Can be negative. Higher is more similar.
- **euclidean**: `-euclideanDistance`. Always <= 0. Closer to 0 = more similar. This
  negation ensures the "higher = more similar" invariant so the priority queue and sort
  order work uniformly across all metrics.

---

## Architecture Overview

```
User BSON ──► DocumentSourceNumK          (planning layer: parsing, constraints, serialization)
                     │
                     ▼
              NumKStage                   (execution layer: batched similarity + top-K selection)
                     │
                     ▼
              Top-K Documents with scores
```

This is a **Pattern C blocking stage** (see `docs/aggregation_pipeline_stages.md`). It
must consume all upstream input before producing any output, because we cannot know which
documents are in the top-K until we have seen every document.

The data flow inside the execution stage:

```
Upstream docs ──► Extract vectors ──► Batch into contiguous buffer
                                              │
                                              ▼
                                      Pack (nk_dots_pack_*)
                                              │
                                              ▼
                                      Score (nk_*_packed_*)  ◄── Query vector
                                              │
                                              ▼
                                      Insert into bounded priority queue (size K)
                                              │
                                      (repeat for next batch)
                                              │
                                              ▼
                                      Drain: sort queue, add scoreField, emit
```

---

## MongoDB Pipeline Stage Concepts You Need to Know

If you have not implemented a pipeline stage before, read
`docs/aggregation_pipeline_stages.md` first. Here is a minimal summary of what matters
for `$numK`:

### Three Layers

1. **LiteParsedDocumentSource** -- Lightweight early validation. We use the default macro
   `DEFINE_LITE_PARSED_STAGE_DEFAULT_DERIVED(NumK)` which auto-generates this. No custom
   code needed.

2. **DocumentSource** (planning layer) -- The class `DocumentSourceNumK` lives in
   `src/mongo/db/pipeline/`. It parses the BSON spec, stores parsed state (query vector
   expression, path, k, metric, scoreField), declares constraints, and supports
   serialization for explain/round-trip. It does NOT execute anything.

3. **exec::agg::Stage** (execution layer) -- The class `NumKStage` lives in
   `src/mongo/db/exec/agg/`. It implements `doGetNext()` which actually pulls documents,
   computes similarities, and returns results. This is where all the numkong code lives.

### Registration Macros

Three separate registrations wire everything together at process startup:

```cpp
// 1. Lite parser: maps "$numK" string to lite parser function
REGISTER_LITE_PARSED_DOCUMENT_SOURCE(numK, NumKLiteParsed::parse, AllowedWithApiStrict::kAlways);

// 2. DocumentSource builder: maps StageParams::Id to DocumentSource factory
REGISTER_DOCUMENT_SOURCE_WITH_STAGE_PARAMS_DEFAULT(numK, DocumentSourceNumK, NumKStageParams);

// 3. Execution stage builder: maps DocumentSource::Id to exec stage factory
REGISTER_AGG_STAGE_MAPPING(numK, DocumentSourceNumK::id, documentSourceNumKToStageFn);
```

### Blocking Stage Pattern

The `doGetNext()` method follows the standard blocking pattern:

```cpp
GetNextResult NumKStage::doGetNext() {
    if (!_populated) {
        populateFromUpstream();  // consume all input, compute scores, fill priority queue
        _populated = true;
        // sort the priority queue results for output
    }
    if (_outputIndex < _results.size()) {
        return makeResultDocument(_outputIndex++);
    }
    return GetNextResult::makeEOF();
}
```

### Key Types

- `Document` -- Immutable handle to a document (copy-on-write). Cheap to copy (refcount).
- `MutableDocument` -- Writable view. Use `input.releaseDocument()` to get sole ownership
  (avoids clone). Then mutate, then `freeze()` to get back a `Document`.
- `Value` -- 16-byte tagged union. Can hold any BSON type. Use `Value(BSONBinData(...))` to
  construct BinData values, `val.getBinData()` to read them.
- `GetNextResult` -- Tagged union: `kAdvanced` (has a document), `kEOF` (done),
  `kPauseExecution` (retry later).
- `Expression` -- Parsed aggregation expression. Call `evaluate(root, variables)` to get
  a `Value`. Supports `$$variables`.
- `ExpressionContext` -- Per-pipeline context. Access via `pExpCtx` in the stage.

---

## Vector Types and the BinData Format

### What Vectors Look Like in Documents

Documents can store vectors in two ways:

1. **Array of numbers**: `{ embedding: [1.0, 2.0, 3.0] }`. Each element is a BSON double.
   We treat these as float32 for similarity computation.

2. **BinData with Vector subtype (9)**: A compact binary encoding. The payload layout after
   the standard BSON BinData header is:

   ```
   Byte 0:    dtype  -- 0x27 (FLOAT32), 0x03 (INT8), 0x10 (PACKED_BIT)
   Byte 1:    padding -- bit count for PACKED_BIT, 0 for others
   Byte 2..:  raw element data
   ```

### How to Extract Raw Vector Data

For **BinData vectors**, get the raw payload pointer:

```cpp
Value vecVal = document.getNestedField(path);
BSONBinData bd = vecVal.getBinData();
// bd.type should be BinDataType::Vector (9)
// SECURITY: Always validate bd.length >= 2 before accessing payload bytes.
// A BinData with length 0 or 1 would cause (bd.length - 2) to underflow,
// reading arbitrary memory past the payload.
uassert(/* id */, "payload too short", bd.length >= 2);
const uint8_t* payload = static_cast<const uint8_t*>(bd.data);
uint8_t dtype = payload[0];
// payload + 2 is the start of the actual vector data
const void* rawData = payload + 2;
size_t dataBytes = static_cast<size_t>(bd.length) - 2;
```

The dtype byte tells you the element type:
- `0x27` (FLOAT32): elements are `float` (4 bytes each). Dimension = dataBytes / 4.
- `0x03` (INT8): elements are `int8_t` (1 byte each). Dimension = dataBytes.
- `0x10` (PACKED_BIT): elements are bits packed into bytes. Dimension = dataBytes * 8 - padding.

For **array vectors**, iterate the array and copy to a `std::vector<float>`:

```cpp
Value vecVal = document.getNestedField(path);
// vecVal.isArray() == true
const auto& arr = vecVal.getArray();
std::vector<float> buf(arr.size());
for (size_t i = 0; i < arr.size(); ++i) {
    buf[i] = static_cast<float>(arr[i].coerceToDouble());
}
```

### Type Matching Rule

The query vector and document vectors must have the **same dtype**. If the query is a
float32 array, all document vectors must also be float32 (array or BinData FLOAT32). If
the query is BinData INT8, documents must also be BinData INT8. Mismatches are errors.

Dimension must also match exactly across query and all documents.

---

## The numkong (simsimd) Library

numkong is a C library providing SIMD-accelerated vector similarity functions. It lives at
`src/third_party/simsimd/` and its headers are under `dist/include/numkong/`.

The main umbrella header is `numkong/numkong.h`. The key sub-headers for our use are:

| Header | Purpose |
|--------|---------|
| `numkong/dots.h` | Dot product: single-pair and batched packed |
| `numkong/spatial.h` | Euclidean and angular (cosine) distance: single-pair |
| `numkong/spatials.h` | Batched packed angular and euclidean distances |
| `numkong/set.h` | Hamming and Jaccard: single-pair |
| `numkong/sets.h` | Batched packed Hamming and Jaccard |
| `numkong/types.h` | Type definitions (`nk_f32_t`, `nk_i8_t`, `nk_u1x8_t`, etc.) |
| `numkong/capabilities.h` | Runtime CPU feature detection and dispatch |

### Function Naming Convention

```
nk_{kernel}_{type}         -- single-pair function
nk_{kernel}s_packed_{type} -- batched function (note the 's')
nk_dots_pack_{type}        -- packing function for batched API
nk_dots_packed_size_{type} -- query how many bytes the packed buffer needs
```

Examples:
- `nk_dot_f32(a, b, n, &result)` -- dot product of two float32 vectors
- `nk_dots_packed_f32(a, b_packed, results, rows, cols, depth, a_stride, r_stride)` -- batched
- `nk_angular_f32(a, b, n, &result)` -- angular distance of two float32 vectors
- `nk_angulars_packed_f32(a, b_packed, results, rows, cols, depth, a_stride, r_stride)` -- batched

### Runtime Dispatch

All `nk_*` functions automatically dispatch to the best available SIMD backend at runtime.
The dispatch code in `capabilities.h` probes CPU features (via CPUID on x86, MRS on ARM)
and selects among compiled backends. You do NOT need to call any initialization function --
the first call auto-detects.

---

## Performance Design: Batched Packed API

This is the most important performance decision in the implementation.

### The Problem with Naive Per-Document Similarity

A naive approach would call `nk_dot_f32(query, docVec, dim, &score)` once per document.
This is slow because:

- Function call overhead per document
- The query vector is loaded from memory for every call
- No opportunity for the CPU to use wide matrix multiply hardware (AMX, SME)
- Poor cache locality -- document vectors are scattered in Document storage

### The Solution: Pack-and-Batch

numkong provides a GEMM-style (General Matrix Multiply) batched API designed for exactly
our 1-query-to-N-documents use case. It works in two phases:

**Phase 1: Pack** -- Rearrange N document vectors from row-major into a hardware-optimal
tiled layout:

```cpp
// Query how many bytes the packed buffer needs
size_t packedBytes = nk_dots_packed_size_f32(batchCount, dimension);

// Allocate the packed buffer
std::vector<uint8_t> packed(packedBytes);

// Pack the document vectors (also pre-computes vector norms for angular/euclidean)
nk_dots_pack_f32(
    batchBuffer,        // pointer to contiguous row-major float32 vectors
    batchCount,         // number of vectors (width)
    dimension,          // vector dimension (depth)
    dimension * 4,      // stride in bytes between consecutive vectors
    packed.data()       // output: packed buffer
);
```

The packed format is opaque and backend-specific. On Intel AMX it creates 16x32 tiles with
interleaved pairs; on ARM NEON/SVE it creates arrangements optimized for vector register
widths. The packing also pre-computes L2 norms for each vector, which angular and
euclidean metrics need.

**Phase 2: Score** -- Compute all N similarities in a single call:

```cpp
// For cosine similarity (angular distance):
std::vector<double> results(batchCount);
nk_angulars_packed_f32(
    queryVec,               // pointer to query vector (1 row)
    packed.data(),          // packed document vectors
    results.data(),         // output: N angular distances
    1,                      // rows (1 query)
    batchCount,             // cols (N documents)
    dimension,              // depth (vector dimension)
    dimension * sizeof(float),  // a_stride (query row stride in bytes)
    batchCount * sizeof(double) // r_stride (result row stride in bytes)
);
```

### Why This Is Fast

- The query vector stays in CPU registers across all N comparisons
- The packed layout matches the CPU's SIMD/matrix hardware tile sizes:
  - Intel AMX: 1024-byte tiles (TDPBF16PS, TDPBSSD instructions)
  - ARM NEON: 128-bit vector registers with FMLA/SDOT
  - AVX-512: 512-bit vector registers with FMA
- Norms are computed during packing, not redundantly per comparison
- Contiguous memory layout maximizes cache line utilization
- Single function call amortizes all dispatch and setup overhead over N vectors

---

## Performance Design: Dynamic Batch Sizing

### Why Batch Size Matters

If the batch is too small, we under-utilize the packed API (setup overhead dominates).
If the batch is too large, the packed buffer spills out of the CPU's L2 cache and we get
expensive cache misses.

### L2 Cache Sizes on Target Platforms

These are the per-core L2 cache sizes for the CPUs we target:

| CPU | L2 per Core |
|-----|-------------|
| AWS Graviton2 (Neoverse N1) -- **primary target** | 1 MB |
| AWS Graviton3 (Neoverse V1) | 1 MB |
| AWS Graviton4 (Neoverse V2) | 2 MB |
| Intel Ice Lake Xeon | 1 MB |
| Intel Sapphire Rapids Xeon | 2 MB |
| Intel Haswell | 256 KB |

The safe minimum is **1 MB** (Graviton2 is our primary target).

### Working Set Analysis

During the pack-and-score cycle, the CPU needs to access:

1. The raw batch buffer: `batchCount * dimension * elemSize` bytes
2. The packed buffer: approximately the same size plus a norms footer
3. The query vector: `dimension * elemSize` bytes (small, stays in registers)
4. The results array: `batchCount * 8` bytes (small)

The dominant cost is (1) + (2), which is roughly **2x the raw batch size**. To keep this
within 1 MB L2 with some headroom for other data:

```
kTargetBatchBytes = 384 * 1024    // 384 KB for the raw batch
// ~384 KB raw + ~384 KB packed = ~768 KB, leaving ~256 KB headroom in 1 MB L2
```

### Batch Size Formula

Compute the batch size at runtime once the vector dimension and element size are known:

```cpp
static constexpr size_t kTargetBatchBytes = 384 * 1024;  // 384 KB
static constexpr size_t kMinBatchSize = 16;
static constexpr size_t kMaxBatchSize = 512;

size_t vectorBytes = dimension * elemSize;
size_t batchSize = std::clamp(kTargetBatchBytes / vectorBytes, kMinBatchSize, kMaxBatchSize);
```

Examples for common embedding sizes:

| Dimension | Element Type | Bytes/Vec | Batch Size |
|-----------|-------------|-----------|------------|
| 128 | float32 | 512 B | 512 (clamped max) |
| 384 | float32 | 1.5 KB | 256 |
| 768 | float32 | 3 KB | 128 |
| 1536 | float32 | 6 KB | 64 |
| 3072 | float32 | 12 KB | 32 |
| 768 | int8 | 768 B | 512 (clamped max) |
| 1536 | int8 | 1.5 KB | 256 |
| 1024 | binary (bits) | 128 B | 512 (clamped max) |

### Buffer Management

For each batch cycle:

1. Allocate the raw batch buffer: `batchSize * vectorBytes` bytes (reuse across batches)
2. Allocate the packed buffer: `nk_dots_packed_size_*(batchSize, dimension)` bytes (reuse)
3. Allocate the results array: `batchSize * sizeof(result_type)` bytes (reuse)
4. Fill the raw buffer with vectors from the next `batchSize` documents
5. Pack, score, insert into priority queue
6. Repeat from step 4

All three buffers are allocated once and reused across batches. Only the Documents
themselves in the priority queue accumulate.

---

## Priority Queue Design

### Data Structure

Use a **bounded min-heap** of size K. Each entry is a `{score, Document}` pair. The heap
is ordered by score ascending, so the root is the **worst** (lowest-score) entry.

```cpp
struct ScoredDocument {
    double score;
    Document doc;

    bool operator<(const ScoredDocument& other) const {
        return score < other.score;  // min-heap: worst score at top
    }
};

// std::priority_queue is a max-heap by default, so with operator<
// defined as above, the smallest score is at top... but actually
// std::priority_queue puts the LARGEST at top.
// We want the smallest at top so we can evict it. Use std::greater:
std::priority_queue<ScoredDocument, std::vector<ScoredDocument>, std::greater<>> _heap;
```

Actually, the simplest approach: use `std::vector` + `std::push_heap` / `std::pop_heap`
with a comparator that puts the minimum score at the top. When the vector exceeds K
elements, pop the minimum.

### Insertion Logic

```
for each scored document (score, doc):
    if heap.size() < K:
        heap.push(score, doc)
    else if score > heap.top().score:
        heap.pop()
        heap.push(score, doc)
    // else: this doc is worse than the worst in top-K, discard it
```

This means we never store more than K documents, regardless of input size.

### Draining

After all batches are processed, the heap contains at most K documents. To output them
in descending score order (best first):

```cpp
// Sort the heap backing vector by descending score
std::sort(_results.begin(), _results.end(),
          [](const auto& a, const auto& b) { return a.score > b.score; });
```

Then iterate `_results` in order, adding the `scoreField` to each document via
`MutableDocument`.

---

## Files to Create and Modify

All new code is isolated into 4 new files. The only existing file touched is `BUILD.bazel`
(3 lines added).

| File | Layer | Purpose |
|------|-------|---------|
| `src/mongo/db/pipeline/document_source_num_k.h` | Planning | DocumentSource class declaration |
| `src/mongo/db/pipeline/document_source_num_k.cpp` | Planning | Parsing, registration, serialization |
| `src/mongo/db/exec/agg/num_k_stage.h` | Execution | NumKStage class declaration |
| `src/mongo/db/exec/agg/num_k_stage.cpp` | Execution | All numkong integration, batch logic, priority queue |
| `src/mongo/db/pipeline/BUILD.bazel` | Build | Add source files + simsimd dependency |

---

## File 1: document_source_num_k.h

This is the planning-layer header. It declares the `DocumentSourceNumK` class.

### Key Elements

```cpp
#pragma once

#include "mongo/db/pipeline/document_source.h"
#include "mongo/db/pipeline/expression.h"
#include "mongo/db/pipeline/lite_parsed_document_source.h"

namespace mongo {

// Auto-generates NumKStageParams and NumKLiteParsed with default implementations.
// This means: no special privileges, no foreign namespaces, no custom lite parsing.
DEFINE_LITE_PARSED_STAGE_DEFAULT_DERIVED(NumK);

class DocumentSourceNumK final : public DocumentSource {
public:
    static constexpr StringData kStageName = "$numK"_sd;

    // --- Required overrides ---

    // Unique ID for O(1) type identification (no RTTI)
    static const Id& id;
    Id getId() const override { return id; }

    const char* getSourceName() const override { return kStageName.data(); }

    // This is a blocking stage that buffers all input before producing output.
    StageConstraints constraints(PipelineSplitState) const final {
        return StageConstraints(
            StreamType::kBlocking,
            PositionRequirement::kNone,
            HostTypeRequirement::kNone,
            DiskUseRequirement::kNoDiskUse,
            FacetRequirement::kAllowed,
            TransactionRequirement::kAllowed,
            LookupRequirement::kAllowed,
            UnionRequirement::kAllowed);
    }

    // --- Factory ---
    static boost::intrusive_ptr<DocumentSource> createFromBson(
        BSONElement elem,
        const boost::intrusive_ptr<ExpressionContext>& expCtx);

    // --- Serialization + optimization support ---
    Value serialize(const SerializationOptions& opts) const final;
    DepsTracker::State getDependencies(DepsTracker* deps) const final;
    void addVariableRefs(std::set<Variables::Id>* refs) const final;
    GetModPathsReturn getModifiedPaths() const final;

    boost::optional<DistributedPlanLogic> distributedPlanLogic(
        const DistributedPlanContext*) override {
        // In a sharded cluster, run on the merge node (needs all docs to find top-K)
        return DistributedPlanLogic{nullptr, this, boost::none};
    }

    // --- Accessors (used by NumKStage factory) ---
    const boost::intrusive_ptr<Expression>& getQueryVectorExpr() const { return _queryVectorExpr; }
    const std::string& getPath() const { return _path; }
    long long getK() const { return _k; }
    const std::string& getMetric() const { return _metric; }
    const std::string& getScoreField() const { return _scoreField; }

private:
    DocumentSourceNumK(const boost::intrusive_ptr<ExpressionContext>& expCtx,
                       boost::intrusive_ptr<Expression> queryVectorExpr,
                       std::string path,
                       long long k,
                       std::string metric,
                       std::string scoreField);

    boost::intrusive_ptr<Expression> _queryVectorExpr;
    std::string _path;
    long long _k;
    std::string _metric;       // "cosine", "dotProduct", "euclidean"
    std::string _scoreField;   // default: "score"
};

}  // namespace mongo
```

### Notes for the Implementer

- `DEFINE_LITE_PARSED_STAGE_DEFAULT_DERIVED(NumK)` must appear **before** the class
  definition. It generates two classes: `NumKStageParams` (a `StageParams` subclass) and
  `NumKLiteParsed` (a `LiteParsedDocumentSource` subclass). Both are needed by the
  registration macros.
- The `_queryVectorExpr` is a parsed `Expression`, not a raw BSON value. This is what
  enables variable support (`"$$myVec"`).
- `DiskUseRequirement::kNoDiskUse` -- we do not spill to disk. The priority queue is
  bounded at K entries, so memory usage is controlled.

---

## File 2: document_source_num_k.cpp

This is the planning-layer implementation: registration, BSON parsing, serialization.

### Registration Macros

```cpp
#include "mongo/db/pipeline/document_source_num_k.h"
#include "mongo/db/pipeline/lite_parsed_document_source.h"

namespace mongo {

ALLOCATE_DOCUMENT_SOURCE_ID(numK, DocumentSourceNumK::id)

REGISTER_LITE_PARSED_DOCUMENT_SOURCE(numK,
                                     NumKLiteParsed::parse,
                                     AllowedWithApiStrict::kAlways);

REGISTER_DOCUMENT_SOURCE_WITH_STAGE_PARAMS_DEFAULT(numK,
                                                   DocumentSourceNumK,
                                                   NumKStageParams);
```

### createFromBson Implementation

This is the core parsing function. It validates every field and produces good error
messages.

```cpp
boost::intrusive_ptr<DocumentSource> DocumentSourceNumK::createFromBson(
    BSONElement elem,
    const boost::intrusive_ptr<ExpressionContext>& expCtx) {

    uassert(ErrorCodes::FailedToParse,
            str::stream() << kStageName << " spec must be an object, got " << typeName(elem.type()),
            elem.type() == BSONType::Object);

    auto spec = elem.embeddedObject();

    // Mark SBE incompatible immediately
    expCtx->setSbeCompatibility(SbeCompatibility::notCompatible);

    // --- Parse required fields ---

    // path (string)
    auto pathElem = spec["path"];
    uassert(/* id */, "$numK requires 'path' as a string", pathElem && pathElem.type() == String);
    std::string path = pathElem.str();

    // k (positive integer)
    auto kElem = spec["k"];
    uassert(/* id */, "$numK requires 'k' as a positive integer", kElem && kElem.isNumber());
    long long k = kElem.safeNumberLong();
    uassert(/* id */, "'k' must be >= 1", k >= 1);

    // metric (string enum)
    auto metricElem = spec["metric"];
    uassert(/* id */, "$numK requires 'metric' as a string", metricElem && metricElem.type() == String);
    std::string metric = metricElem.str();
    uassert(/* id */,
            "'metric' must be 'cosine', 'dotProduct', or 'euclidean'",
            metric == "cosine" || metric == "dotProduct" || metric == "euclidean");

    // queryVector (expression -- supports arrays, BinData, variables)
    auto qvElem = spec["queryVector"];
    uassert(/* id */, "$numK requires 'queryVector'", qvElem);
    auto queryVectorExpr = Expression::parseOperand(expCtx.get(), qvElem, expCtx->variablesParseState);

    // --- Parse optional fields ---

    std::string scoreField = "score";
    if (auto sf = spec["scoreField"]) {
        uassert(/* id */, "'scoreField' must be a string", sf.type() == String);
        scoreField = sf.str();
        uassert(/* id */, "'scoreField' must not be empty", !scoreField.empty());
    }

    // --- Reject unknown fields ---
    // (iterate spec, check each field name against the known set)

    return new DocumentSourceNumK(expCtx, queryVectorExpr, path, k, metric, scoreField);
}
```

### serialize Implementation

Round-trip serialization for explain output and sharded forwarding:

```cpp
Value DocumentSourceNumK::serialize(const SerializationOptions& opts) const {
    MutableDocument spec;
    spec["path"] = opts.serializeLiteral(_path);
    spec["k"] = opts.serializeLiteral(_k);
    spec["metric"] = opts.serializeLiteral(_metric);
    spec["queryVector"] = _queryVectorExpr->serialize(opts);
    if (_scoreField != "score") {
        spec["scoreField"] = opts.serializeLiteral(_scoreField);
    }
    return Value(DOC(kStageName << spec.freeze()));
}
```

### getDependencies

Declares that the stage needs the vector field path:

```cpp
DepsTracker::State DocumentSourceNumK::getDependencies(DepsTracker* deps) const {
    deps->fields.insert(_path);
    _queryVectorExpr->addDependencies(deps);
    return DepsTracker::State::SEE_NEXT;
}
```

### getModifiedPaths

The stage adds exactly one field (the scoreField):

```cpp
GetModPathsReturn DocumentSourceNumK::getModifiedPaths() const {
    return {GetModPathsReturn::Type::kFiniteSet, OrderedPathSet{_scoreField}, {}};
}
```

---

## File 3: num_k_stage.h

The execution-layer header.

### Key Elements

```cpp
#pragma once

#include "mongo/db/exec/agg/stage.h"
#include "mongo/db/exec/document_value/document.h"
#include "mongo/db/pipeline/expression.h"

#include <queue>
#include <string>
#include <vector>

namespace mongo::exec::agg {

class NumKStage final : public Stage {
public:
    enum class Metric { kCosine, kDotProduct, kEuclidean };
    enum class VectorDType { kFloat32, kInt8, kBinary };

    NumKStage(StringData stageName,
              const boost::intrusive_ptr<ExpressionContext>& pExpCtx,
              boost::intrusive_ptr<Expression> queryVectorExpr,
              std::string path,
              long long k,
              Metric metric,
              std::string scoreField);

private:
    GetNextResult doGetNext() final;

    // --- Populate phase ---
    void populate();
    void evaluateQueryVector();
    VectorDType detectDType(const Value& vecVal) const;
    void extractVector(const Value& vecVal, size_t batchSlot);
    void processBatch(size_t count);

    // --- numkong batch operations ---
    void packAndScoreFloat32(size_t count);
    void packAndScoreInt8(size_t count);
    void packAndScoreBinary(size_t count);

    // --- Configuration ---
    boost::intrusive_ptr<Expression> _queryVectorExpr;
    std::string _path;
    long long _k;
    Metric _metric;
    std::string _scoreField;

    // --- Runtime state ---
    bool _populated = false;
    size_t _outputIndex = 0;
    VectorDType _dtype;
    size_t _dimension = 0;
    size_t _batchSize = 0;

    // Query vector raw data (populated once)
    std::vector<uint8_t> _queryVecRaw;

    // Batch buffers (reused across batches)
    std::vector<uint8_t> _batchBuffer;      // contiguous raw vectors
    std::vector<uint8_t> _packedBuffer;     // numkong packed format
    std::vector<Document> _batchDocs;       // docs for current batch
    std::vector<double> _scoreBuffer;       // similarity results

    // Output: top-K results sorted by descending score
    struct ScoredDocument {
        double score;
        Document doc;
    };
    std::vector<ScoredDocument> _results;   // final sorted output
    std::vector<ScoredDocument> _heap;      // bounded min-heap during populate
};

}  // namespace mongo::exec::agg
```

---

## File 4: num_k_stage.cpp

This is the core file with all the numkong integration. It is the largest and most
complex file.

### Includes

```cpp
#include "mongo/db/exec/agg/num_k_stage.h"

#include "mongo/db/exec/agg/document_source_to_stage_registry.h"
#include "mongo/db/pipeline/document_source_num_k.h"

// numkong headers (simsimd)
#include <numkong/numkong.h>

#include <algorithm>
#include <cmath>
#include <cstring>
```

### Stage Registration

```cpp
namespace mongo {

boost::intrusive_ptr<exec::agg::Stage> documentSourceNumKToStageFn(
    const boost::intrusive_ptr<DocumentSource>& ds) {
    auto* numKDS = dynamic_cast<DocumentSourceNumK*>(ds.get());
    tassert(/* id */, "expected DocumentSourceNumK", numKDS);

    auto metric = /* convert string to enum */;

    return make_intrusive<exec::agg::NumKStage>(
        numKDS->kStageName,
        numKDS->getExpCtx(),
        numKDS->getQueryVectorExpr(),
        numKDS->getPath(),
        numKDS->getK(),
        metric,
        numKDS->getScoreField());
}

namespace exec::agg {

REGISTER_AGG_STAGE_MAPPING(numK, DocumentSourceNumK::id, documentSourceNumKToStageFn)
```

### Constructor

```cpp
NumKStage::NumKStage(/* params */)
    : Stage(stageName, pExpCtx),
      _queryVectorExpr(std::move(queryVectorExpr)),
      _path(std::move(path)),
      _k(k),
      _metric(metric),
      _scoreField(std::move(scoreField)) {}
```

### doGetNext -- The Entry Point

```cpp
GetNextResult NumKStage::doGetNext() {
    if (!_populated) {
        populate();
        _populated = true;
    }
    if (_outputIndex < _results.size()) {
        auto& scored = _results[_outputIndex++];
        MutableDocument md(std::move(scored.doc));
        md[_scoreField] = Value(scored.score);
        return md.freeze();
    }
    return GetNextResult::makeEOF();
}
```

### populate -- The Main Loop

This is the heart of the implementation. Pseudocode:

```cpp
void NumKStage::populate() {
    // Step 1: Evaluate the query vector expression
    evaluateQueryVector();

    // Step 2: Compute dynamic batch size
    size_t elemSize = (_dtype == VectorDType::kFloat32) ? 4
                    : (_dtype == VectorDType::kInt8) ? 1
                    : ((_dimension + 7) / 8) /* binary: bytes for N bits */;
    size_t vectorBytes = (_dtype == VectorDType::kBinary)
                       ? ((_dimension + 7) / 8)
                       : (_dimension * elemSize);

    constexpr size_t kTargetBatchBytes = 384 * 1024;
    _batchSize = std::clamp(kTargetBatchBytes / vectorBytes, size_t(16), size_t(512));

    // Step 3: Allocate reusable buffers
    _batchBuffer.resize(_batchSize * vectorBytes);
    _batchDocs.reserve(_batchSize);

    size_t packedSize = /* call nk_dots_packed_size_* based on _dtype */;
    _packedBuffer.resize(packedSize);
    _scoreBuffer.resize(_batchSize);

    // Step 4: Consume upstream in batches
    size_t batchCount = 0;
    for (auto input = pSource->getNext(); input.isAdvanced(); input = pSource->getNext()) {
        Document doc = input.releaseDocument();

        // Extract vector from document, copy into _batchBuffer[batchCount]
        Value vecVal = doc.getNestedField(_path);
        // ... validate dtype and dimension match ...
        extractVector(vecVal, batchCount);
        _batchDocs.push_back(std::move(doc));
        batchCount++;

        if (batchCount == _batchSize) {
            processBatch(batchCount);
            batchCount = 0;
            _batchDocs.clear();
        }
    }

    // Process final partial batch
    if (batchCount > 0) {
        processBatch(batchCount);
    }

    // Step 5: Sort the heap for output (descending score)
    _results.assign(
        std::make_move_iterator(_heap.begin()),
        std::make_move_iterator(_heap.end()));
    std::sort(_results.begin(), _results.end(),
              [](const auto& a, const auto& b) { return a.score > b.score; });
}
```

### evaluateQueryVector

```cpp
void NumKStage::evaluateQueryVector() {
    Value qv = _queryVectorExpr->evaluate({}, &pExpCtx->variables);

    if (qv.isArray()) {
        // Convert array of numbers to float32
        const auto& arr = qv.getArray();
        uassert(/* id */, "queryVector array must not be empty", !arr.empty());
        _dtype = VectorDType::kFloat32;
        _dimension = arr.size();
        _queryVecRaw.resize(_dimension * sizeof(float));
        float* out = reinterpret_cast<float*>(_queryVecRaw.data());
        for (size_t i = 0; i < arr.size(); ++i) {
            uassert(/* id */, "queryVector elements must be numeric", arr[i].numeric());
            out[i] = static_cast<float>(arr[i].coerceToDouble());
        }
    } else if (qv.getType() == BSONType::BinData) {
        BSONBinData bd = qv.getBinData();
        uassert(/* id */, "queryVector BinData must be Vector subtype",
                bd.type == BinDataType::Vector);

        // SECURITY: Validate payload has at least the 2-byte header (dtype + padding).
        // Without this, bd.length < 2 causes an integer underflow on (bd.length - 2),
        // which would read arbitrary memory past the BinData payload (Heartbleed-class).
        uassert(/* id */, "BinData payload too short (need at least 2-byte header)",
                bd.length >= 2);

        const uint8_t* payload = static_cast<const uint8_t*>(bd.data);
        uint8_t dtypeByte = payload[0];
        uint8_t paddingByte = payload[1];
        const void* rawData = payload + 2;
        size_t dataBytes = static_cast<size_t>(bd.length) - 2;

        if (dtypeByte == 0x27) {        // FLOAT32
            _dtype = VectorDType::kFloat32;
            _dimension = dataBytes / sizeof(float);
        } else if (dtypeByte == 0x03) { // INT8
            _dtype = VectorDType::kInt8;
            _dimension = dataBytes;
        } else if (dtypeByte == 0x10) { // PACKED_BIT
            _dtype = VectorDType::kBinary;
            // SECURITY: Validate padding is in [0, 7]. A crafted padding > 7 causes
            // (dataBytes * 8 - padding) to underflow to ~SIZE_MAX, poisoning all
            // downstream buffer sizes and enabling heap overflow.
            uassert(/* id */, "PACKED_BIT padding must be in [0, 7]", paddingByte <= 7);
            uassert(/* id */, "PACKED_BIT padding exceeds data size",
                    dataBytes * 8 >= paddingByte);
            _dimension = dataBytes * 8 - paddingByte;
        } else {
            uasserted(/* id */, "unsupported BinData vector dtype");
        }

        uassert(/* id */, "queryVector must not be zero-dimensional", _dimension > 0);

        _queryVecRaw.assign(
            static_cast<const uint8_t*>(rawData),
            static_cast<const uint8_t*>(rawData) + dataBytes);
    } else {
        uasserted(/* id */, "queryVector must be an array or BinData Vector");
    }
}
```

### processBatch -- Pack and Score

```cpp
void NumKStage::processBatch(size_t count) {
    switch (_dtype) {
        case VectorDType::kFloat32: packAndScoreFloat32(count); break;
        case VectorDType::kInt8:    packAndScoreInt8(count); break;
        case VectorDType::kBinary:  packAndScoreBinary(count); break;
    }

    // Insert scored docs into the bounded min-heap
    for (size_t i = 0; i < count; ++i) {
        double score = _scoreBuffer[i];

        if (static_cast<long long>(_heap.size()) < _k) {
            _heap.push_back({score, std::move(_batchDocs[i])});
            std::push_heap(_heap.begin(), _heap.end(),
                           [](const auto& a, const auto& b) { return a.score > b.score; });
        } else if (score > _heap.front().score) {
            std::pop_heap(_heap.begin(), _heap.end(),
                          [](const auto& a, const auto& b) { return a.score > b.score; });
            _heap.back() = {score, std::move(_batchDocs[i])};
            std::push_heap(_heap.begin(), _heap.end(),
                           [](const auto& a, const auto& b) { return a.score > b.score; });
        }
        // else: discard -- this doc is worse than the worst in top-K
    }
}
```

### packAndScoreFloat32

```cpp
void NumKStage::packAndScoreFloat32(size_t count) {
    const nk_f32_t* query = reinterpret_cast<const nk_f32_t*>(_queryVecRaw.data());
    const nk_f32_t* batch = reinterpret_cast<const nk_f32_t*>(_batchBuffer.data());
    nk_size_t depth = static_cast<nk_size_t>(_dimension);
    nk_size_t stride = depth * sizeof(nk_f32_t);

    // Resize packed buffer for this count (may be smaller for the last batch)
    size_t packedBytes = nk_dots_packed_size_f32(count, depth);
    _packedBuffer.resize(packedBytes);

    // Pack document vectors
    nk_dots_pack_f32(batch, count, depth, stride, _packedBuffer.data());

    // Compute scores
    std::vector<nk_f64_t> rawResults(count);
    nk_size_t rStride = count * sizeof(nk_f64_t);

    switch (_metric) {
        case Metric::kCosine:
            nk_angulars_packed_f32(query, _packedBuffer.data(), rawResults.data(),
                                   1, count, depth, stride, rStride);
            // Convert angular distance to similarity: score = 1 - distance
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = 1.0 - rawResults[i];
            }
            break;

        case Metric::kDotProduct:
            nk_dots_packed_f32(query, _packedBuffer.data(), rawResults.data(),
                               1, count, depth, stride, rStride);
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = rawResults[i];
            }
            break;

        case Metric::kEuclidean:
            nk_euclideans_packed_f32(query, _packedBuffer.data(), rawResults.data(),
                                    1, count, depth, stride, rStride);
            // Negate so higher = more similar
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = -rawResults[i];
            }
            break;
    }
}
```

### packAndScoreInt8

Same pattern as float32 but with `nk_i8_t` types:

```cpp
void NumKStage::packAndScoreInt8(size_t count) {
    const nk_i8_t* query = reinterpret_cast<const nk_i8_t*>(_queryVecRaw.data());
    const nk_i8_t* batch = reinterpret_cast<const nk_i8_t*>(_batchBuffer.data());
    nk_size_t depth = static_cast<nk_size_t>(_dimension);
    nk_size_t stride = depth * sizeof(nk_i8_t);

    size_t packedBytes = nk_dots_packed_size_i8(count, depth);
    _packedBuffer.resize(packedBytes);
    nk_dots_pack_i8(batch, count, depth, stride, _packedBuffer.data());

    switch (_metric) {
        case Metric::kCosine: {
            std::vector<nk_f32_t> rawResults(count);
            nk_size_t rStride = count * sizeof(nk_f32_t);
            nk_angulars_packed_i8(query, _packedBuffer.data(), rawResults.data(),
                                  1, count, depth, stride, rStride);
            for (size_t i = 0; i < count; ++i)
                _scoreBuffer[i] = 1.0 - static_cast<double>(rawResults[i]);
            break;
        }
        case Metric::kDotProduct: {
            std::vector<nk_i32_t> rawResults(count);
            nk_size_t rStride = count * sizeof(nk_i32_t);
            nk_dots_packed_i8(query, _packedBuffer.data(), rawResults.data(),
                              1, count, depth, stride, rStride);
            for (size_t i = 0; i < count; ++i)
                _scoreBuffer[i] = static_cast<double>(rawResults[i]);
            break;
        }
        case Metric::kEuclidean: {
            std::vector<nk_f32_t> rawResults(count);
            nk_size_t rStride = count * sizeof(nk_f32_t);
            nk_euclideans_packed_i8(query, _packedBuffer.data(), rawResults.data(),
                                   1, count, depth, stride, rStride);
            for (size_t i = 0; i < count; ++i)
                _scoreBuffer[i] = -static_cast<double>(rawResults[i]);
            break;
        }
    }
}
```

### packAndScoreBinary

Binary vectors need special handling because numkong operates on the bit-packed byte
arrays and uses different kernels:

```cpp
void NumKStage::packAndScoreBinary(size_t count) {
    const nk_u1x8_t* query = reinterpret_cast<const nk_u1x8_t*>(_queryVecRaw.data());
    const nk_u1x8_t* batch = reinterpret_cast<const nk_u1x8_t*>(_batchBuffer.data());
    nk_size_t depth = static_cast<nk_size_t>(_dimension);  // in BITS
    size_t byteWidth = (_dimension + 7) / 8;
    nk_size_t stride = byteWidth;

    size_t packedBytes = nk_dots_packed_size_u1(count, depth);
    _packedBuffer.resize(packedBytes);
    nk_dots_pack_u1(batch, count, depth, stride, _packedBuffer.data());

    switch (_metric) {
        case Metric::kDotProduct: {
            // popcount(a AND b) -- number of co-set bits
            std::vector<nk_u32_t> rawResults(count);
            nk_size_t rStride = count * sizeof(nk_u32_t);
            nk_dots_packed_u1(query, _packedBuffer.data(), rawResults.data(),
                              1, count, depth, stride, rStride);
            for (size_t i = 0; i < count; ++i)
                _scoreBuffer[i] = static_cast<double>(rawResults[i]);
            break;
        }
        case Metric::kEuclidean: {
            // Hamming distance = popcount(a XOR b), then sqrt for L2 in {0,1}^n
            std::vector<nk_u32_t> rawResults(count);
            nk_size_t rStride = count * sizeof(nk_u32_t);
            nk_hammings_packed_u1(batch, /* pack query instead */...);
            // Note: hammings_packed expects V rows x packed Q.
            // For 1-to-N: pack the query, pass batch as V.
            // See appendix for details on argument order.
            for (size_t i = 0; i < count; ++i)
                _scoreBuffer[i] = -std::sqrt(static_cast<double>(rawResults[i]));
            break;
        }
        case Metric::kCosine: {
            // cosine = dot(a,b) / (sqrt(popcount(a)) * sqrt(popcount(b)))
            // Step 1: compute all dot products
            std::vector<nk_u32_t> dots(count);
            nk_size_t rStride = count * sizeof(nk_u32_t);
            nk_dots_packed_u1(query, _packedBuffer.data(), dots.data(),
                              1, count, depth, stride, rStride);

            // Step 2: compute query norm (once)
            nk_u32_t queryPopcount;
            nk_dot_u1(query, query, depth, &queryPopcount);
            double queryNorm = std::sqrt(static_cast<double>(queryPopcount));

            // Step 3: compute each doc norm and final cosine
            for (size_t i = 0; i < count; ++i) {
                const nk_u1x8_t* docVec = batch + i * byteWidth;
                nk_u32_t docPopcount;
                nk_dot_u1(docVec, docVec, depth, &docPopcount);
                double docNorm = std::sqrt(static_cast<double>(docPopcount));
                double denom = queryNorm * docNorm;
                _scoreBuffer[i] = (denom > 0.0)
                    ? static_cast<double>(dots[i]) / denom
                    : 0.0;
            }
            break;
        }
    }
}
```

**Important note on binary cosine**: The batch dot product gives us the numerator for all
N documents in one fast call. The denominator requires per-document popcount (norm). We
compute the query norm once outside the loop, and document norms individually via
`nk_dot_u1(doc, doc, ...)`. This is the only metric+type combination that requires
per-document scalar calls, but the dominant cost (the dot products) is still batched.

### extractVector

Copies one document's vector data into the batch buffer at the given slot:

```cpp
void NumKStage::extractVector(const Value& vecVal, size_t batchSlot) {
    size_t vectorBytes;  // bytes per vector in the batch buffer

    if (_dtype == VectorDType::kFloat32 && vecVal.isArray()) {
        vectorBytes = _dimension * sizeof(float);
        float* dest = reinterpret_cast<float*>(_batchBuffer.data() + batchSlot * vectorBytes);
        const auto& arr = vecVal.getArray();
        uassert(/* id */,
                str::stream() << "vector dimension mismatch: expected " << _dimension
                              << " but got " << arr.size(),
                arr.size() == _dimension);
        for (size_t i = 0; i < arr.size(); ++i) {
            dest[i] = static_cast<float>(arr[i].coerceToDouble());
        }
    } else if (vecVal.getType() == BSONType::BinData) {
        BSONBinData bd = vecVal.getBinData();
        uassert(/* id */, "expected BinData Vector subtype", bd.type == BinDataType::Vector);

        // SECURITY: Same length check as evaluateQueryVector -- prevents buffer over-read
        // from malformed document BinData.
        uassert(/* id */, "BinData payload too short", bd.length >= 2);

        const uint8_t* payload = static_cast<const uint8_t*>(bd.data);
        const void* rawData = payload + 2;
        size_t dataBytes = static_cast<size_t>(bd.length) - 2;

        // Validate dtype matches query vector dtype
        uint8_t dtypeByte = payload[0];
        // ... validate dtypeByte matches _dtype ...
        // For PACKED_BIT: validate padding in [0, 7] and padding <= dataBytes * 8
        // ... validate dimension matches _dimension ...

        // SECURITY: Belt-and-suspenders check that the byte count matches the expected
        // slot size. Prevents heap overflow if padding manipulation makes dataBytes
        // larger than _vectorBytes while dimension still matches.
        tassert(/* id */, "dataBytes must equal _vectorBytes", dataBytes == _vectorBytes);

        std::memcpy(_batchBuffer.data() + batchSlot * _vectorBytes, rawData, _vectorBytes);
    } else {
        uasserted(/* id */, str::stream() << "field '" << _path
                  << "' must be an array of numbers or a BinData Vector");
    }
}
```

---

## File 5: BUILD.bazel Changes

Edit `src/mongo/db/pipeline/BUILD.bazel`:

### Add source files to the `pipeline` library srcs list

Insert these two lines in alphabetical order within the `srcs` list of the `pipeline`
target (starts around line 350):

```python
# Around line 382, after "document_source_match.cpp":
"document_source_num_k.cpp",

# Around line 470, after "//src/mongo/db/exec/agg:multi_stage.cpp" area:
"//src/mongo/db/exec/agg:num_k_stage.cpp",
```

### Add simsimd to the deps list

Insert in the `deps` list (starts around line 518):

```python
"//src/third_party/simsimd",
```

That is the only existing file you need to modify.

---

## Error Handling

The stage should produce clear, actionable error messages. Here are all the error cases:

### Parse-Time Errors (in createFromBson)

| Condition | Message |
|-----------|---------|
| Spec is not an object | `"$numK spec must be an object, got <type>"` |
| Missing `path` | `"$numK requires 'path' as a string"` |
| Missing `k` | `"$numK requires 'k' as a positive integer"` |
| `k` < 1 | `"'k' must be >= 1"` |
| `k` > 10000 | `"'k' must be <= 10000, got <value>"` |
| Missing `metric` | `"$numK requires 'metric' as a string"` |
| Invalid metric value | `"'metric' must be 'cosine', 'dotProduct', or 'euclidean'"` |
| Missing `queryVector` | `"$numK requires 'queryVector'"` |
| Empty `scoreField` | `"'scoreField' must not be empty"` |
| Unknown field in spec | `"$numK: unknown field '<name>'"` |

### Execution-Time Errors (in populate/processBatch)

| Condition | Message |
|-----------|---------|
| queryVector is not array/BinData | `"queryVector must be an array or BinData Vector"` |
| queryVector array is empty | `"queryVector must not be empty"` |
| queryVector element not numeric | `"queryVector elements must be numeric"` |
| queryVector BinData not Vector subtype | `"queryVector BinData must have Vector subtype (9)"` |
| BinData payload length < 2 | `"BinData Vector payload too short (need at least 2-byte header)"` |
| PACKED_BIT padding not in [0, 7] | `"PACKED_BIT padding must be in [0, 7]"` |
| PACKED_BIT padding exceeds data | `"PACKED_BIT padding exceeds data size"` |
| Zero-dimensional vector | `"queryVector must not be zero-dimensional"` |
| Unsupported dtype byte | `"unsupported BinData vector dtype: 0x<hex>"` |
| Document missing vector field | `"document missing vector field '<path>'"` |
| Document vector wrong type | `"field '<path>' must be an array or BinData Vector"` |
| Document vector dtype mismatch | `"vector dtype mismatch: query is <type> but document has <type>"` |
| Dimension mismatch | `"vector dimension mismatch: expected <N> but got <M>"` |
| Non-numeric array element | `"vector field '<path>' contains non-numeric element at index <i>"` |

Use `uassert` (user-facing assertion) for all of these, not `tassert` (internal). These
are user errors, not bugs.

---

## Hardware Platform Support

numkong auto-detects CPU capabilities at runtime via `nk_capabilities_arm64_()` (ARM) or
`nk_capabilities_x8664_()` (x86). The `nk_dots_packed_f32(...)` etc. functions
automatically dispatch to the best backend. You do not need to write any
platform-specific code.

### Backends Selected Per Platform

| Platform | SIMD Features | f32 Backend | i8 Backend | u1 Backend |
|----------|--------------|-------------|------------|------------|
| **Graviton2** (primary target) | NEON + SDOT | `neon` | `neonsdot` (4x faster i8) | `neon` |
| Graviton3 | NEON + SVE + BF16 | `neon` or `sve` | `neonsdot` | `neon` |
| Graviton4 | NEON + SVE2 | `neon` or `sve` | `neonsdot` | `neon` |
| Intel Ice Lake | AVX-512 + VNNI | `icelake` | `icelake` | `icelake` |
| Intel Sapphire Rapids | AVX-512 + AMX | `sapphireamx` | `sapphireamx` | `icelake` |
| Intel Haswell | AVX2 | `haswell` | `haswell` | `haswell` |
| Any other | -- | `serial` | `serial` | `serial` |

---

## Testing Strategy

Create `src/mongo/db/pipeline/document_source_num_k_test.cpp`:

### Parse Tests

- Valid spec with all fields
- Valid spec with only required fields (scoreField defaults to "score")
- Missing each required field -> error
- Invalid metric value -> error
- k = 0 -> error
- Unknown field -> error
- queryVector as variable reference `"$$myVec"`

### Execution Tests (via MockStage)

- Basic cosine with 3 float32 documents, k=2 -> returns top 2
- Basic dotProduct with negative scores
- Basic euclidean
- k larger than input count -> returns all documents
- k = 1 -> returns single best
- Empty upstream -> returns EOF immediately
- BinData FLOAT32 vectors
- BinData INT8 vectors
- BinData PACKED_BIT vectors
- Array + BinData FLOAT32 mixed input (both treated as float32)
- Dimension mismatch -> error
- Missing vector field -> error
- Variable queryVector via let binding

### Serialization Tests

- Round-trip: serialize -> createFromBson -> serialize produces identical BSON
- Explain output includes all parameters

---

## Appendix: numkong Function Reference

Quick reference for the numkong functions used by `$numK`. All functions auto-dispatch
to the best SIMD backend at runtime.

### Pack Functions

```c
// Query packed buffer size (in bytes)
nk_size_t nk_dots_packed_size_f32(nk_size_t width, nk_size_t depth);
nk_size_t nk_dots_packed_size_i8(nk_size_t width, nk_size_t depth);
nk_size_t nk_dots_packed_size_u1(nk_size_t width, nk_size_t depth);

// Pack vectors into hardware-optimal layout (also pre-computes norms)
void nk_dots_pack_f32(nk_f32_t const *b, nk_size_t width, nk_size_t depth,
                      nk_size_t b_stride, void *b_packed);
void nk_dots_pack_i8(nk_i8_t const *b, nk_size_t width, nk_size_t depth,
                     nk_size_t b_stride, void *b_packed);
void nk_dots_pack_u1(nk_u1x8_t const *b, nk_size_t width, nk_size_t depth,
                     nk_size_t b_stride, void *b_packed);
```

Parameters:
- `b`: pointer to row-major vectors (each row is one vector)
- `width`: number of vectors (rows in B)
- `depth`: dimension of each vector
- `b_stride`: bytes between start of consecutive vectors (= depth * elemSize for contiguous)
- `b_packed`: output buffer (must be at least `nk_dots_packed_size_*` bytes)

### Batched Score Functions

```c
// Dot products: C[rows x cols] = A[rows x depth] * B[cols x depth]^T
void nk_dots_packed_f32(nk_f32_t const *a, void const *b_packed, nk_f64_t *c,
                        nk_size_t rows, nk_size_t cols, nk_size_t depth,
                        nk_size_t a_stride, nk_size_t c_stride);
void nk_dots_packed_i8(nk_i8_t const *a, void const *b_packed, nk_i32_t *c,
                       nk_size_t rows, nk_size_t cols, nk_size_t depth,
                       nk_size_t a_stride, nk_size_t c_stride);
void nk_dots_packed_u1(nk_u1x8_t const *a, void const *b_packed, nk_u32_t *c,
                       nk_size_t rows, nk_size_t cols, nk_size_t depth,
                       nk_size_t a_stride, nk_size_t c_stride);

// Angular (cosine) distances
void nk_angulars_packed_f32(nk_f32_t const *a, void const *b_packed, nk_f64_t *result,
                            nk_size_t rows, nk_size_t cols, nk_size_t depth,
                            nk_size_t a_stride_in_bytes, nk_size_t r_stride_in_bytes);
void nk_angulars_packed_i8(nk_i8_t const *a, void const *b_packed, nk_f32_t *result,
                           nk_size_t rows, nk_size_t cols, nk_size_t depth,
                           nk_size_t a_stride_in_bytes, nk_size_t r_stride_in_bytes);

// Euclidean distances
void nk_euclideans_packed_f32(nk_f32_t const *a, void const *b_packed, nk_f64_t *result,
                              nk_size_t rows, nk_size_t cols, nk_size_t depth,
                              nk_size_t a_stride_in_bytes, nk_size_t r_stride_in_bytes);
void nk_euclideans_packed_i8(nk_i8_t const *a, void const *b_packed, nk_f32_t *result,
                             nk_size_t rows, nk_size_t cols, nk_size_t depth,
                             nk_size_t a_stride_in_bytes, nk_size_t r_stride_in_bytes);

// Hamming distances (binary vectors)
void nk_hammings_packed_u1(nk_u1x8_t const *v, void const *q_packed, nk_u32_t *result,
                           nk_size_t rows, nk_size_t cols, nk_size_t d,
                           nk_size_t v_stride_in_bytes, nk_size_t r_stride_in_bytes);
```

Parameters for batched functions:
- `a`: pointer to query matrix (for us, 1 row = the query vector)
- `b_packed`: packed buffer from `nk_dots_pack_*`
- `result` / `c`: output array (1 x cols for our 1-to-N use case)
- `rows`: number of query rows (always 1 for us)
- `cols`: number of document vectors in the packed buffer
- `depth`: vector dimension
- `a_stride` / `a_stride_in_bytes`: bytes between query rows (= depth * elemSize for us)
- `c_stride` / `r_stride_in_bytes`: bytes between result rows (= cols * sizeof(result_type))

**IMPORTANT**: For `nk_hammings_packed_u1`, the argument order is **reversed** compared to
the other functions: the first argument is the **values** (V = document vectors, unpacked),
and the second is the **packed queries** (Q). So for 1-to-N Hamming distance, you pack
the **query** and pass the **batch** as the first argument. Be careful with this.

### Single-Pair Functions (used for binary cosine norms)

```c
void nk_dot_u1(nk_u1x8_t const *a, nk_u1x8_t const *b, nk_size_t n_bits, nk_u32_t *result);
```

Used only for computing `popcount(a & a)` = popcount of a vector, to get the L2 norm
of binary vectors for cosine normalization.
