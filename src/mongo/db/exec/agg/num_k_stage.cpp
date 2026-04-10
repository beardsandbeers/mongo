#include "mongo/db/exec/agg/num_k_stage.h"

#include <algorithm>
#include <cmath>
#include <cstring>

#include <numkong/numkong.h>

#include "mongo/db/exec/agg/document_source_to_stage_registry.h"
#include "mongo/db/exec/document_value/document.h"
#include "mongo/db/exec/document_value/value.h"
#include "mongo/db/pipeline/document_source_num_k.h"
#include "mongo/util/assert_util.h"
#include "mongo/util/str.h"

namespace mongo {

boost::intrusive_ptr<exec::agg::Stage> documentSourceNumKToStageFn(
    const boost::intrusive_ptr<DocumentSource>& ds) {
    auto numKDS = boost::dynamic_pointer_cast<DocumentSourceNumK>(ds);
    tassert(9800100, "expected DocumentSourceNumK", numKDS);

    exec::agg::NumKStage::Metric metric;
    const auto& metricStr = numKDS->getMetric();
    if (metricStr == "cosine") {
        metric = exec::agg::NumKStage::Metric::kCosine;
    } else if (metricStr == "dotProduct") {
        metric = exec::agg::NumKStage::Metric::kDotProduct;
    } else {
        metric = exec::agg::NumKStage::Metric::kEuclidean;
    }

    return make_intrusive<exec::agg::NumKStage>(numKDS->kStageName,
                                                numKDS->getExpCtx(),
                                                numKDS->getQueryVectorExpr(),
                                                numKDS->getPath(),
                                                numKDS->getK(),
                                                metric,
                                                numKDS->getScoreField());
}

namespace exec::agg {

REGISTER_AGG_STAGE_MAPPING(numK, DocumentSourceNumK::id, documentSourceNumKToStageFn)

namespace {

constexpr uint8_t kDTypeFloat32 = 0x27;
constexpr uint8_t kDTypeInt8 = 0x03;
constexpr uint8_t kDTypePackedBit = 0x10;

constexpr size_t kTargetBatchBytes = 384 * 1024;
constexpr size_t kMinBatchSize = 16;
constexpr size_t kMaxBatchSize = 512;

auto heapCmp = [](const NumKStage::ScoredDocument& a, const NumKStage::ScoredDocument& b) {
    return a.score > b.score;
};

}  // namespace

NumKStage::NumKStage(StringData stageName,
                     const boost::intrusive_ptr<ExpressionContext>& pExpCtx,
                     boost::intrusive_ptr<Expression> queryVectorExpr,
                     std::string path,
                     long long k,
                     Metric metric,
                     std::string scoreField)
    : Stage(stageName, pExpCtx),
      _queryVectorExpr(std::move(queryVectorExpr)),
      _path(std::move(path)),
      _k(k),
      _metric(metric),
      _scoreField(std::move(scoreField)) {}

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

// --- Main populate loop ---

void NumKStage::populate() {
    evaluateQueryVector();

    _vectorBytes = (_dtype == VectorDType::kBinary) ? ((_dimension + 7) / 8)
                                                    : (_dimension * vectorBytesPerElement());

    _batchSize =
        std::clamp(kTargetBatchBytes / std::max(_vectorBytes, size_t(1)), kMinBatchSize, kMaxBatchSize);

    _batchBuffer.resize(_batchSize * _vectorBytes);
    _batchDocs.reserve(_batchSize);
    _scoreBuffer.resize(_batchSize);

    size_t batchCount = 0;
    for (auto input = pSource->getNext(); input.isAdvanced(); input = pSource->getNext()) {
        Document doc = input.releaseDocument();
        Value vecVal = doc.getNestedField(FieldPath(_path));

        uassert(9800200,
                str::stream() << "$numK: document missing vector field '" << _path << "'",
                !vecVal.missing());

        extractVector(vecVal, batchCount);
        _batchDocs.push_back(std::move(doc));
        batchCount++;

        if (batchCount == _batchSize) {
            processBatch(batchCount);
            batchCount = 0;
            _batchDocs.clear();
        }
    }

    if (batchCount > 0) {
        processBatch(batchCount);
    }

    _results.assign(std::make_move_iterator(_heap.begin()), std::make_move_iterator(_heap.end()));
    std::sort(_results.begin(), _results.end(), [](const auto& a, const auto& b) {
        return a.score > b.score;
    });
    _heap.clear();
    _batchBuffer.clear();
    _packedBuffer.clear();
    _batchDocs.clear();
    _scoreBuffer.clear();
}

// --- Query vector evaluation ---

void NumKStage::evaluateQueryVector() {
    Value qv = _queryVectorExpr->evaluate({}, &pExpCtx->variables);

    if (qv.isArray()) {
        const auto& arr = qv.getArray();
        uassert(9800201, "$numK: queryVector array must not be empty", !arr.empty());
        _dtype = VectorDType::kFloat32;
        _dimension = arr.size();
        _queryVecRaw.resize(_dimension * sizeof(float));
        float* out = reinterpret_cast<float*>(_queryVecRaw.data());
        for (size_t i = 0; i < arr.size(); ++i) {
            uassert(9800202,
                    str::stream() << "$numK: queryVector element at index " << i
                                  << " must be numeric",
                    arr[i].numeric());
            out[i] = static_cast<float>(arr[i].coerceToDouble());
        }
    } else if (qv.getType() == BSONType::BinData) {
        BSONBinData bd = qv.getBinData();
        uassert(9800203,
                "$numK: queryVector BinData must have Vector subtype (9)",
                bd.type == BinDataType::Vector);
        uassert(9800213,
                "$numK: queryVector BinData payload too short (need at least 2-byte header)",
                bd.length >= 2);

        const uint8_t* payload = static_cast<const uint8_t*>(bd.data);
        uint8_t dtypeByte = payload[0];
        uint8_t paddingByte = payload[1];
        const void* rawData = payload + 2;
        size_t dataBytes = static_cast<size_t>(bd.length) - 2;

        if (dtypeByte == kDTypeFloat32) {
            _dtype = VectorDType::kFloat32;
            _dimension = dataBytes / sizeof(float);
        } else if (dtypeByte == kDTypeInt8) {
            _dtype = VectorDType::kInt8;
            _dimension = dataBytes;
        } else if (dtypeByte == kDTypePackedBit) {
            _dtype = VectorDType::kBinary;
            uassert(9800214,
                    "$numK: queryVector PACKED_BIT padding must be in [0, 7]",
                    paddingByte <= 7);
            uassert(9800215,
                    "$numK: queryVector PACKED_BIT padding exceeds data size",
                    dataBytes * 8 >= paddingByte);
            _dimension = dataBytes * 8 - paddingByte;
        } else {
            uasserted(9800204,
                      str::stream() << "$numK: unsupported BinData vector dtype: 0x"
                                    << std::hex << static_cast<int>(dtypeByte));
        }

        uassert(9800216, "$numK: queryVector must not be zero-dimensional", _dimension > 0);

        _queryVecRaw.assign(static_cast<const uint8_t*>(rawData),
                            static_cast<const uint8_t*>(rawData) + dataBytes);
    } else {
        uasserted(9800205, "$numK: queryVector must be an array or BinData Vector");
    }
}

NumKStage::VectorDType NumKStage::detectAndValidateDType(const Value& vecVal) const {
    if (vecVal.isArray()) {
        return VectorDType::kFloat32;
    }
    uassert(9800206,
            str::stream() << "$numK: field '" << _path
                          << "' must be an array of numbers or a BinData Vector",
            vecVal.getType() == BSONType::BinData);

    BSONBinData bd = vecVal.getBinData();
    uassert(9800207,
            "$numK: expected BinData Vector subtype (9)",
            bd.type == BinDataType::Vector);
    uassert(9800217,
            "$numK: BinData Vector payload too short (need at least 2-byte header)",
            bd.length >= 2);

    const uint8_t* payload = static_cast<const uint8_t*>(bd.data);
    uint8_t dtypeByte = payload[0];

    if (dtypeByte == kDTypeFloat32)
        return VectorDType::kFloat32;
    if (dtypeByte == kDTypeInt8)
        return VectorDType::kInt8;
    if (dtypeByte == kDTypePackedBit)
        return VectorDType::kBinary;

    uasserted(9800208,
              str::stream() << "$numK: unsupported BinData vector dtype in document: 0x"
                            << std::hex << static_cast<int>(dtypeByte));
}

size_t NumKStage::vectorBytesPerElement() const {
    switch (_dtype) {
        case VectorDType::kFloat32:
            return sizeof(float);
        case VectorDType::kInt8:
            return 1;
        case VectorDType::kBinary:
            return 1;  // Byte-packed; actual size computed differently.
    }
    MONGO_UNREACHABLE;
}

// --- Vector extraction into batch buffer ---

void NumKStage::extractVector(const Value& vecVal, size_t batchSlot) {
    VectorDType docDType = detectAndValidateDType(vecVal);

    uassert(9800209,
            str::stream() << "$numK: vector dtype mismatch: query is "
                          << static_cast<int>(_dtype) << " but document field '" << _path
                          << "' has dtype " << static_cast<int>(docDType),
            docDType == _dtype);

    if (_dtype == VectorDType::kFloat32 && vecVal.isArray()) {
        const auto& arr = vecVal.getArray();
        uassert(9800210,
                str::stream() << "$numK: vector dimension mismatch: expected " << _dimension
                              << " but got " << arr.size(),
                arr.size() == _dimension);
        float* dest = reinterpret_cast<float*>(_batchBuffer.data() + batchSlot * _vectorBytes);
        for (size_t i = 0; i < arr.size(); ++i) {
            uassert(9800211,
                    str::stream() << "$numK: vector field '" << _path
                                  << "' contains non-numeric element at index " << i,
                    arr[i].numeric());
            dest[i] = static_cast<float>(arr[i].coerceToDouble());
        }
        return;
    }

    // BinData path
    BSONBinData bd = vecVal.getBinData();
    uassert(9800218,
            "$numK: document BinData Vector payload too short (need at least 2-byte header)",
            bd.length >= 2);

    const uint8_t* payload = static_cast<const uint8_t*>(bd.data);
    const void* rawData = payload + 2;
    size_t dataBytes = static_cast<size_t>(bd.length) - 2;

    size_t docDim;
    if (_dtype == VectorDType::kFloat32) {
        docDim = dataBytes / sizeof(float);
    } else if (_dtype == VectorDType::kInt8) {
        docDim = dataBytes;
    } else {
        uint8_t padding = payload[1];
        uassert(9800219,
                "$numK: document PACKED_BIT padding must be in [0, 7]",
                padding <= 7);
        uassert(9800220,
                "$numK: document PACKED_BIT padding exceeds data size",
                dataBytes * 8 >= padding);
        docDim = dataBytes * 8 - padding;
    }

    uassert(9800212,
            str::stream() << "$numK: vector dimension mismatch: expected " << _dimension
                          << " but got " << docDim,
            docDim == _dimension);

    // dataBytes must equal _vectorBytes when dimensions match and padding is valid.
    // Belt-and-suspenders check to prevent memcpy from overrunning the buffer slot.
    tassert(9800221,
            str::stream() << "$numK: internal error: dataBytes (" << dataBytes
                          << ") != _vectorBytes (" << _vectorBytes << ")",
            dataBytes == _vectorBytes);

    std::memcpy(_batchBuffer.data() + batchSlot * _vectorBytes, rawData, _vectorBytes);
}

// --- Batch processing: pack, score, insert into heap ---

void NumKStage::processBatch(size_t count) {
    switch (_dtype) {
        case VectorDType::kFloat32:
            packAndScoreFloat32(count);
            break;
        case VectorDType::kInt8:
            packAndScoreInt8(count);
            break;
        case VectorDType::kBinary:
            packAndScoreBinary(count);
            break;
    }

    for (size_t i = 0; i < count; ++i) {
        insertIntoHeap(_scoreBuffer[i], std::move(_batchDocs[i]));
    }
}

void NumKStage::insertIntoHeap(double score, Document doc) {
    if (static_cast<long long>(_heap.size()) < _k) {
        _heap.push_back({score, std::move(doc)});
        std::push_heap(_heap.begin(), _heap.end(), heapCmp);
    } else if (score > _heap.front().score) {
        std::pop_heap(_heap.begin(), _heap.end(), heapCmp);
        _heap.back() = {score, std::move(doc)};
        std::push_heap(_heap.begin(), _heap.end(), heapCmp);
    }
}

// --- Float32 batch processing ---

void NumKStage::packAndScoreFloat32(size_t count) {
    const nk_f32_t* query = reinterpret_cast<const nk_f32_t*>(_queryVecRaw.data());
    const nk_f32_t* batch = reinterpret_cast<const nk_f32_t*>(_batchBuffer.data());
    nk_size_t depth = static_cast<nk_size_t>(_dimension);
    nk_size_t aStride = depth * sizeof(nk_f32_t);

    size_t packedBytes = nk_dots_packed_size_f32(static_cast<nk_size_t>(count), depth);
    _packedBuffer.resize(packedBytes);

    nk_dots_pack_f32(batch, static_cast<nk_size_t>(count), depth, aStride, _packedBuffer.data());

    std::vector<nk_f64_t> rawResults(count);
    nk_size_t rStride = static_cast<nk_size_t>(count * sizeof(nk_f64_t));

    switch (_metric) {
        case Metric::kCosine:
            nk_angulars_packed_f32(
                query, _packedBuffer.data(), rawResults.data(), 1, count, depth, aStride, rStride);
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = 1.0 - rawResults[i];
            }
            break;
        case Metric::kDotProduct:
            nk_dots_packed_f32(
                query, _packedBuffer.data(), rawResults.data(), 1, count, depth, aStride, rStride);
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = rawResults[i];
            }
            break;
        case Metric::kEuclidean:
            nk_euclideans_packed_f32(
                query, _packedBuffer.data(), rawResults.data(), 1, count, depth, aStride, rStride);
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = -rawResults[i];
            }
            break;
    }
}

// --- Int8 batch processing ---

void NumKStage::packAndScoreInt8(size_t count) {
    const nk_i8_t* query = reinterpret_cast<const nk_i8_t*>(_queryVecRaw.data());
    const nk_i8_t* batch = reinterpret_cast<const nk_i8_t*>(_batchBuffer.data());
    nk_size_t depth = static_cast<nk_size_t>(_dimension);
    nk_size_t aStride = depth * sizeof(nk_i8_t);

    size_t packedBytes = nk_dots_packed_size_i8(static_cast<nk_size_t>(count), depth);
    _packedBuffer.resize(packedBytes);

    nk_dots_pack_i8(batch, static_cast<nk_size_t>(count), depth, aStride, _packedBuffer.data());

    switch (_metric) {
        case Metric::kCosine: {
            std::vector<nk_f32_t> rawResults(count);
            nk_size_t rStride = static_cast<nk_size_t>(count * sizeof(nk_f32_t));
            nk_angulars_packed_i8(
                query, _packedBuffer.data(), rawResults.data(), 1, count, depth, aStride, rStride);
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = 1.0 - static_cast<double>(rawResults[i]);
            }
            break;
        }
        case Metric::kDotProduct: {
            std::vector<nk_i32_t> rawResults(count);
            nk_size_t rStride = static_cast<nk_size_t>(count * sizeof(nk_i32_t));
            nk_dots_packed_i8(
                query, _packedBuffer.data(), rawResults.data(), 1, count, depth, aStride, rStride);
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = static_cast<double>(rawResults[i]);
            }
            break;
        }
        case Metric::kEuclidean: {
            std::vector<nk_f32_t> rawResults(count);
            nk_size_t rStride = static_cast<nk_size_t>(count * sizeof(nk_f32_t));
            nk_euclideans_packed_i8(
                query, _packedBuffer.data(), rawResults.data(), 1, count, depth, aStride, rStride);
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = -static_cast<double>(rawResults[i]);
            }
            break;
        }
    }
}

// --- Binary (packed bit) batch processing ---

void NumKStage::packAndScoreBinary(size_t count) {
    const nk_u1x8_t* query = reinterpret_cast<const nk_u1x8_t*>(_queryVecRaw.data());
    const nk_u1x8_t* batch = reinterpret_cast<const nk_u1x8_t*>(_batchBuffer.data());
    nk_size_t depth = static_cast<nk_size_t>(_dimension);
    size_t byteWidth = (_dimension + 7) / 8;
    nk_size_t aStride = static_cast<nk_size_t>(byteWidth);

    size_t packedBytes = nk_dots_packed_size_u1(static_cast<nk_size_t>(count), depth);
    _packedBuffer.resize(packedBytes);

    nk_dots_pack_u1(batch, static_cast<nk_size_t>(count), depth, aStride, _packedBuffer.data());

    switch (_metric) {
        case Metric::kDotProduct: {
            std::vector<nk_u32_t> rawResults(count);
            nk_size_t rStride = static_cast<nk_size_t>(count * sizeof(nk_u32_t));
            nk_dots_packed_u1(
                query, _packedBuffer.data(), rawResults.data(), 1, count, depth, aStride, rStride);
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = static_cast<double>(rawResults[i]);
            }
            break;
        }
        case Metric::kEuclidean: {
            // For Hamming-based Euclidean: pack the query (1 vector), pass batch as V.
            // nk_hammings_packed_u1 expects (V_unpacked, Q_packed, ...).
            size_t qPackedBytes = nk_dots_packed_size_u1(1, depth);
            std::vector<uint8_t> qPacked(qPackedBytes);
            nk_dots_pack_u1(query, 1, depth, aStride, qPacked.data());

            std::vector<nk_u32_t> rawResults(count);
            nk_size_t rStride = static_cast<nk_size_t>(sizeof(nk_u32_t));
            nk_hammings_packed_u1(
                batch, qPacked.data(), rawResults.data(), count, 1, depth, aStride, rStride);
            for (size_t i = 0; i < count; ++i) {
                _scoreBuffer[i] = -std::sqrt(static_cast<double>(rawResults[i]));
            }
            break;
        }
        case Metric::kCosine: {
            // Batched dot products for the numerator.
            std::vector<nk_u32_t> dots(count);
            nk_size_t rStride = static_cast<nk_size_t>(count * sizeof(nk_u32_t));
            nk_dots_packed_u1(
                query, _packedBuffer.data(), dots.data(), 1, count, depth, aStride, rStride);

            // Query popcount (computed once).
            nk_u32_t queryPopcount = 0;
            nk_dot_u1(query, query, depth, &queryPopcount);
            double queryNorm = std::sqrt(static_cast<double>(queryPopcount));

            for (size_t i = 0; i < count; ++i) {
                const nk_u1x8_t* docVec = batch + i * byteWidth;
                nk_u32_t docPopcount = 0;
                nk_dot_u1(docVec, docVec, depth, &docPopcount);
                double docNorm = std::sqrt(static_cast<double>(docPopcount));
                double denom = queryNorm * docNorm;
                _scoreBuffer[i] =
                    (denom > 0.0) ? static_cast<double>(dots[i]) / denom : 0.0;
            }
            break;
        }
    }
}

}  // namespace exec::agg
}  // namespace mongo
