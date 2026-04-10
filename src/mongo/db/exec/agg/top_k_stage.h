#pragma once

#include <string>
#include <vector>

#include "mongo/db/exec/agg/stage.h"
#include "mongo/db/exec/document_value/document.h"
#include "mongo/db/pipeline/expression.h"

namespace mongo::exec::agg {

class TopKStage final : public Stage {
public:
    enum class Metric { kCosine, kDotProduct, kEuclidean };
    enum class VectorDType { kFloat32, kInt8, kBinary };

    TopKStage(StringData stageName,
              const boost::intrusive_ptr<ExpressionContext>& pExpCtx,
              boost::intrusive_ptr<Expression> queryVectorExpr,
              std::string path,
              long long k,
              Metric metric,
              std::string scoreField);

    struct ScoredDocument {
        double score;
        Document doc;
    };

private:
    GetNextResult doGetNext() final;

    void populate();
    void evaluateQueryVector();
    VectorDType detectAndValidateDType(const Value& vecVal) const;
    size_t vectorBytesPerElement() const;
    void extractVector(const Value& vecVal, size_t batchSlot);
    void processBatch(size_t count);

    void packAndScoreFloat32(size_t count);
    void packAndScoreInt8(size_t count);
    void packAndScoreBinary(size_t count);

    void insertIntoHeap(double score, Document doc);

    boost::intrusive_ptr<Expression> _queryVectorExpr;
    std::string _path;
    long long _k;
    Metric _metric;
    std::string _scoreField;

    bool _populated = false;
    size_t _outputIndex = 0;
    VectorDType _dtype = VectorDType::kFloat32;
    size_t _dimension = 0;
    size_t _batchSize = 0;
    size_t _vectorBytes = 0;

    std::vector<uint8_t> _queryVecRaw;

    std::vector<uint8_t> _batchBuffer;
    std::vector<uint8_t> _packedBuffer;
    std::vector<Document> _batchDocs;
    std::vector<double> _scoreBuffer;

    std::vector<ScoredDocument> _results;
    std::vector<ScoredDocument> _heap;
};

}  // namespace mongo::exec::agg
