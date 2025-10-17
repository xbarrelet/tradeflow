rootProject.name = "tradeflow"

include(
    ":services:market-gateway",
    ":services:trade-processor",
    ":services:aggregation-service",
    ":services:analytics-query-service",
    ":services:risk-engine",
    ":common:models",
    ":common:kafka-serialization"
)