// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;

#[cfg(feature = "nowledge-integration")]
#[test]
fn knowledge_fanout_reason_codes_have_stable_string_encodings() {
    let cases = [
        (KnowledgeFanoutReasonCode::DenseAdjacency, "dense_adjacency"),
        (
            KnowledgeFanoutReasonCode::GraphContextLimitReached,
            "graph_context_limit_reached",
        ),
        (
            KnowledgeFanoutReasonCode::GraphSeedLimitReached,
            "graph_seed_limit_reached",
        ),
        (
            KnowledgeFanoutReasonCode::CandidateLimitReached,
            "candidate_limit_reached",
        ),
        (
            KnowledgeFanoutReasonCode::PathLimitReached,
            "path_limit_reached",
        ),
        (
            KnowledgeFanoutReasonCode::NodeLimitReached,
            "node_limit_reached",
        ),
        (
            KnowledgeFanoutReasonCode::RelationshipLimitReached,
            "relationship_limit_reached",
        ),
    ];

    for (code, name) in cases {
        assert_eq!(code.as_str(), name);
        assert_eq!(name.parse::<KnowledgeFanoutReasonCode>(), Ok(code));
    }
    assert!("limit".parse::<KnowledgeFanoutReasonCode>().is_err());
}
