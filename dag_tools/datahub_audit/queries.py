"""The only GraphQL documents this package can send. Every one is a ``query``."""
from __future__ import annotations

SCROLL_DATASETS: str = """query ScrollDatasets($count: Int!, $scrollId: String, $edgeCount: Int!, $orFilters: [AndFilterInput!]) {
  scrollAcrossEntities(input: {types: [DATASET], query: "*", count: $count, scrollId: $scrollId, orFilters: $orFilters}) {
    nextScrollId
    searchResults {
      entity {
        urn
        ... on Dataset {
          name
          platform { name }
          origin
          dataPlatformInstance { instanceId }
          properties { name }
          schemaMetadata(version: 0) { name }
          status { removed }
          upstream: lineage(input: {direction: UPSTREAM, start: 0, count: $edgeCount}) {
            total
            relationships { entity { urn type } }
          }
        }
      }
    }
  }
}
"""

GET_DATASET: str = """query GetDataset($urn: String!) {
  dataset(urn: $urn) {
    urn
    name
    platform { name }
    origin
    dataPlatformInstance { instanceId }
    properties { name }
    schemaMetadata(version: 0) { name }
    status { removed }
  }
}
"""

READ_QUERIES: frozenset[str] = frozenset({SCROLL_DATASETS, GET_DATASET})
