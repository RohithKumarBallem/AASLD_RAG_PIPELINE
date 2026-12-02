"""Create and deploy the Vertex AI Vector Search index used by ``VertexVectorStore``."""
from __future__ import annotations


def setup_vertex(project: str, location: str, dim: int, deployed_index_id: str,
                 index_name: str = "aasld-chunks", endpoint_name: str = "aasld-endpoint") -> dict[str, str]:
    from google.cloud import aiplatform
    from google.cloud.aiplatform.matching_engine.matching_engine_index_config import DistanceMeasureType

    aiplatform.init(project=project, location=location)
    index = aiplatform.MatchingEngineIndex.create_tree_ah_index(
        display_name=index_name,
        dimensions=dim,
        approximate_neighbors_count=150,
        distance_measure_type=DistanceMeasureType.DOT_PRODUCT_DISTANCE,
        index_update_method="STREAM_UPDATE",  # allows upsert_datapoints without batch rebuilds
    )
    endpoint = aiplatform.MatchingEngineIndexEndpoint.create(display_name=endpoint_name, public_endpoint_enabled=True)
    endpoint.deploy_index(index=index, deployed_index_id=deployed_index_id)
    return {"index_id": index.name, "endpoint_id": endpoint.name, "deployed_index_id": deployed_index_id}
