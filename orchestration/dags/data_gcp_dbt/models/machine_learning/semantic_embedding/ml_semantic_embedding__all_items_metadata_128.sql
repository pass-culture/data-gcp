-- Matryoshka (MRL) truncation of the 768-dim embedding-gemma-300m vector to its
-- first 128 dimensions, L2-normalized again as embedding-gemma recommends.
-- array_slice end_offset is INCLUSIVE, so (0, 127) yields exactly 128 elements
with
    truncated as (
        select
            item_id,
            content_hash,
            mlflow_run_id,
            embedding_model,
            embedding_date,
            array_slice(all_items_metadata_embedding, 0, 127) as embedding
        from {{ ref("ml_semantic_embedding__all_items_metadata") }}
    ),

    with_norm as (
        select
            *,
            (
                select sqrt(sum(pow(dim, 2))) as norm from unnest(embedding) as dim
            ) as norm
        from truncated
    )

select
    item_id,
    content_hash,
    mlflow_run_id,
    embedding_model,
    embedding_date,
    array(
        select dim / norm as normalized_dim
        from unnest(embedding) as dim
        with
        offset as position
        order by position
    ) as all_items_metadata_embedding_128
from with_norm
