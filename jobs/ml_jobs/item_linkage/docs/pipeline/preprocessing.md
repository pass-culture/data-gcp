# Preprocessing: `src/preprocessing/catalog.py`

This step runs on both sources and candidates.

**Text cleaning**
- **`offer_name`, `offer_description`, `performer`:** lowercased, trimmed, with punctuation and accents removed.
- **Missing `performer`:** becomes `unkn`.

**Edition and oeuvre**
- **`edition`:** a volume number extracted from the cleaned name, from patterns like `tome 5`, `t4`, `vol 2`,
  `episode 3` or `n 7`.
- **`oeuvre`:** the cleaned name with the edition patterns and any trailing number removed. Matching compares this
  field.

**Vectors**
- **Dropped:** rows whose embedding is all zeros.
- **Kept:** each embedding is checked to be 128-dimensional, then L2-normalized into `vector`.

## Embedding Specification

| Property | Value |
|---|---|
| Source table | `passculture-data-<env>.ml_semantic_embedding_<env>.all_items_offer_names_128` (pre-truncated) |
| Model | embedding-gemma-300m |
| Original dimension | 768 |
| Used dimension | **128** (first 128 dims, Matryoshka truncated upstream in the dbt model `ml_semantic_embedding__all_items_offer_names_128` via `ARRAY_SLICE`) |
| Normalization | L2 (applied in `src/preprocessing/catalog.py`) |
| LanceDB index | IVF_PQ, cosine distance, `Vector(128)` |
