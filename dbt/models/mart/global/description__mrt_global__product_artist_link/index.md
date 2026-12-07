The `mrt_global__product_artist_link` table lists the artists of each product (books, music, movies), one row per (product, artist, role).

## Table description

Every offer attached to a product (`mrt_global__offer.offer_product_id`) inherits the artists of the product. This is how most offers get their artists; artists entered directly on an offer are in `mrt_global__offer_artist_link`. Every `artist_id` exists in `mrt_global__artist`.

| name                                  | data_type | description                                                                                                                     |
| ------------------------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------- |
| product_artist_link_id                | INT64     | Unique identifier of the link between a product and an artist.                                                                  |
| product_id                            | STRING    | Unique identifier of the product. Offers point to it through `offer_product_id`.                                                |
| artist_id                             | STRING    | Unique identifier of the artist.                                                                                                |
| artist_type                           | STRING    | Role of the artist on the offer or product: author, performer, stage director (offers), film actor or film director (products). |
| product_artist_link_creation_date     | DATE      | Date when the link between the product and the artist was created.                                                              |
| product_artist_link_modification_date | DATE      | Date when the link between the product and the artist was last modified.                                                        |
