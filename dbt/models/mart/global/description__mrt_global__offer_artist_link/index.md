The `mrt_global__offer_artist_link` table lists the artists attached directly to an offer, one row per link.

## Table description

An offer gets its artists in two ways: through its product (`mrt_global__product_artist_link`, joined on `offer_product_id`), which covers most offers, or directly, entered by the partner on the offer itself (this table). A direct link either points to an artist of `mrt_global__artist` (`artist_id`) or only carries the name the partner typed (`artist_name`, `artist_id` NULL). To know whether an offer has at least one artist, look at both tables.

| name                 | data_type | description                                                                                                                                                                 |
| -------------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| offer_artist_link_id | INT64     | Unique identifier of the link between an offer and an artist.                                                                                                               |
| offer_id             | STRING    | Unique identifier for the offer.                                                                                                                                            |
| artist_id            | STRING    | Identifier of the artist (`mrt_global__artist.artist_id`) linked to the offer. NULL when the partner only typed a name that is not linked to an artist (see `artist_name`). |
| artist_type          | STRING    | Role of the artist on the offer or product: author, performer, stage director (offers), film actor or film director (products).                                             |
| artist_name          | STRING    | Artist name as typed by the partner on the offer, when the link does not point to an artist of `mrt_global__artist`; NULL when `artist_id` is filled.                       |
