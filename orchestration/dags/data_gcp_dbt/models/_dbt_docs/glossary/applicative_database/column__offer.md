{% docs column__offer_id %} Unique identifier for the offer. {% enddocs %}
{% docs column__offer_product_id %} Identifier of the product (`mrt_global__product.product_id`) the offer is attached to; NULL when no product is attached. Almost only synchronized offers (`is_synchronised`) on books, CDs, vinyls and movies carry one. An offer with an EAN but no `offer_product_id` is not attached to a product, which does not mean the product does not exist: look the EAN up in `mrt_global__product.product_ean`. {% enddocs %}
{% docs column__offer_product_humanized_id %} Human-readable identifier for the product associated with the offer. {%
enddocs %}
{% docs column__offer_id_at_providers %} Identifier for the offer at external providers. {% enddocs %}
{% docs column__offer_is_synchronised %} Indicates whether the offer is synchronized from a provider's API (Titelive, cinema software...) rather than created by hand. Synchronized offers on books, CDs and vinyls are almost all attached to a product (`offer_product_id`); manual ones mostly are not, even when they have an EAN. {% enddocs %}
{% docs column__offer_description %} Offer description (synopsis, further details on the show) as provided by thecultural partner and displayed in app.{% enddocs %}

{% docs column__offer_withdrawal_details %} Free text the partner adds in the « Informations complémentaires » field of the « Informations pratiques » step of the pro portal (withdrawal or access instructions shown to the beneficiary). NULL when left empty. {% enddocs %}
{% docs column__offer_name %} Name of the offer as it appears in the application. {% enddocs %}
{% docs column__offer_category_id %} Identifier of the offer category, which groups offer subcategories (offer_subcategory_id): the cultural partner picks the subcategory from a predefined list when creating the offer, and the category follows from it. Rows of retired subcategories can carry a retired category. {% enddocs %}
{% docs column__offer_category %} Identifier for the category of the offer. Determined by the cultural partner via a list of pre-set options in a drop down menu. {% enddocs %}
{% docs column__offer_creation_date %} Date when the offer was created. {% enddocs %}
{% docs column__offer_created_at %} Timestamp when the offer was created. {% enddocs %}
{% docs column__offer_updated_at %} Timestamp when the offer was last updated. {% enddocs %}
{% docs column__offer_is_duo %} Indicates if the offer can be booked as a duo. {% enddocs %}
{% docs column__offer_is_underage_selectable %} Indicates if the offer is selectable for underage users. {% enddocs %}
{% docs column__offer_reminder_id %} Unique identifier for the offer reminder associated with the offer. {% enddocs %}

# Metadata related

{% docs column__offer_type %} Deprecated. {% enddocs %}
{% docs column__offer_is_bookable %}
Indicates if the offer is bookable.

An offer is considered bookable if it meets the following criteria:
1. **Stock availability**: The offer has non-expired and non-depleted stock.
2. **User access**: It can be booked by users in the app.
3. **Offerer Validation**: The offerer who created the offer must be officially validated.
{% enddocs %}

{% docs column__offer_is_digital_goods %} Indicates if the offer's subcategory is a digital good: its bookings count toward the digital share of the beneficiary's credit (streaming, e-books, online subscriptions, livestreams...). Set by the subcategory, not by the offer. Not the same as an online offer: some online subcategories, such as online meetings (`RENCONTRE_EN_LIGNE`) or distance sales, are not digital goods (see `offer_url`). {% enddocs %}
{% docs column__offer_is_physical_goods %} Indicates if the offer includes physical goods. {% enddocs %}
{% docs column__offer_is_event %} Indicates if the offer's subcategory is an event: a dated occurrence (show, screening, visit, workshop, meeting...) whose stocks carry a date. Set by the subcategory, not by the offer. Online events (livestreams, online meetings) are events too; combine with `offer_url` to tell online events from events held in a venue. {% enddocs %}
{% docs column__offer_humanized_id %} Human-readable identifier for the offer used in various platforms. {% enddocs %}
{% docs column__passculture_pro_url %} URL to the offer on PassCulture Pro. {% enddocs %}
{% docs column__webapp_url %} URL to the offer on the web application. {% enddocs %}
{% docs column__offer_subcategory_id %} Identifier for the subcategory of the offer. Determined by the cultural partner via a list of pre-set options. Each subcategory belongs to exactly one offer category (offer_category_id). {% enddocs %}
{% docs column__offer_url %} URL where the beneficiary accesses an online offer (streaming, download, online meeting...). Filled for the offers of online subcategories, NULL for offers that take place in or are collected from a venue. {% enddocs %}
{% docs column__offer_is_national %} Indicates if the offer is available nationally. This Information is originally filled by pass Culture teams but is no longer used. It will be decommissioned soon. {% enddocs %}
{% docs column__offer_is_numerical %} Indicates if the offer is digital (based on an url). {% enddocs %}
{% docs column__offer_is_geolocated %} Indicates if the offer is geolocated. {% enddocs %}
{% docs column__offer_is_active %} Indicates if the offer is active. FALSE when the offer has been deactivated (by its partner or by pass Culture): it is no longer visible nor bookable in the app. TRUE does not mean bookable: a bookable offer also needs available stock (`offer_is_bookable`). {% enddocs %}
{% docs column__offer_validation %} Current status of the offer in the pass Culture validation workflow: a draft not yet published by the partner, published and pending review by the fraud team, approved (can be made available to users), or rejected (never made available). {% enddocs %}
{% docs column__global_offer_validation %} Current status of the offer in the pass Culture validation workflow. The table keeps only approved offers, so the column is constant. {% enddocs %}
{% docs column__author %} The offer's author (a book's author, a music's singer, a movie's director). Single free-text value: use `artists` for every artist of the offer and their roles.{% enddocs %}
{% docs column__offer_artists %} Artists of the offer's product, with their role, one element per (artist, role): `artist_id` (see `mrt_global__artist`), `artist_name` and `artist_type` (author, co_author, illustrator, scriptwriter, translator, performer...). Comes from `mrt_global__product_artist_link`, so books carry every Titelive contributor. Empty when the offer has no product or no linked artist; artists entered directly on the offer are in `mrt_global__offer_artist_link`. Use `UNNEST(artists)` to get one row per offer, artist and role.{% enddocs %}
{% docs column__performer %} Performers involved in this offer.{% enddocs %}
{% docs column__stage_director %} Stage director, if applicable. {% enddocs %}
{% docs column__theater_movie_id %} Allociné identifier for the movie, if applicable. {% enddocs %}
{% docs column__theater_room_id %} Allociné identifier for the theater room, if applicable. {% enddocs %}
{% docs column__speaker %} Speaker or professor, if applicable. {% enddocs %}
{% docs column__movie_type %} Type of movie, if applicable (e.g., feature film, short film). {% enddocs %}
{% docs column__movie_visa %} Film visa number, if applicable. {% enddocs %}
{% docs column__movie_release_date %} Release date, if applicable. {% enddocs %}
{% docs column__movie_genres %} Genres of the film, if applicable. {% enddocs %}
{% docs column__companies %} Companies involved in the production or distribution of the film, if applicable. {% enddocs
%}
{% docs column__movie_countries %} Countries where the film was produced, if applicable. {% enddocs %}
{% docs column__casting %} Actors in the film, if applicable. {% enddocs %}
{% docs column__isbn %} Cleaned product code of the offer: its EAN when it is a valid 13-digit code, otherwise its valid ISBN (10 or 13 digits). Filled mostly for barcoded products (books, recorded music...), NULL otherwise. {% enddocs %}
{% docs column__offer_ean %} EAN of the offer, if applicable. {% enddocs %}
{% docs column__rayon %} Literary genre, if applicable. {% enddocs %}
{% docs column__offer_macro_rayon %} Semantic clustering of `column__rayon`. {% enddocs %}
{% docs column__book_editor %} Editor of the book, if applicable. {% enddocs %}
{% docs column__type %} Type of the offer. {% enddocs %}
{% docs column__sub_type %} Sub-type of the offer. {% enddocs %}
{% docs column__mediation_humanized_id %} Human-readable identifier for mediation. {% enddocs %}
{% docs column__is_future_scheduled %} Indicates if the offer's publication is scheduled in the future. {% enddocs %}
{% docs column__is_coming_soon %} Indicates if the offer is published in the app but not bookable yet (coming soon). {% enddocs %}
{% docs column__item_id %} Identifier of the work (item) the offer belongs to, used internally by the data science team; several offers of the same book or film share an item_id, and so do all the offers of the same event series (e.g. the dates of a tour in different cities). {% enddocs %}
{% docs column__search_group_name %} Legacy: Category displayed in the application {% enddocs %}
{% docs column__image_url %} Image displayed in the passculture.app if present. {% enddocs %}
{% docs column__titelive_gtl_id %} Unique identifier of the Genre Tite Live (GTL) associated to this offer.{% enddocs %}
{% docs column__gtl_type %} Type of GTL associated to this offer. Can either be "BOOK" or "MUSIC". Can be NULL. {% enddocs %}
{% docs column__gtl_label_level_1 %} Name of the level 1 GTL associated to this offer (for example, "Littératurefor a
book or "Pop" for music.) {% enddocs %}
{% docs column__gtl_label_level_2 %} Name of the level 2 GTL associated to this offer (for example, "Poésie" for a book
or "Brit Pop" for music.) {% enddocs %}
{% docs column__gtl_label_level_3 %} Name of the level 3 GTL associated to this offer (for example, "Haiku" for a book).
Only available for books. {% enddocs %}
{% docs column__gtl_label_level_4 %} Name of the level 4 GTL associated to this offer. Only available for books. {%
enddocs %}
{% docs column__offer_type_domain %}
Deprecated: The offer's category type, as many metadata info are specific to certain offer types. Can be either "BOOK", "MUSIC", "SHOW" or "MOVIE". Can be NULL.
{% enddocs %}
{% docs column__offer_type_id %} Deprecated: Unique identifier of the offer's type. Currently available to describe
either music genres (pop, rock) or show type (opera, circus).{% enddocs %}
{% docs column__offer_sub_type_id %} Deprecated: Legacy identifier. Prefer using GTL. {% enddocs %}
{% docs column__offer_type_label %} Deprecated: Defines the offer genre for music, books and movies. Defines the offer
show type for shows. {% enddocs %}
{% docs column__offer_sub_type_label %} Deprecated: Defines the offer sub genre for music, books and movies. Defines the
offer show sub type for shows. {% enddocs %}
{% docs column__offer_type_labels %} Deprecated: Legacy identifier. Prefer using GTL. {% enddocs %}
{% docs column__is_headlined %} Indicates if the offer is currently headlined on the app venue page. {% enddocs %}
{% docs column__total_headlines %} Number of different times the offer was headlined on the app venue page. (an offer headline can be desactivated and reactivated) {% enddocs %}
{% docs column__offer_last_provider_id %} Id of the offer's last provider. {% enddocs %}
{% docs column__is_local_authority %} Indicates if the offerer is a local authority or not. {% enddocs %}
{% docs column__offer_video_url %} Indicates URL video of the offer downloaded by the cultural partner during offer creation. {% enddocs %}
{% docs column__offer_has_mediation %} Indicates if the offer has a qualified mediation (cultural outreach). {% enddocs %}
{% docs column__cultural_outreach_status %} Status of the cultural outreach (mediation) declared on the offer: qualified, disqualified or pending; 'NOT_APPLIED' when the checkbox was never checked. offer_has_mediation is TRUE only when the status is qualified. {% enddocs %}

# Date related

{% docs column__first_individual_offer_creation_date %} Date of the first individual offer creation. {% enddocs %}
{% docs column__last_individual_offer_creation_date %} Date of the last individual offer creation. {% enddocs %}
{% docs column__first_bookable_offer_date %} Date of the first bookable offer. {% enddocs %}
{% docs column__last_bookable_offer_date %} Date of the last bookable offer. {% enddocs %}
{% docs column__first_individual_bookable_offer_date %} Date of the first individual bookable offer. {% enddocs %}
{% docs column__last_individual_bookable_offer_date %} Date of the last individual bookable offer. {% enddocs %}
{% docs column__first_offer_creation_date %} Date of the first offer creation. {% enddocs %}
{% docs column__last_offer_creation_date %} Date of the last offer creation. {% enddocs %}
{% docs column__first_headline_date %} First date of headline on the app venue page. {% enddocs %}
{% docs column__last_headline_date %} Last date of headline on the app venue page. {% enddocs %}
{% docs column__offer_publication_date %} Publication date of the offer on the app, bookable or not (coming soon). Data available only from July 2025. {% enddocs %}
{% docs column__offer_finalization_date %} Finalization date of the offer creation. If offer_creation_date is not null and offer_finalization_date is null, then it is draft. Data available only from July 2025. {% enddocs %}
{% docs column__scheduled_offer_bookability_date %} Date of bookability of the offer. This field is filled only if the offer is scheduled. {% enddocs %}
{% docs column__cultural_outreach_claimed_date %} Date at which the cultural outreach checkbox was checked {% enddocs %}

{% docs column__offer_has_activation_codes %} True when at least one of the offer's stocks (not soft-deleted) has activation codes uploaded (digital goods delivered by a unique code per booking). A subset of digital goods: not the same as an online offer (with a URL). {% enddocs %}

{% docs column__offer_has_description %} True when the offer has a non-empty description. Reading it costs a few bytes per offer, where reading offer_description scans the full text of every offer. {% enddocs %}
