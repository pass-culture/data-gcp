select offer_category_id, offer_category_label
from
    unnest(
        [
            {% for item in get_categories() %}
                struct(
                    "{{ item.name }}" as offer_category_id,
                    "{{ item.public_label }}" as offer_category_label
                )
                {% if not loop.last %},{% endif %}
            {% endfor %}
        ]
    )
