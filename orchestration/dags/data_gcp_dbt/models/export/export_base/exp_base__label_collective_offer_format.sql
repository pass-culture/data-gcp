select collective_offer_format, collective_offer_format_label
from
    unnest(
        [
            {% for item in get_collective_offer_formats() %}
                struct(
                    "{{ item.name }}" as collective_offer_format,
                    "{{ item.public_label }}" as collective_offer_format_label
                )
                {% if not loop.last %},{% endif %}
            {% endfor %}
        ]
    )
