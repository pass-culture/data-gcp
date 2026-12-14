select partner_type, partner_type_label
from
    unnest(
        [
            {% for item in get_partner_types() if "public_label" in item %}
                struct(
                    "{{ item.name }}" as partner_type,
                    "{{ item.public_label }}" as partner_type_label
                )
                {% if not loop.last %},{% endif %}
            {% endfor %}
        ]
    )
