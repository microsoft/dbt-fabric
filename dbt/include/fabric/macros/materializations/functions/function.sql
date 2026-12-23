{% materialization function, adapter='fabric', supported_languages=['sql', 'python'] %}
    {% if model.get('overloads') %}
        {{ exceptions.raise_compiler_error(
            "Fabric does not support overloaded UDFs. Define each function with a distinct name."
        ) }}
    {% endif %}

    {{ return(context['materialization_function_default']()) }}
{% endmaterialization %}
