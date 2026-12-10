select
    weakness.id,
    weakness.name, -- noqa: RF04
    weakness.abstraction,
    weakness.structure,
    weakness.status,
    weakness.description,
    weakness.likelihood_of_exploit,
    weakness.diagram,
    weakness.extended_description,
    cast(weakness.related_weaknesses as json) as related_weaknesses,
    cast(weakness.weakness_ordinalities as json) as weakness_ordinalities,
    cast(weakness.applicable_platforms as json) as applicable_platforms,
    cast(weakness.background_details as json) as background_details,
    cast(weakness.modes_of_introduction as json) as modes_of_introduction,
    cast(weakness.common_consequences as json) as common_consequences,
    cast(weakness.detection_methods as json) as detection_methods,
    cast(weakness.potential_mitigations as json) as potential_mitigations,
    cast(weakness.demonstrative_examples as json) as demonstrative_examples,
    cast(weakness.observed_examples as json) as observed_examples,
    cast(weakness."references" as json) as "references",
    cast(weakness.mapping_notes as json) as mapping_notes,
    cast(weakness.content_history as json) as content_history,
    cast(weakness.alternate_terms as json) as alternate_terms,
    cast(weakness.related_attack_patterns as json) as related_attack_patterns,
    cast(weakness.notes as json) as notes,
    cast(weakness.taxonomy_mappings as json) as taxonomy_mappings,
    cast(weakness.functional_areas as json) as functional_areas,
    cast(weakness.affected_resources as json) as affected_resources,
    md5(cast(weakness.id as varchar)) as weakness_pk
from {{ source('cwe', 'weakness') }} as weakness
where {{ cyber_dbt.selected_load_predicate('cwe', 'weakness') }}
{{ latest_cwe_entity('weakness', 'id') }}
